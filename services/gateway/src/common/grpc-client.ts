import type { ChannelOptions } from '@grpc/grpc-js';

/**
 * Service được phép tự gửi lại RPC khi gặp UNAVAILABLE: mọi RPC của chúng là đọc hoặc idempotent
 * theo thiết kế (HoldSeats/CreateOrder có idempotency key, ConfirmHold/ReleaseHold/ExtendHold gọi
 * lại an toàn). KHÔNG có CatalogAdminService: CreateVenue/CreateEvent gọi lại sẽ tạo bản ghi trùng
 * nếu lần đầu server đã xử lý xong mà mất response.
 */
const RETRYABLE_SERVICES = [
  'ticketing.inventory.v1.InventoryService',
  'ticketing.order.v1.OrderService',
  'ticketing.catalog.v1.CatalogService',
];

/**
 * channelOptions dùng chung cho mọi gRPC client của gateway (catalog, inventory, order).
 *
 * round_robin: grpc-js resolve url bằng DNS. Trên K8s url trỏ vào Service headless (vd
 * inventory-headless:50051) nên DNS trả IP từng pod; client mở kết nối tới mỗi pod và chia RPC lần
 * lượt. Mặc định (pick_first) chỉ dùng một kết nối HTTP/2 nên mọi RPC dồn vào một pod, kể cả khi
 * đi qua ClusterIP (kube-proxy chỉ cân bằng theo kết nối). Với compose (1 IP) không khác gì.
 *
 * Client chỉ biết danh sách pod lúc resolve DNS, và resolve lại khi một kết nối bị đóng (server
 * gửi GOAWAY vì MaxConnectionAge hoặc vì pod đang tắt). Hai điểm để rolling update không lỗi:
 * - dns_min_time_between_resolutions_ms 1s (mặc định 30s): khi mọi pod cũ cùng tắt mà client vừa
 *   resolve xong, nó phải chờ tới 30s mới được hỏi lại DNS để thấy pod mới; trong lúc đó mọi RPC
 *   thất bại ngay (đo ở B5: rolling restart inventory làm 503 trong ~1s).
 * - retryPolicy cho UNAVAILABLE: RPC gửi lên kết nối đúng lúc GOAWAY bị server từ chối
 *   (REFUSED_STREAM) dù chưa chạy gì, grpc-js không tự gửi lại như grpc-go (đo ở B5: 2/19.983 request
 *   503). Tối đa 3 lần, backoff ngẫu nhiên 50–500ms, sang pod khác (round_robin). Cố ý giữ ngắn:
 *   retry dài thì khi upstream sập thật gateway chờ quá GRPC_TIMEOUT (504 thay cho 503) và nhân
 *   tải lên service đang sự cố; retryThrottling tắt hẳn retry khi tỉ lệ lỗi cao.
 */
export const GRPC_CLIENT_CHANNEL_OPTIONS: ChannelOptions = {
  'grpc.dns_min_time_between_resolutions_ms': 1000,
  // Keepalive (đo ở B8): khi có RPC đang chạy, ping mỗi 10s, không có trả lời sau 3s thì coi kết nối
  // chết. Pod bị kill cứng không kịp đóng TCP; thiếu ping, RPC gửi vào kết nối đó treo tới hết
  // deadline (91 lỗi 504 khi kill pod order giữa full_flow). Server Go cho phép ping mỗi >= 5s.
  'grpc.keepalive_time_ms': 10_000,
  'grpc.keepalive_timeout_ms': 3_000,
  'grpc.service_config': JSON.stringify({
    loadBalancingConfig: [{ round_robin: {} }],
    // Ngừng retry khi lỗi nhiều (upstream sập thật): mỗi lỗi trừ 1 token, mỗi thành công cộng 0,1;
    // dưới 5 token thì không retry nữa, tránh nhân tải lên service đang sự cố.
    retryThrottling: { maxTokens: 10, tokenRatio: 0.1 },
    methodConfig: [
      {
        name: RETRYABLE_SERVICES.map((service) => ({ service })),
        retryPolicy: {
          maxAttempts: 3,
          initialBackoff: '0.05s',
          maxBackoff: '0.5s',
          backoffMultiplier: 2,
          retryableStatusCodes: ['UNAVAILABLE'],
        },
      },
    ],
  }),
};
