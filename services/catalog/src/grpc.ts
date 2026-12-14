import type { ChannelOptions } from '@grpc/grpc-js';
import { Transport, type GrpcOptions } from '@nestjs/microservices';
import type { HealthImplementation } from 'grpc-health-check';
import { TICKETING_CATALOG_V1_PACKAGE_NAME } from './catalog/catalog.pb';
import type { AppConfig } from './config';

// khớp với kiểu ts-proto sinh ra: field camelCase, int64 dạng string,
// field rỗng vẫn có giá trị mặc định (repeated => [])
export const PROTO_LOADER_OPTIONS = { keepCase: false, longs: String, defaults: true, arrays: true };

/**
 * channelOptions của gRPC client (catalog → inventory), giống gateway/src/common/grpc-client.ts:
 * - round_robin trên các IP mà DNS trả về: trên K8s url trỏ vào Service headless nên mỗi pod
 *   inventory một kết nối, RPC chia lần lượt (mặc định pick_first dồn mọi RPC vào một pod).
 * - resolve lại DNS tối thiểu mỗi 1s (mặc định 30s) để thấy pod mới ngay khi pod cũ tắt.
 * - gửi lại khi UNAVAILABLE (RPC bị từ chối lúc server gửi GOAWAY vì MaxConnectionAge hoặc pod tắt;
 *   grpc-js không tự gửi lại). InitEventInventory gọi lại an toàn (publish đã idempotent).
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
        name: [{ service: 'ticketing.inventory.v1.InventoryService' }],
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

/**
 * channelOptions của gRPC server catalog: đóng mỗi kết nối sau 30s (GOAWAY, RPC đang chạy có thêm
 * 10s để xong) để client (gateway) resolve lại DNS định kỳ và thấy pod catalog mới khi scale.
 * Giống MaxConnectionAge của inventory/order (Go).
 */
const GRPC_SERVER_CHANNEL_OPTIONS: ChannelOptions = {
  'grpc.max_connection_age_ms': 30_000,
  'grpc.max_connection_age_grace_ms': 10_000,
};

/** gRPC server của catalog (dùng chung cho main.ts và e2e test), kèm grpc.health.v1. */
export function grpcServerOptions(config: AppConfig, health: HealthImplementation, url?: string): GrpcOptions {
  return {
    transport: Transport.GRPC,
    options: {
      package: TICKETING_CATALOG_V1_PACKAGE_NAME,
      // protoPath tương đối với includeDirs
      protoPath: 'ticketing/catalog/v1/catalog.proto',
      url: url ?? `0.0.0.0:${config.grpcPort}`,
      loader: { includeDirs: [config.protoDir], ...PROTO_LOADER_OPTIONS },
      channelOptions: GRPC_SERVER_CHANNEL_OPTIONS,
      onLoadPackageDefinition: (_pkg, server) => health.addToServer(server),
    },
  };
}
