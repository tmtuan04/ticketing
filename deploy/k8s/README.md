# Triển khai trên Kubernetes (Phase 4)

> Toàn bộ hệ thống chạy trên cluster kind 3 node. Mọi service có từ 2 replica, cân bằng tải gRPC phía client, HPA, PDB và NetworkPolicy. **Rolling restart giữa lúc tải: 0 lỗi.** **Kill cứng pod order/payment giữa Saga và kill Redis giữa lúc tranh ghế: 17/17 bất biến vẫn PASS**, Redis chết không gây lỗi nào. Ba kịch bản load test của Phase 3 chạy trong cluster đều PASS.

Tài liệu này mô tả kiến trúc triển khai, cách dựng cluster và số đo của các kịch bản ở [PLAN.md](../../PLAN.md) mục 4.5. Lý do chi tiết của từng quyết định và những chỗ khác plan nằm ở các mục **Trạng thái B0–B8** (PLAN.md mục 4.6).

## Kiến trúc triển khai

```
máy host :80
   │ hostPort
   ▼
┌──────────────── node control-plane ────────────────┐
│  Traefik (namespace traefik)  /api → gateway        │
│                               /pay → payment        │
└─────────────────────────────────────────────────────┘
   │ HTTP (giữ tối đa 2.000 kết nối rảnh mỗi pod)
   ▼
┌──────────── 2 worker (namespace ticketing) ─────────────────────────────────┐
│ gateway ×2..6 (HPA) ─gRPC─► inventory-headless ×2..4 (HPA)                  │
│        │                ─► catalog-headless ×2 ─► inventory-headless        │
│        │                ─► order-headless ×2 ─► inventory, catalog          │
│ order ◄── Redpanda (Helm, 1 broker, topic 6 partition) ──► payment ×2       │
│ Postgres (StatefulSet + PVC)   Redis (1 pod, không cần lưu)                  │
└─────────────────────────────────────────────────────────────────────────────┘
```

| Thành phần | Cách triển khai |
|---|---|
| Cluster | kind: 1 control-plane (nhận cổng 80 của host) + 2 worker. CNI **Calico**: kindnet không thực thi được NetworkPolicy trên kernel WSL2 của Docker Desktop |
| Ingress | Traefik v3 (Helm chart). Ingress `/api` → gateway, `/pay` → payment, cắt prefix bằng Middleware |
| Hạ tầng | Postgres: StatefulSet, PVC 5Gi, 1 DB mỗi service. Redis: Deployment, không có volume vì Redis chỉ là lớp lọc. Redpanda: chart chính chủ + Job tạo topic |
| Service | Mỗi service gồm Deployment, Job migrate (Go: subcommand `migrate` nhúng sẵn migration; Nest: image `<svc>-migrate`) và ConfigMap/Secret sinh bằng Kustomize |
| Image | Tag theo git SHA, nạp vào node bằng `kind load` (không cần registry) |
| Cấu hình | `base/` (2 replica, HPA 2–4) + overlay `dev` (mặc định, 1 replica) và `loadtest` (CPU giống compose, rate limit nới, gateway 3–6) |

### Các quyết định chính

- **Cân bằng tải gRPC phía client.** gRPC giữ một kết nối HTTP/2 lâu dài, nên ClusterIP dồn mọi RPC vào một pod. Đã đo: 34.314 RPC vào 1 pod, 2 pod còn lại 0. Cách làm:
  - client trỏ vào Service headless với `round_robin`, resolve lại DNS tối thiểu mỗi 1s;
  - server đóng kết nối sau 30s (`MaxConnectionAge`) để client thấy pod mới;
  - retry ngắn khi gặp `UNAVAILABLE`, chỉ cho RPC đọc hoặc idempotent.

  Sau khi sửa, RPC chia đều 33.531 / 33.534 / 33.532.
- **Probe.**
  - Go: readiness hỏi tên gRPC service (có ping Postgres), liveness hỏi service rỗng. Postgres sập thì pod chỉ bị rút khỏi Service, không bị restart.
  - Gateway: readiness bằng **TCP**, không gọi `/healthz`, vì `/healthz` chạy chung event loop nên lúc quá tải mọi replica bị rút cùng lúc. Giữ ghế và đặt đơn cũng không cần Postgres.
  - Mọi pod có `preStop.sleep` 5s để các bên kịp bỏ pod trước khi app nhận SIGTERM.
- **Phát hiện peer chết.** Pod bị kill cứng không đóng TCP, nên mọi kết nối tới nó thành "lỗ đen":
  - client gRPC ping keepalive mỗi 10s khi có RPC đang chạy (server cho phép ping mỗi ≥ 5s);
  - Postgres bật TCP keepalive 30s;
  - client Redis có timeout ngắn và tự dựng lại kết nối.
- **NetworkPolicy.** Mặc định chặn mọi traffic vào namespace `ticketing`, rồi mở đúng theo đồ thị gọi giữa các service. Pod lạ không gọi được inventory hay Postgres; pod test phải mang label `app.kubernetes.io/component=loadtest`.
- **HPA, PDB, topology spread.**
  - HPA theo CPU 70% cho gateway và inventory; Deployment của hai service này không ghi `replicas` để HPA toàn quyền.
  - PDB `maxUnavailable: 1`.
  - Replica chia đều 2 worker (`maxSkew 1`, bỏ qua control-plane bị taint).

## Dựng cluster

Cần Docker Desktop, `kind`, `helm`, `kubectl`. Tắt stack compose trước (`make down`) để đủ RAM.

```bash
make k8s-up        # cluster kind + Calico + Traefik + metrics-server
make k8s-infra     # Postgres, Redis, Redpanda, topic, NetworkPolicy hạ tầng
make k8s-images    # build 8 image (tag git SHA) và kind load
make k8s-deploy    # Job migrate chạy xong rồi mới apply service; K8S_ENV=dev|loadtest|base
make k8s-e2e       # Postman collection qua http://localhost/api và /pay
make k8s-down      # xóa cả cluster
```

Secret của app sinh tự động từ `*.env.example` vào file `*.env` (đã gitignore). Không `kubectl apply -k` trực tiếp `infra/` hay `base/`: `init.sql` nằm ngoài thư mục, còn image trong `base/` chưa có tag. Tiện ích: `make k8s-psql`, `make k8s-rpk args="topic list"`.

### Kiểm thử trong cluster

```bash
K8S_ENV=loadtest make k8s-deploy
make k8s-seed && make k8s-loadtest script=contention && make k8s-verify    # hoặc full_flow, spike
make k8s-chaos scenario=roll                                                 # rolling restart inventory, gateway
SCRIPT=full_flow make k8s-chaos scenario=roll deploys="order payment catalog"
make k8s-chaos scenario=saga                                                 # kill cứng order, payment giữa Saga
make k8s-chaos scenario=redis                                                # kill cứng Redis giữa lúc tranh ghế
make k8s-lbtest                                                              # RPC mỗi pod inventory nhận
```

- Seed, k6 và verify chạy thành Job từ image `ticketing/loadtest` (`loadtest/Dockerfile`), dùng chung PVC `loadtest-data`.
- k6 đi qua Traefik như một client thật.
- `chaos.sh` (trong `test/`) tự seed, gây sự cố đúng lúc tải đang chạy, rồi chạy verify.
- Spike cần rate limit thật: `kubectl -n ticketing set env deploy/gateway RATE_LIMIT_HOLD=10`, gỡ bằng `RATE_LIMIT_HOLD-`.

## Kết quả kiểm thử (PLAN mục 4.5)

Máy: Windows 11, Docker Desktop (WSL2, 12 vCPU, ~9,7 GB), cả cluster dùng chung. Mỗi lần chạy là một event mới 100 ghế với 5.000 user. Kịch bản chaos dùng overlay `loadtest`.

| Kịch bản | Tải | Kết quả | Bất biến |
|---|---|---|---|
| Dựng từ cluster trống | `k8s-up` → `k8s-deploy` | mọi pod Ready, 5 Job migrate Complete | |
| Postman qua ingress | 74 request | 145/145 assertion PASS | |
| Scale inventory lên 3 | k6 trong cluster | RPC chia 33.531 / 33.534 / 33.532 | |
| HPA | 40 VU, 3 phút | gateway 1→3, inventory 1→3 trong ~60s; 246.048 request, **0 lỗi**; co về 1 sau 120s | |
| Pod lạ gọi nội bộ | busybox không label | bị chặn ở cả 8 cổng (inventory, catalog, order, Postgres, Redis, Redpanda, gateway, payment) | |
| `contention` (Phase 3) | 5.000 VU / 30s | 100/100 ghế, 670–1.330 RPS (dao động giữa các lần), lỗi 503 0,3–0,4% | 17/17 |
| `full_flow` (Phase 3) | 500 VU | 100 confirmed / 40 cancelled / 11 refunded, **0 lỗi** | 17/17 |
| `spike` (Phase 3) | 0→4.000 VU, rate limit 10/phút | 0 vượt rate limit, recovery 0 lỗi (p99 12,9ms), lỗi 503 0,12% | 17/17 |
| **Rolling restart** inventory → gateway | contention 500 req/s, 90s | 45.001 request, **0 lỗi**, p99 101ms | 17/17 |
| **Rolling restart** order → payment → catalog | full_flow 500 VU | 20.015 request, **0 lỗi**, `saga_stuck` 0 | 17/17 |
| **Kill cứng** pod order, rồi pod payment | full_flow 500 VU | Saga chạy tiếp: 100 confirmed / 46 cancelled / 8 refunded, `saga_stuck` 0; 22 lỗi 504 (0,1%) | 17/17 |
| **Kill cứng** pod Redis | contention 500 req/s, 90s | 45.001 request, **0 lỗi**, p99 1,02s; hold đi thẳng Postgres | 17/17 |

22 lỗi 504 khi kill cứng pod order là khoảng mù của keepalive: tối đa ~13s, gồm ping 10s (mức thấp nhất grpc-go cho phép) cộng 3s chờ trả lời. Các RPC tới pod vừa chết bị treo tới hết deadline 3s. Khi tắt pod bình thường (rolling restart) thì không có lỗi nào.

### So với compose (Phase 3)

| | compose | K8s |
|---|---|---|
| `contention` 5.000 VU | 2.614 RPS, 0 lỗi | 670–1.330 RPS, lỗi 503 0,3–0,4% |
| `contention` 1.000 req/s | p95 305ms, p99 1,49s | trung vị 89ms, p95 1,35s, p99 6,75s |
| `full_flow`, `spike` | 0 lỗi 5xx | `full_flow` 0 lỗi; `spike` 0,12% |

Ở mức quá tải gấp đôi, K8s chậm hơn compose vì các lý do sau:
- **Traefik:** tốn 3–5 core khi giữ 5.000 kết nối, và nằm chung node control-plane với API server và etcd.
- **Calico:** cộng thêm chi phí đóng gói gói tin.
- **CPU dùng chung:** mọi thứ chạy trên cùng 12 vCPU.
- **HPA không kịp:** HPA phản ứng chậm hơn một đợt tải 30s (metrics 15s cộng thời gian khởi động pod). Với flash sale phải tăng sẵn `minReplicas` trước giờ mở bán.

Lỗi 503 còn lại đều là `REFUSED_STREAM` của grpc-js. Server gửi GOAWAY khi kết nối hết tuổi, nhưng gateway đang quá tải nên xử lý GOAWAY trễ. Đã thử nới `retryThrottling` từ 10 lên 100 token: hết lỗi, nhưng thông lượng giảm còn **1/3** (317–354 so với 1.039–1.329 RPS) vì retry dồn thêm tải lên hệ thống đang quá tải. Vì vậy giữ 10 token: chịu ~0,3% lỗi lúc quá tải gấp đôi, còn ở tải bền vững (500 req/s) thì 0 lỗi.

## Lỗi chỉ lộ ra khi có tải thật trên K8s

Mỗi lỗi dưới đây được tìm thấy nhờ một phép đo và đã sửa:

| Hiện tượng | Nguyên nhân | Sửa |
|---|---|---|
| Rolling restart inventory: 503 trong ~1s | client chỉ resolve lại DNS sau 30s | resolve tối thiểu mỗi 1s |
| 2/19.983 request 503 khi kết nối hết tuổi | grpc-js không tự gửi lại RPC bị `REFUSED_STREAM` | `retryPolicy` 3 lần cho RPC idempotent |
| NetworkPolicy không chặn gì | kindnet thiếu tính năng nftables trên kernel WSL2, và không báo lỗi | đổi CNI sang Calico |
| Load test qua ingress chỉ đạt 13–20 RPS | Traefik bị OOMKilled ở limit 256Mi với ~6.300 kết nối | limit 1Gi |
| Traefik trả 503 cho 55% request | readiness `/healthz` của gateway trễ theo event loop lúc quá tải | readiness TCP |
| Traefik tốn 5,2 core | chỉ giữ 200 kết nối rảnh mỗi backend, phải mở/đóng TCP liên tục | `maxIdleConnsPerHost` 2.000 |
| Kill pod order: 94 lỗi 504 | kết nối gRPC tới pod chết treo tới hết deadline | gRPC keepalive (còn 22) |
| Kill pod payment: 44 lỗi 500 `too many clients` | kết nối "ma" của pod chết (TCP keepalive mặc định 2 giờ), và pool × số pod khi HPA giãn vượt 100 | `tcp_keepalives_*` 30s, `max_connections` 200 |
| Kill Redis: 3.118 request treo 60s, 1.065 lỗi 504 | lệnh Redis gửi vào kết nối chết chờ mãi (gateway) hoặc 3s × 3 lần (inventory) | gateway `commandTimeout` 1s + dựng lại kết nối; inventory timeout 300ms, không retry (về 0 lỗi) |
| Pod mới do HPA tạo chết một lần lúc khởi động | Calico chưa kịp thêm IP pod mới vào luật NetworkPolicy của Postgres | chưa sửa: pod tự restart và chạy bình thường ở lần sau |

## Giới hạn

- Mọi thứ chạy trên một máy, nên số đo hiệu năng chỉ dùng để so tương đối, không phản ánh cluster thật.
- Postgres, Redis và Redpanda mỗi thứ chỉ một bản. Kill Postgres hay Redpanda sẽ dừng phần hệ thống phụ thuộc vào chúng; ngoài phạm vi Phase 4.
- Web demo (`web/`) chưa đưa lên K8s.
