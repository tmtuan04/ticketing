# Plan: Hệ thống bán vé Flash Sale (NestJS + Go), Phase 1–4

## Context
Mục tiêu là một project microservice thiên về backend để đưa vào CV, giải quyết các bài toán thật: nhiều người tranh cùng một ghế, giữ chỗ có TTL, thanh toán lỗi giữa chừng (Saga/Outbox) và chứng minh **không bán vượt** bằng load test.
Thư mục `nestjs_golang/` đang trống. Máy đã có Node 22 và Docker 27, **chưa cài Go**.

Các lựa chọn đã chốt: **Redpanda** (tương thích Kafka API), **thư mục đơn giản + Makefile + buf**, **Prisma (Nest) + pgx/sqlc (Go)**.

Phạm vi: Phase 1 (core giữ ghế), Phase 2 (Order Saga + Payment + Outbox), Phase 3 (k6 + kiểm tra bất biến), Phase 4 (triển khai lên Kubernetes, chạy nhiều replica và rolling update mà vẫn giữ bất biến). Chưa làm Observability, Waiting Room, Notification.

---

## Kiến trúc & cấu trúc repo

```
nestjs_golang/
├── proto/                     # nguồn gRPC dùng chung
│   ├── buf.yaml, buf.gen.yaml
│   └── ticketing/{catalog,inventory,order}/v1/*.proto
├── gen/go/                    # code Go sinh từ proto (module riêng)
├── gen/ts/                    # code TS sinh bằng ts-proto (outputServices=grpc-js, nestJs=true)
├── services/
│   ├── gateway/    (NestJS)   REST công khai, Auth/User, JWT, rate limit, gọi gRPC xuống dưới
│   ├── catalog/    (NestJS)   Event, sơ đồ ghế, giá vé, gRPC server + REST admin qua gateway
│   ├── payment/    (NestJS)   Phase 2: cổng thanh toán giả lập, webhook, idempotency
│   ├── inventory/  (Go)       Giữ/nhả/xác nhận ghế: Redis Lua + Postgres làm nguồn dữ liệu gốc
│   └── order/      (Go)       Phase 2: tạo đơn, điều phối Saga, outbox relay
├── deploy/
│   ├── docker-compose.yml     postgres, redis, redpanda, redpanda-console, các service
│   ├── postgres/init.sql      tạo DB riêng: auth_db, catalog_db, inventory_db, order_db, payment_db
│   └── k8s/                   Phase 4: kind config, Kustomize base/overlays, Helm values cho hạ tầng
├── loadtest/k6/               Phase 3
├── go.work                    gom gen/go, services/inventory, services/order
└── Makefile                   proto, sqlc, migrate, up/down, test, loadtest
```

**Giao tiếp:**
- Client → Gateway: REST/JSON.
- Gateway → Catalog/Inventory/Order: **gRPC**, propagate `user_id` và `x-request-id` qua metadata.
- Phase 2: Order ↔ Payment chạy **bất đồng bộ qua Redpanda**. Order → Inventory vẫn là gRPC đồng bộ, do orchestrator gọi.

**Thư viện:**
- Go: `grpc-go`, `pgx/v5`, `sqlc`, `go-redis/v9`, `franz-go`, `golang-migrate`, `log/slog`, `testcontainers-go`.
- Nest (**Nest 12, Node 24** theo `.nvmrc`; Nest CLI 12 không chạy trên Node 22.12): `@nestjs/microservices` (gRPC transport), `@grpc/grpc-js`, `ts-proto`, Prisma 7 (`@prisma/adapter-pg`), `@nestjs/jwt` (guard tự viết, không dùng passport), `@nestjs/throttler` (Redis storage tự viết bằng Lua), `kafkajs`, `class-validator`. Các service Nest là npm workspaces ở root.

---

## Phase 0: Chuẩn bị (≈0.5 ngày)
1. Cài Go 1.23+, `buf`, `sqlc`, `protoc-gen-go`, `protoc-gen-go-grpc`, `golang-migrate`.
2. Tạo khung repo, `go.work`, `Makefile`, `.editorconfig`, `.gitignore`, rồi `git init`.
3. `docker-compose.yml` cho hạ tầng: Postgres 16 (1 instance, 5 database), Redis 7, Redpanda + Console.
4. `buf.gen.yaml` sinh code cho Go và TS. Target `make proto`.

## Phase 1: Core giữ ghế (≈1.5–2 tuần)

### 1.1 Gateway (NestJS, `auth_db`)
- Module `auth`: register, login, refresh token (rotation, lưu hash refresh token), RBAC với role `user` | `admin`.
- `JwtAuthGuard` toàn cục, decorator `@Roles('admin')`.
- `@nestjs/throttler` dùng Redis storage: rate limit theo user và IP, endpoint giữ ghế có giới hạn chặt hơn.
- Các gRPC client tới catalog và inventory. Exception filter map gRPC status sang HTTP (ví dụ `ALREADY_EXISTS`/`FAILED_PRECONDITION` → 409).

**Trạng thái M1 (đã xong):** register/login/refresh (rotation + phát hiện dùng lại token → thu hồi cả family)/logout/me, mật khẩu hash bằng scrypt, admin tạo từ `ADMIN_EMAIL`/`ADMIN_PASSWORD`. Rate limit fail-open khi Redis sập, bucket riêng cho auth (theo IP) và hold (theo user). Route giữ ghế: `GET /events/:id/seats`, `POST /events/:id/holds` (bắt buộc `Idempotency-Key`), `GET|DELETE /holds/:id`. gRPC client tới catalog để sang M2. Test: unit + e2e (testcontainers Postgres/Redis + InventoryService giả in-process).

### 1.2 Catalog (NestJS, `catalog_db`)
- Bảng: `events`, `venues`, `seats` (section/row/number), `ticket_tiers` (giá).
- REST admin (qua gateway): tạo event, sinh sơ đồ ghế, đặt giá, **publish** event.
- gRPC: `GetEvent`, `ListSeats`.
- Khi publish, gọi `inventory.InitEventInventory(event_id, seat_ids[])` (idempotent). Phase 2 có thể chuyển sang outbox event.

**Trạng thái M2 (đã xong):** service Nest chỉ chạy gRPC (port 50052) kèm `grpc.health.v1`. Prisma lưu `venues`, `events` (draft|published), `ticket_tiers` (giá BigInt, 1 loại tiền/event), `seats` (sinh bằng `generate_series`, idempotent theo `(event, section, row, number)`, giới hạn `MAX_SEATS_PER_EVENT`). `ListEvents` phân trang keyset `(starts_at, id)`, thêm field `include_drafts` vào proto. Publish khóa hàng event (`FOR UPDATE`), gọi InitEventInventory rồi mới đổi status: inventory lỗi/timeout thì event vẫn draft, gọi lại an toàn; sau publish sơ đồ ghế bị khóa (FAILED_PRECONDITION → 409). Gateway: public `GET /events`, `GET /events/:id`, `GET /events/:id/seats` (ghép sơ đồ ghế của catalog với trạng thái từ inventory, event draft trả 404); admin `POST /admin/venues`, `POST|GET /admin/events`, `GET /admin/events/:id`, `POST /admin/events/:id/seats`, `POST /admin/events/:id/publish`. Test: unit validation + e2e catalog (testcontainers Postgres + inventory giả, gồm cả case GenerateSeats chạy song song với publish) + e2e gateway (catalog/inventory giả).

### 1.3 Inventory (Go, `inventory_db` + Redis), trọng tâm của project
**Nguồn dữ liệu gốc là Postgres:**
```sql
seat_inventory(event_id, seat_id, status  -- available|held|sold
               , hold_id, held_until, version, PRIMARY KEY(event_id, seat_id))
holds(id, event_id, user_id, seat_ids[], status, expires_at, idempotency_key UNIQUE)
```
**Luồng `HoldSeats(user, event, seat_ids, idem_key)`:**
1. **Redis Lua** (atomic, đường nhanh): kiểm tra mọi key `seat:{event}:{seat}` đều trống. Nếu trống thì `SET ... PX ttl` cho tất cả, ngược lại trả về danh sách ghế bị chiếm. Phần lớn request tranh chấp bị loại ở đây và không chạm DB.
2. **Postgres** (chốt chặn cuối):
   `UPDATE seat_inventory SET status='held', hold_id=$1, held_until=$2 WHERE event_id=$3 AND seat_id=ANY($4) AND (status='available' OR (status='held' AND held_until<now()))`.
   Nếu `rowsAffected != len(seat_ids)` thì rollback và nhả các key Redis vừa set.
3. Insert vào `holds`. Trùng `idempotency_key` thì trả lại hold cũ.

**Các RPC khác:**
- `ReleaseHold(hold_id)`.
- `ConfirmHold(hold_id)`: `held → sold` với điều kiện `hold_id` khớp và `held_until > now()`.
- `GetHold`.

**Reaper goroutine:** mỗi vài giây quét `held_until < now()` bằng `FOR UPDATE SKIP LOCKED`, trả ghế về `available`. Redis key tự hết hạn nhờ PX.

**Giới hạn:** tối đa N ghế mỗi hold, mỗi user chỉ có 1 hold active cho mỗi event.

**Cấu trúc code:** `cmd/server`, `internal/{grpc,service,repo(sqlc),redisx(lua),reaper}`, `migrations/`, `queries/`.

### 1.4 Kiểm thử Phase 1
- Integration test Go với testcontainers (Postgres + Redis): **1000 goroutine tranh 10 ghế**, assert mỗi ghế có ≤ 1 holder và DB khớp Redis.
- Test TTL: hold xong chờ hết hạn, reaper trả ghế, user khác giữ được.
- e2e cho Nest bằng supertest: register, login, admin tạo và publish event, user giữ ghế.

**Hoàn thành Phase 1 khi:** `make up` chạy đủ stack, và giữ, nhả, hết hạn ghế qua REST hoạt động đúng.

---

## Phase 2: Order Saga + Payment + Outbox (≈2 tuần)

### 2.1 Order (Go, `order_db`): Saga orchestration
```sql
orders(id, user_id, event_id, hold_id UNIQUE, amount, status, payment_deadline, version)
order_saga_log(order_id, step, status, detail, created_at)   -- audit, phục vụ debug
idempotency_keys(key, user_id, request_hash, response, created_at)
outbox(id, aggregate_id, topic, key, payload jsonb, created_at, published_at)
inbox(message_id PK, processed_at)                           -- consumer idempotency
```
**Máy trạng thái:**
`PENDING → AWAITING_PAYMENT → PAID → CONFIRMED`; nhánh lỗi: `→ CANCELLED`, hoặc `PAID → REFUNDING → REFUNDED`.

| Bước | Hành động | Khi lỗi / bù trừ |
|---|---|---|
| 1 | `CreateOrder(hold_id, Idempotency-Key)`: verify hold qua gRPC, insert order + outbox `payment.requested` **trong cùng 1 transaction** | Hold không hợp lệ thì trả 409 |
| 2 | Consume `payment.succeeded` → `inventory.ConfirmHold` → `CONFIRMED`, outbox `order.confirmed` | Confirm thất bại (hold đã hết hạn) → outbox `payment.refund_requested` → `REFUNDED` |
| 3 | Consume `payment.failed` | `inventory.ReleaseHold` → `CANCELLED` |
| 4 | Timeout worker: quá `payment_deadline` | `ReleaseHold` + `CANCELLED`. Nếu payment thành công đến muộn thì xử lý như bước 2 (refund) |

**Ràng buộc:** TTL của hold phải **lớn hơn** payment deadline cộng một khoảng đệm. Khi tạo order sẽ gọi gia hạn hold, thêm RPC `ExtendHold` vào inventory.

**Trạng thái M4 (đã xong):** xong M4.1 (`order.proto`, `inventory.ExtendHold`), M4.2 (`ExtendHold` chỉ kéo dài, chặn bởi `MAX_HOLD_EXTENSION` 15m; Redis chỉ `PEXPIREAT` key còn thuộc hold, không tạo lại key đã mất) và M4.3 (order service cổng 50053: `CreateOrder` = GetHold → tính tiền từ catalog → ExtendHold(`PAYMENT_TIMEOUT` 10m + `HOLD_BUFFER` 2m) → 1 transaction ghi `orders` + `order_saga_log` + `outbox`; `GetOrder`; chép `x-request-id` xuống inventory/catalog). Khác plan: (1) bỏ bảng `idempotency_keys`, idempotency bằng `UNIQUE(user_id, idempotency_key)` trên `orders` và `order_id` = UUID v5 từ (user, key), giống holds của inventory; (2) `amount` do order tính từ giá vé của catalog, không nhận từ client. M4.4 xong: relay trong order (`internal/outbox`) poll mỗi 500ms, mỗi lô một transaction `FOR UPDATE SKIP LOCKED` → `ProduceSync` → `published_at`, lỗi thì ROLLBACK + backoff tới 10s; header `message_id`/`type`; job compose `redpanda-init` tạo `payment.commands`, `payment.events`, `order.events` (3 partition), không bật auto-create. M4.5 xong: gateway `POST /orders` (bắt buộc `Idempotency-Key`, body chỉ `{holdId}`, bucket rate limit `order` = `RATE_LIMIT_ORDER` 10/phút/user) và `GET /orders/:id` (chủ đơn hoặc admin); e2e với OrderService giả; Postman thêm folder `5. Orders` (55 request, 110 assertion trên stack thật).

### 2.2 Transactional Outbox + consumer (dùng chung pattern cho Go và Nest)
- **Relay:** poll `SELECT ... WHERE published_at IS NULL ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED`, publish lên Redpanda với key = `order_id` để giữ thứ tự theo đơn, sau đó set `published_at`. Đảm bảo at-least-once.
- **Consumer:** trong cùng transaction nghiệp vụ, insert `inbox(message_id)`; nếu trùng thì bỏ qua (exactly-once về mặt hiệu ứng).
- **Retry:** exponential backoff tối đa N lần, sau đó đẩy sang `<topic>.dlq` kèm header lỗi.
- **Topics:** `payment.commands` (requested / refund_requested), `payment.events` (succeeded / failed / refunded), `order.events`.

### 2.3 Payment (NestJS, `payment_db`)
- Consume `payment.requested`: tạo `payment_intent`, idempotent theo `order_id` (UNIQUE).
- **Cổng thanh toán giả lập:** `POST /mock-gateway/pay/:intentId { outcome: success|fail|timeout, delayMs }`. Sau đó cổng gọi **webhook** `POST /payments/webhook` có chữ ký **HMAC**.
- Webhook: verify chữ ký, dedup theo `provider_event_id`, cập nhật intent, ghi outbox `payment.succeeded|failed`.
- Endpoint REST do client gọi phải có header `Idempotency-Key`.
- Relay outbox chạy bằng `@nestjs/schedule` interval, publish qua kafkajs.

**Trạng thái M5 (đã xong):** service Nest `services/payment` (HTTP port 3001, `payment_db`, Prisma). Consumer kafkajs (group `payment`) đọc `payment.commands`: inbox (`message_id`) + `payment_intents` (UNIQUE `order_id`) trong 1 transaction; payload sai contract thì log và bỏ qua (DLQ để M6); `type` chưa hỗ trợ thì ghi inbox rồi bỏ qua. Cổng giả lập `POST /mock-gateway/pay/:intentId {outcome, delayMs}` (bắt buộc `Idempotency-Key`, mỗi intent 1 charge: cùng key thì trả lại charge cũ, khác key thì 409) trả 202; charge lưu trong `mock_charges`, worker gửi webhook bền vững (lease bằng `UPDATE ... SKIP LOCKED`, retry backoff tối đa 30s, id sự kiện cố định `evt_<charge>`). Webhook `POST /payments/webhook` xác minh HMAC-SHA256 trên body thô (header `x-mock-signature: t=..,v1=..`, cho lệch tối đa 5 phút), chống trùng bằng `webhook_events`, `requires_payment → succeeded|failed`, ghi outbox `payment.succeeded|failed` (topic `payment.events`, key `order_id`, payload snake_case); intent đã ở trạng thái cuối thì giữ kết quả đầu tiên. `GET /payments/orders/:orderId` để client poll intent. Khác plan: (1) relay và worker webhook là vòng poll tự viết có backoff (`PollLoop`) thay cho `@nestjs/schedule`, để tick sau không chồng lên tick trước; (2) payment REST gọi thẳng, không qua gateway (giống cổng thanh toán bên thứ ba; ingress ở Phase 4 mở riêng các route này); (3) phải đăng ký codec snappy (`kafkajs-snappy`) vì franz-go mặc định nén snappy còn kafkajs không có sẵn. Test: unit (config, chữ ký, parse contract) + e2e (testcontainers Postgres + Redpanda, producer nén snappy giống Go: trùng message, poison message, success/fail/timeout/delay, idempotency, pay đồng thời, chữ ký sai/cũ/bị sửa, webhook trùng); Postman thêm folder `6. Payment` (62 request, 122 assertion trên stack thật). Đơn vẫn ở `awaiting_payment`: order consume `payment.events` là việc của M6.

### 2.4 Kiểm thử Phase 2
- Happy path: hold → order → pay success → `CONFIRMED`, ghế ở trạng thái `sold`.
- Pay fail → `CANCELLED`, ghế trả về `available`.
- Payment thành công **sau** khi hold hết hạn → refund.
- Gửi trùng webhook hoặc message → chỉ xử lý 1 lần.
- **Chaos:** `docker stop payment` giữa luồng rồi start lại → Saga tiếp tục chạy (outbox chưa publish vẫn còn trong DB).
- Poison message → message nằm trong DLQ, xem được trên Redpanda Console.

**Trạng thái M6 (đã xong):** order consume `payment.events` (franz-go, group `order`, `AutoCommitMarks` + `BlockRebalanceOnPoll`, mỗi partition một goroutine). Mỗi message chạy trong 1 transaction: inbox → `SELECT order FOR UPDATE` → gọi inventory (ConfirmHold/ReleaseHold, idempotent) **trong lúc giữ khóa** → `orders` + `order_saga_log` + outbox. `payment.succeeded`: confirm được → `confirmed` + `order.confirmed`; hold hết hạn → `refunding` (reason `hold_expired`) + `payment.refund_requested`; đơn đã `cancelled` → `refunding` (reason `paid_after_cancel`). `payment.failed` → nhả ghế, `cancelled` (`payment_failed`) + `order.cancelled`. `payment.refunded` → `refunded` + `order.refunded`. Timeout worker (`internal/expiry`, mỗi `EXPIRY_INTERVAL` 2s) khóa lô đơn quá hạn bằng `SKIP LOCKED` → ReleaseHold → `cancelled` (`payment_timeout`); hold đã bán thì bỏ qua cho consumer, inventory sập thì dừng lô. Payment xử lý `payment.refund_requested` (`succeeded → refunded`, thêm `refund_reason`/`refunded_at`, outbox `payment.refunded`). Retry/DLQ giống nhau ở cả Go và Nest: sai contract → `<topic>.dlq` ngay; lỗi tạm thời (inventory/Postgres sập) → retry mãi với backoff; lỗi khác → `CONSUMER_MAX_ATTEMPTS` (5) lần rồi DLQ; header `dlq_error`, `dlq_source_topic|partition|offset`, `dlq_attempts`. `redpanda-init` tạo thêm `payment.commands.dlq`, `payment.events.dlq`; compose cho override `PAYMENT_TIMEOUT`. Khác plan: (1) không lưu trạng thái `paid`: payment.succeeded và ConfirmHold nằm trong cùng transaction nên đơn đi thẳng `awaiting_payment → confirmed|refunding`, `paid` chỉ có trong saga log; (2) thêm nhánh `cancelled → refunding` cho tiền về sau khi đơn bị hủy; (3) lỗi tạm thời không vào DLQ (vào DLQ sẽ bỏ dở một khoản thanh toán thật chỉ vì inventory sập vài phút); (4) refund của cổng giả lập là tức thì, không có webhook riêng. Test: Go integration (saga đủ nhánh, rollback khi inventory sập, message sai, timeout worker, race 30 đơn giữa consumer và timeout worker: chỉ ra `confirmed`+sold hoặc `refunding`+released; consumer trên Redpanda thật: thứ tự theo key, commit offset qua restart, DLQ, retry lỗi tạm thời), Nest unit + e2e (refund, refund trùng/không hợp lệ, DLQ); Postman thêm folder `7. Saga` và `8. Payment timeout + refund` (96 request, 180 assertion trên stack thật với `HOLD_TTL=15s PAYMENT_TIMEOUT=20s`). Chaos chạy tay trên stack thật đều đạt: dừng order khi tiền về → start lại thì `confirmed`; dừng payment trước khi nhận lệnh → start lại thì intent được tạo và luồng fail chạy tiếp; dừng inventory khi tiền về → order retry, inventory lên lại thì `confirmed`; poison message trên `payment.events` → `payment.events.dlq`.

---

## Phase 3: Load test + chứng minh bất biến (≈1 tuần)

### 3.1 Chuẩn bị
- Script seed: 1 event với **100 ghế**, **5.000 user**, sinh sẵn JWT ra file JSON để k6 đọc, tránh login làm nhiễu số đo.
- Profile `loadtest` trong compose: nới rate limit, giới hạn CPU/RAM cho từng container để kết quả tái lập được.

### 3.2 Kịch bản k6 (`loadtest/k6/`)
1. `contention.js`: 5.000 VU cùng lúc giữ **cùng một tập ghế hot** (ramp tức thì). Đo RPS, p95/p99, tỉ lệ 409.
2. `full_flow.js`: hold → order → mock pay (ngẫu nhiên 70% success, 20% fail, 10% không trả) → poll trạng thái order.
3. `spike.js`: 0 → peak trong 10s, kiểm tra rate limit và việc hệ thống không sập.

### 3.3 Kiểm tra bất biến (`loadtest/verify.sql` + script)
- Mỗi `(event_id, seat_id)` có tối đa 1 vé sold, và tổng số sold ≤ capacity.
- Số order `CONFIRMED` = số ghế `sold`.
- Mọi order có payment `succeeded` nhưng không có ghế đều phải ở trạng thái `REFUNDED`.
- Không còn ghế `held` quá hạn sau khi reaper chạy.
- Không còn outbox chưa publish sau khi hệ thống ổn định.

### 3.4 Kết quả
`docs/loadtest.md` ghi cấu hình máy, các số đo, ảnh chụp k6 summary, và câu chốt kiểu: *"5.000 user tranh 100 ghế: X RPS, p99 Y ms, 0 vé bán vượt"*.
Viết thêm `README.md` có sơ đồ kiến trúc và sequence diagram của Saga.

**Trạng thái M7 (đã xong):** xong seed, profile load test, `contention.js`, verify. Quy trình: `make loadtest-up` → `make seed` → `make loadtest script=contention` → `make verify` (`make loadtest-down && make up` để về stack dev). `loadtest/seed.mjs` tạo event 100 ghế qua REST admin như thật, còn 5.000 user thì ghi thẳng vào `auth_db` và tự ký JWT bằng secret của gateway (TTL 6h), ghi ra `loadtest/.data/seed.json` (gitignore). Mỗi lần seed là một event mới nên các lần chạy độc lập. Khác plan: (1) profile load test là file override `deploy/docker-compose.loadtest.yml` (nới rate limit, `LOG_LEVEL=warn`, giới hạn CPU/RAM từng container), không phải compose profile, vì profile chỉ bật/tắt service chứ không đổi env/limit; k6 chạy bằng image `grafana/k6` trong network của compose, không cần cài; (2) không dùng một file `verify.sql`: ba DB riêng nên không JOIN chéo được, `loadtest/verify.mjs` kiểm tra trong từng DB bằng SQL và kiểm tra chéo DB trong JS (16 bất biến: không ghế nào thuộc 2 hold còn hiệu lực/2 đơn confirmed, ghế ↔ hold, ghế sold ↔ đơn confirmed, trạng thái đơn ↔ payment intent, reaper/timeout worker đã dọn, outbox của order và payment đã publish hết), thử lại tới khi ổn định (`VERIFY_TIMEOUT_SEC`, mặc định 90s), thoát mã 1 nếu FAIL; đã kiểm chứng bằng cách sửa tay một ghế thành `sold` → 2 bất biến FAIL; (3) gateway chạy 3 replica sau nginx (`gateway-lb`, `deploy/loadtest/nginx.conf`) trong profile load test: một tiến trình Node bão hòa ở ~960 RPS (4,6% lỗi 504/timeout) trong khi inventory mới dùng ~20% CPU; (4) sửa gateway để chạy sau LB: `keepAliveTimeout` 65s (dài hơn keepalive 4s của nginx, tránh reset → 502) và listen backlog 4096 thay cho 511 (5.000 VU làm tràn hàng đợi accept, ListenOverflows hàng chục nghìn, SYN cookie → reset). Phase 4 sau ingress cũng cần hai điểm này; (5) `contention.js` có hai chế độ: mặc định 5.000 VU không nghỉ (closed model, stress test, p99 lúc này chỉ phản ánh hàng đợi quá tải) và `RATE=n` (open model, đo latency ở tải bền vững).
Số đo sơ bộ (Docker Desktop trên Windows, VM 12 vCPU/8 GB, 3 replica gateway): 5.000 VU tranh 100 ghế trong 30s → 2.614 RPS, 0 lỗi ngoài 201/409, 100/100 ghế có chủ, trung vị 240ms, p90 395ms, p99 ~30s (Node phục vụ không công bằng khi quá tải ~2 lần: nginx log cho thấy request chờ trong gateway trước handler); open model 1.000 req/s → p95 305ms, p99 1,49s; 2.000 req/s → trung vị 20ms, p95 260ms, p99 3,47s; mọi lần chạy verify 16/16 PASS.
`full_flow.js` (xong): mỗi VU xem sơ đồ ghế → giữ ghế còn trống → tạo đơn → poll intent → trả tiền theo `MIX` → poll đơn tới trạng thái cuối và so với kết quả mong đợi của nhánh; có vé thì dừng, đơn hủy thì mua lại (ghế được nhả quay lại "chợ"). Khác plan: `MIX` mặc định 65/20/10/5 (success/fail/abandon/late), thêm nhánh `late` (trả thành công nhưng webhook về sau deadline → `refunded/paid_after_cancel`) vì đó là nhánh duy nhất đi qua hoàn tiền; `MIX=70,20,10,0` để chạy đúng plan. Profile load test hạ `PAYMENT_TIMEOUT` của order xuống 30s để nhánh abandon/late xong trong một lần chạy. verify thêm bất biến thứ 17: webhook của cổng giả lập (charge của event) đã gửi hết, để không chốt kết quả khi webhook trả muộn còn chưa về.
Kết quả: 50 VU → 0 lỗi, đủ 4 nhánh, saga success/fail trung vị ~2,2s, intent sẵn sàng sau ~1s (outbox → Redpanda → payment), verify 17/17 PASS. 500 VU → **catalog là nút thắt** (contention.js không chạm tới): sơ đồ ghế và `CreateOrder` (order gọi `GetEvent` + `ListSeats` để tính giá) đều qua catalog, một tiến trình Node 1 CPU bão hòa ở ~100 lượt sơ đồ ghế/s (~5ms CPU mỗi RPC: Prisma + mã hóa proto-loader) → 48% sơ đồ ghế và 95% `POST /orders` bị 504 (deadline 3s), 2 phút chỉ bán được 59/100 ghế; dù vậy verify vẫn 17/17 PASS (quá tải chỉ làm mất doanh thu, không bán vượt/mất tiền). Lần chạy đầu sau khi dựng stack cũng 504 ở 5s đầu vì cùng nguyên nhân (đợt mở bán dồn vào catalog còn lạnh).
**Sửa: cache dữ liệu catalog của event đã publish** (bất biến sau publish: không có RPC nào sửa event/hạng vé/ghế, `GenerateSeats` bị khóa) nên không cần TTL hay invalidate; event draft không cache. Gateway: `PublishedCatalogCache` (`services/gateway/src/catalog/catalog.cache.ts`) cho `GET /events/:id` và phần catalog của sơ đồ ghế, trạng thái ghế vẫn hỏi inventory mỗi request. Order: `priceCache` (`services/order/internal/service/pricing.go`) giữ bảng giá theo ghế cho `CreateOrder`. Cả hai gộp request trùng khi cache trống (Promise dùng chung / `singleflight`, request dẫn đầu bị hủy không làm hỏng request đang chờ) để đợt mở bán chỉ gọi catalog một lần, giới hạn số event giữ trong bộ nhớ (bỏ event cũ nhất), không cache lỗi. Sau khi sửa, 500 VU trên stack vừa khởi động (cache lạnh): **0 lỗi** (trước: 8.364 lỗi 504), bán hết 100/100 ghế, sơ đồ ghế trung vị 4,5ms (trước 2,99s), `POST /orders` trung vị 605ms / p95 1,2s, saga success trung vị 4,9s, verify 17/17 PASS. Đuôi p99 ~2s của sơ đồ ghế/giữ ghế/tạo đơn chỉ rơi vào đợt mở bán đầu tiên.
`spike.js` (xong): 0 → `PEAK` (mặc định 4.000) user trong 10s, giữ đỉnh 30s, rút về 0; mỗi VU bấm giữ ghế liên tục không nghỉ, với **rate limit thật** (`RATE_LIMIT_HOLD=10 make loadtest-up`; `setup()` gửi LIMIT+1 request body sai để thăm dò, không thấy 429 thì dừng test và báo cách chạy lại). Kiểm tra: chỉ có 201/409/429 (không 5xx/lỗi kết nối), không user nào lọt quá giới hạn của fixed window (kiểm phía client theo từng VU), ≥ 50% request bị 429, tổng ghế giữ ≤ số ghế, rồi pha `recovery` (sau spike, 20 req/s từ nhóm user chưa bị chặn) phải 0 lỗi và p95 < 500ms. Khác plan: chỉ đánh vào route giới hạn theo user (giữ ghế); route công khai (sơ đồ ghế) giới hạn theo IP mà mọi VU k6 chung một IP, và gateway lấy IP từ hop nginx (`TRUST_PROXY=1`) nên không giả `X-Forwarded-For` được (đúng về bảo mật). Kết quả: ~96.000 request trong 50s, 0 lỗi ngoài 201/409/429, 74% bị 429, 0 vi phạm giới hạn, giữ đúng 100/100 ghế, recovery 401/401 thành công với p95 7,8ms, không container nào restart, verify 17/17 PASS. Đuôi latency lúc đỉnh vẫn dài (409 p95 ~32s, 429 p99 8s): closed model 4.000 VU không nghỉ vượt năng lực 3 replica gateway, và 429 không rẻ như mong đợi vì gateway vẫn verify JWT + gọi Redis trước khi chặn. Muốn cắt tải rẻ hơn thì chặn sớm ở LB/ingress (vd. `limit_req` của nginx), để dành cho Phase 4.
`README.md` (xong): sơ đồ kiến trúc, sequence diagram giữ ghế và Saga, máy trạng thái đơn (Mermaid), bảng cơ chế tin cậy, bảng kết quả 3 kịch bản load test kèm câu chốt, hướng dẫn chạy.
File kết quả chi tiết (xong): `loadtest/RESULTS.md` (đặt ngoài `docs/` vì `docs/` bị gitignore) ghi cấu hình máy và giới hạn từng container, 17 bất biến, số đo đầy đủ của 3 kịch bản (latency từng bước, thời gian Saga theo nhánh, trước/sau khi cache catalog) và câu chốt; README link tới đó. **M7 xong.**

---

## Phase 4: Triển khai trên Kubernetes (≈1–1.5 tuần)

Mục tiêu: chạy toàn bộ hệ thống trên cluster local, **mỗi service ≥ 2 replica**, và chứng minh các bất biến của Phase 3 vẫn đúng khi pod bị kill hoặc đang rolling update giữa lúc tải cao. Compose vẫn giữ để dev hằng ngày; K8s là môi trường "giống production".

### 4.0 Công cụ
- **kind** (chạy trên Docker có sẵn, dựng 1 control-plane + 2 worker để test phân tán pod). `kubectl` đã có (v1.30, kèm Kustomize).
- Cài thêm `kind`, `helm`. Tuỳ chọn: `k9s` để quan sát, `tilt` hoặc `skaffold` cho vòng lặp dev.
- `ingress-nginx` (bản cho kind) và `metrics-server` (bắt buộc cho HPA).

### 4.1 Cấu trúc manifest
```
deploy/k8s/
├── kind-config.yaml            1 control-plane + 2 worker, map port 80/443 ra host cho ingress
├── infra/
│   ├── postgres/               StatefulSet + PVC + Service, init.sql nạp qua configMapGenerator
│   ├── redis/                  StatefulSet 1 replica (chỉ là cache/lọc nhanh, mất dữ liệu vẫn đúng)
│   └── redpanda-values.yaml    Helm chart chính chủ của Redpanda, 1 broker, giới hạn RAM cho máy dev
├── base/                       Kustomize: mỗi service có deployment, service, configmap, hpa, pdb
│   ├── gateway/ catalog/ payment/ inventory/ order/
│   ├── jobs/                   migrate cho từng DB, tạo topic Redpanda
│   └── ingress.yaml
└── overlays/
    ├── dev/                    1 replica, log debug, resource nhỏ
    └── loadtest/               ≥ 2–3 replica, rate limit nới, resource cố định để kết quả tái lập được
```
- **Hạ tầng:** Postgres và Redis tự viết StatefulSet cho đơn giản và dễ hiểu; Redpanda dùng Helm chart chính chủ vì cấu hình advertised address trong K8s khá rắc rối. (Nâng cấp tuỳ chọn: thay Postgres bằng operator CloudNativePG.)
- **Image:** tag theo git SHA, build rồi `kind load docker-image` (không cần registry). Không dùng tag `latest` để rollout luôn có thay đổi thật.

### 4.2 Điều chỉnh code cho chạy trên K8s
Phần lớn đã có sẵn (inventory có gRPC health server, `hs.Shutdown()` rồi `GracefulStop()` khi nhận SIGTERM, log JSON ra stdout). Kiểm tra lại lúc bắt đầu Phase 4: gateway đã có `trust proxy` (`TRUST_PROXY`), cả ba service Nest đã gọi `enableShutdownHooks()`, Dockerfile Nest đã có target `migrate` dùng lại được cho Job; còn thiếu là khoảng chờ giữa `hs.Shutdown()` và `GracefulStop()` (hiện gọi liền nhau) và migration Go vẫn mount thư mục `migrations/` từ host vào image `migrate/migrate`. Cần bổ sung:
- **Migration thành Job:** Go nhúng migrations bằng `embed` + `golang-migrate` source `iofs`, thêm subcommand `inventory migrate` (cùng image nên schema luôn khớp code). Nest chạy `prisma migrate deploy` trong Job. golang-migrate có advisory lock nên chạy trùng cũng an toàn.
- **Drain khi tắt pod:** sau khi chuyển health sang `NOT_SERVING` cần chờ vài giây cho endpoint bị gỡ khỏi Service rồi mới `GracefulStop`. Image distroless không có `sleep`, nên dùng `lifecycle.preStop.sleep` native (K8s ≥ 1.30) hoặc thêm `SHUTDOWN_DRAIN_DELAY` trong app. `terminationGracePeriodSeconds` phải lớn hơn tổng drain + shutdown timeout.
- **Nest:** `app.enableShutdownHooks()`, endpoint health bằng `@nestjs/terminus` (HTTP cho gateway/payment, gRPC health cho catalog). Consumer kafkajs phải `disconnect()` khi tắt để rebalance nhanh.
- **Gateway sau ingress:** bật `trust proxy` để rate limit theo IP đọc đúng `X-Forwarded-For`, không bị gộp hết về IP của ingress controller.

### 4.3 Những điểm cần xử lý riêng cho K8s
- **Cân bằng tải gRPC:** gRPC giữ kết nối HTTP/2 lâu dài, nên ClusterIP Service chỉ cân bằng ở mức kết nối và mọi request dồn vào 1 pod. Cách xử lý: Service **headless** + client tự cân bằng (`dns:///inventory-headless:50051` với `round_robin` ở Go; `grpc.service_config` ở grpc-js), kèm `MaxConnectionAge` phía server để client resolve lại khi scale. Đo trước/sau để đưa vào README.
- **Probe:** dùng gRPC probe native (`grpc: {port: 50051}`) cho service Go, bỏ subcommand `healthcheck` dùng cho compose. Tách `readinessProbe` (phụ thuộc DB) và `livenessProbe` (chỉ kiểm tra process còn sống), tránh restart dây chuyền khi Postgres chậm. Thêm `startupProbe` cho Nest.
- **Nhiều replica có an toàn không:** reaper, outbox relay và timeout worker đều dùng `FOR UPDATE SKIP LOCKED` nên chạy song song trên nhiều pod không xử lý trùng. Consumer Redpanda dùng consumer group, số partition của topic phải ≥ số replica tối đa.
- **Config & Secret:** ConfigMap cho tham số (HOLD_TTL, REAPER_INTERVAL…), Secret cho DB password, JWT secret, HMAC webhook secret. Secret sinh bằng `secretGenerator` từ file `.env.k8s` đã gitignore, không commit lên repo.
- **Sẵn sàng cao:** `PodDisruptionBudget` (`minAvailable: 1`), `topologySpreadConstraints` để replica nằm trên các node khác nhau, `resources.requests/limits` cho mọi container.
- **Autoscaling:** HPA theo CPU cho gateway và inventory. Tuỳ chọn: KEDA scale payment/order theo consumer lag của Redpanda.
- **Mạng:** Ingress chỉ mở gateway (và `/mock-gateway`, `/payments/webhook` của payment). NetworkPolicy: inventory chỉ nhận từ gateway/catalog/order, DB chỉ nhận từ các service (kind ≥ 0.24 có hỗ trợ NetworkPolicy, nếu không thì cài Calico).

### 4.4 Makefile
`k8s-up` (tạo cluster kind + ingress + metrics-server), `k8s-images` (build + kind load), `k8s-infra` (Postgres/Redis/Redpanda), `k8s-deploy` (`kubectl apply -k overlays/<env>` rồi `kubectl wait` các Job migrate), `k8s-down`, `k8s-loadtest`.

### 4.5 Kiểm thử Phase 4
- Từ cluster trống, `make k8s-up k8s-images k8s-infra k8s-deploy` → mọi pod `Ready`, Job migrate `Complete`.
- Postman collection chạy qua ingress (`postman collection run` với environment K8s) → PASS.
- **k6 chạy trong cluster** (Job, hoặc k6-operator) để không bị nghẽn ở port-forward, sau đó chạy `loadtest/verify.mjs` của Phase 3 (17 bất biến; Phase 3 đã thay `verify.sql` bằng script này).
- **Rolling update giữa lúc tải:** `kubectl rollout restart deploy/inventory` khi `contention.js` đang chạy → bất biến vẫn PASS, tỉ lệ lỗi 5xx gần 0 (nhờ readiness + drain).
- **Chaos:** `kubectl delete pod` payment/order giữa Saga → pod mới lên và Saga tiếp tục. Kill pod Redis → hold vẫn đúng (chỉ chậm hơn vì đi thẳng Postgres).
- Scale inventory lên 3 replica → tải chia đều giữa các pod (kiểm tra qua log hoặc số request mỗi pod), chứng minh client-side load balancing hoạt động.

### 4.6 Chia bước thực hiện (B0–B8)
Nguyên tắc: mỗi bước chỉ thêm **một nhóm khái niệm K8s mới** và phải chạy được (có tiêu chí "xong khi") rồi mới sang bước sau, để khi lỗi thì biết lỗi nằm ở lớp nào. Không viết hết manifest rồi mới apply.

**M8: chạy được trên K8s**

| Bước | Làm gì | Học khái niệm | Xong khi |
|---|---|---|---|
| B0 | Cài `kind`, `helm`; `kind-config.yaml` (1 control-plane + 2 worker); deploy thử nginx bỏ đi | cluster, node, Pod, Deployment, `get/describe/logs/port-forward`, desired state | Xóa pod thì pod mới tự lên; nginx truy cập được qua port-forward |
| B1 | Postgres (StatefulSet + PVC + Secret, `init.sql` qua ConfigMap) và Redis | StatefulSet, PVC, Service, ConfigMap, Secret | Xóa pod Postgres, pod mới lên mà dữ liệu còn nguyên |
| B2 | Riêng inventory: nhúng migration (`embed` + `iofs`, subcommand `inventory migrate`), Job migrate, Deployment + Service, gRPC probe | Job, Deployment, probe, image tag + `kind load` | Job `Complete`; gọi được `HoldSeats` qua port-forward + `grpcurl` |
| B3 | Redpanda bằng Helm chart + Job tạo topic (số partition ≥ số replica tối đa) | Helm, values | `rpk topic list` trong cluster thấy đủ topic + `*.dlq` |
| B4 | catalog, order, payment, gateway (Job `prisma migrate deploy`), Ingress cho gateway + route payment; mang theo `keepAliveTimeout`/backlog của M7 | Ingress, kết nối giữa các service | Postman collection qua ingress PASS (1 replica/service) |
| B5 | 2–3 replica: Service headless + `round_robin`, `MaxConnectionAge`, drain (`preStop.sleep`/`SHUTDOWN_DRAIN_DELAY`), tách readiness/liveness/startup | rolling update, endpoint, gRPC LB | Scale inventory lên 3 → request chia đều; `rollout restart` dưới tải nhẹ không có lỗi |

**Trạng thái B0–B1 (đã xong):** B0: cluster kind `ticketing` (1 control-plane có nhãn `ingress-ready` + map cổng 80/443, 2 worker), `make k8s-up`/`k8s-down`. B1: `deploy/k8s/infra/` (namespace `ticketing`), `make k8s-infra` rồi `make k8s-psql`. Postgres là StatefulSet 1 replica + PVC 5Gi (local-path), Service headless `postgres-headless` cho StatefulSet và ClusterIP `postgres` cho client; `init.sql` dùng chung file với compose qua `configMapGenerator`, nên phải build bằng `kubectl kustomize --load-restrictor LoadRestrictionsNone` (Makefile lo việc này, `kubectl apply -k` trực tiếp sẽ lỗi); Secret `postgres-auth` sinh từ `postgres.env` (gitignore, chép từ `postgres.env.example`), tắt hậu tố hash để service khác tham chiếu theo tên. Chạy bằng uid 70 thay cho root, `/dev/shm` 256Mi, startup/readiness/liveness bằng `pg_isready` qua TCP, `preStop` dừng kiểu `fast` vì SIGTERM của K8s là smart shutdown (chờ pool tự ngắt mãi rồi bị SIGKILL). Đã kiểm chứng: xóa pod `postgres-0` → pod mới (uid khác) lên sau ~6s, dữ liệu còn, log ghi `database system was shut down` (tắt sạch, không crash recovery); pod khác gọi được `postgres:5432` và `redis:6379`. Khác plan: (1) Redis là Deployment `strategy: Recreate` thay cho StatefulSet: không có PVC thì StatefulSet không thêm gì, còn Recreate tránh lúc rolling update có 2 Redis cùng nhận request; tắt RDB/AOF; (2) secret là file `postgres.env` riêng của infra thay cho một file `.env.k8s` chung (secret của app thêm ở B4). Lưu ý: PV local-path gắn với một node, nên Postgres chỉ lên lại được trên đúng node đó (kill cả node ở M9 thì Postgres sẽ chờ node quay lại).

**Trạng thái B2 (đã xong):** inventory nhúng migration (`migrations/embed.go`, `//go:embed *.sql`) và có subcommand `inventory migrate` (`cmd/server/migrate.go`: golang-migrate source `iofs` + driver `pgx5`, đổi scheme `postgres://` → `pgx5://`, `ErrNoChange` không phải lỗi; dùng chung bảng `schema_migrations` với CLI migrate của compose nên hai cách chạy dùng lẫn được). Compose vẫn giữ job `migrate/migrate` mount thư mục như cũ. Manifest ở `deploy/k8s/base/inventory/`: Job `inventory-migrate` (cùng image, `restartPolicy: Never` để giữ pod lỗi xem log, nhãn `app: inventory-migrate` để Service không chọn nhầm pod Job), Deployment 1 replica với gRPC probe native (readiness + liveness), ClusterIP `inventory:50051`, ConfigMap `inventory-config` có hậu tố hash; `DATABASE_URL` ghép từ Secret `postgres-auth` bằng `$(POSTGRES_USER)`/`$(POSTGRES_PASSWORD)`; chạy uid 65532, `readOnlyRootFilesystem`, drop mọi capability. `make k8s-images` build + `kind load`, tag = git SHA (thêm `-dirty-<giờ>` nếu còn thay đổi chưa commit), ghi vào `deploy/k8s/.build/tag`; `make k8s-deploy` sinh `deploy/k8s/.build/kustomization.yaml` (gitignore, `resources: [../base]` + `images`), xóa Job migrate cũ (Job không sửa được), apply riêng Job (`-l app.kubernetes.io/component=migrate`) và chờ `Complete`, rồi mới apply phần còn lại: pod code mới chỉ lên khi schema đã mới. Đã kiểm chứng: Job `Complete` sau 3s, chạy `k8s-deploy` lần hai vẫn PASS (migrate `no change`, Deployment `unchanged`); port-forward + `grpcurl`: Health `SERVING`, `InitEventInventory` → `HoldSeats` user 1 thành công, user 2 cùng ghế → `unavailable`, `ListSeatAvailability` thấy ghế `HELD`. Khác plan: Job migrate nằm cùng thư mục với service (`base/inventory/`) thay cho `base/jobs/`, để mỗi service tự chứa đủ manifest.

**Trạng thái B3 (đã xong):** `make k8s-infra` cài thêm Redpanda bằng chart chính chủ `redpanda/redpanda` ghim `REDPANDA_CHART=26.3.2` (Redpanda v26.3.2; compose vẫn v24.2.7) với `deploy/k8s/infra/redpanda-values.yaml`: 1 broker, 1 core `overprovisioned` (không busy-poll trên CPU dùng chung), RAM 1,5Gi (`--memory=1228M`), PVC 5Gi, tắt TLS/SASL/external/Console/Schema Registry/HTTP Proxy/tuner privileged, `auto_create_topics_enabled: false`. Client trong cluster dùng `redpanda.ticketing.svc.cluster.local:9093` (cổng Kafka nội bộ của chart là **9093**, khác 9092 của compose; B4 phải cấu hình theo). Job `redpanda-topics` (`deploy/k8s/infra/redpanda-topics-job.yaml`, cùng image v26.3.2) tạo `payment.commands`, `payment.events`, `order.events` **6 partition** (compose 3) và hai topic `*.dlq` 1 partition, rồi kiểm tra lại số partition; Makefile xóa Job cũ trước khi apply. `make k8s-rpk args="..."` chạy rpk trong pod broker. Đã kiểm chứng: `rpk topic list` thấy đủ 5 topic, `cluster health` Healthy, chạy lại Job vẫn PASS (`TOPIC_ALREADY_EXISTS` được bỏ qua); produce một message, xóa pod `redpanda-0` → pod mới lên, topic và message còn nguyên. Khác plan: 6 partition thay cho 3 để order/payment scale tới 6 replica mà không phải thêm partition (thêm partition về sau đổi partition của key `order_id`, message cũ và mới của cùng một đơn nằm ở hai partition, mất thứ tự).

**Trạng thái B4 (đã xong):** đủ 5 service trên K8s, 1 replica mỗi service. Order nhúng migration + `order migrate` giống inventory. Service Nest migrate bằng image `ticketing/<svc>-migrate` (target `migrate` có sẵn của Dockerfile, chạy uid 1000), `make k8s-images` build 8 image cùng một tag rồi `kind load` một lần. Mỗi service một thư mục `deploy/k8s/base/<svc>/` (Job migrate + Deployment + Service + ConfigMap); secret của app (`gateway-secret`: `JWT_ACCESS_SECRET`, `ADMIN_EMAIL`/`ADMIN_PASSWORD`; `payment-secret`: `WEBHOOK_SECRET`) sinh từ `secret.env` gitignore, `make k8s-deploy` tạo file này một lần từ `secret.env.example`, thay `__RANDOM__` bằng `openssl rand -hex 32`. Probe: gRPC native cho catalog/order; gateway/payment readiness `httpGet /healthz` (có kiểm tra Postgres), liveness `tcpSocket` (Postgres sập không làm restart dây chuyền); Nest có startupProbe 60s. App Nest chạy uid 1000, `readOnlyRootFilesystem` + emptyDir `/tmp`. Gateway `TRUST_PROXY=1` (sau đúng một proxy). Ingress: **Traefik** (chart `TRAEFIK_CHART=43.2.0`, Traefik v3.8.1, cài trong `make k8s-up` vào namespace `traefik`, `deploy/k8s/infra/traefik-values.yaml`): pod đặt trên control-plane (nodeSelector `ingress-ready` + toleration), `hostPort: 80`, Service ClusterIP, `maxSurge: 0` (hostPort không cho 2 pod cùng node); `base/ingress.yaml`: `http://localhost/api/*` → gateway, `/pay/*` → payment, cắt prefix bằng Middleware `stripPrefix` (cùng quy ước `/api`, `/pay` với web demo). Mang theo bài học M7: Traefik giữ kết nối rảnh tới backend tối đa 30s (`idleConnTimeout`, mặc định 90s), ngắn hơn keep-alive 65s của gateway; payment trước đây để mặc định 5s của Node nên thêm `keepAliveTimeout` 65s như gateway (`services/payment/src/main.ts`). `make k8s-e2e` chạy Postman qua ingress (folder 0–7, folder 8–9 cần TTL ngắn). Đã kiểm chứng: 5 Job migrate `Complete`, mọi pod `Running` 0 restart, `make k8s-e2e` PASS (73 request, 144 assertion, 0 lỗi; Saga đi qua Redpanda ra đơn `confirmed` và `cancelled`). Khác plan: (1) Traefik thay ingress-nginx (ingress-nginx ngừng bảo trì từ 3/2026); rate limit ở ingress (B6) sẽ là Middleware `rateLimit` của Traefik thay cho `limit_req`; (2) chưa đưa web demo lên K8s; (3) với 1 replica, scheduler đặt mọi pod app lên cùng một worker, việc chia đều là của topology spread ở B6.

**Trạng thái B5 (đã xong, M8 hoàn thành):** mọi service 2 replica. Cân bằng tải gRPC phía client: inventory/order/catalog có thêm Service headless `<svc>-headless` (giữ ClusterIP cũ cho port-forward), mọi client gRPC trỏ vào đó (`INVENTORY_GRPC_URL=inventory-headless:50051`...) với service config `round_robin` (order: `dial` trong `cmd/server/main.go`; gateway: `src/common/grpc-client.ts`; catalog → inventory: `src/grpc.ts`); server đóng kết nối sau `GRPC_MAX_CONNECTION_AGE` (mặc định 30s, grace 10s; Go `keepalive.ServerParameters`, catalog `grpc.max_connection_age_ms`) để client resolve lại DNS và thấy pod mới. Hai chỗ phải thêm sau khi đo: (a) client resolve lại DNS tối thiểu mỗi **1s** thay cho 30s mặc định (`dns.SetMinResolutionInterval` ở Go, `grpc.dns_min_time_between_resolutions_ms` ở grpc-js): rolling restart inventory làm 3 pod cũ cùng tắt mà client vừa resolve xong thì phải chờ tới 30s mới thấy pod mới, đo được 503 trong ~1s; (b) `retryPolicy` cho `UNAVAILABLE` (3 lần, backoff 50–500ms) + `retryThrottling` (10 token, 0,1), chỉ cho service đọc/idempotent (`InventoryService`, `OrderService`, `CatalogService`; không có `CatalogAdminService`): RPC gửi lên kết nối đúng lúc server gửi GOAWAY bị từ chối (`REFUSED_STREAM`) dù chưa chạy, grpc-go tự gửi lại còn grpc-js thì không (đo được 2/19.983 request 503 khi chỉ có `MaxConnectionAge`). Retry cố ý ngắn: bản 5 lần/0,2–2s làm 2 e2e của gateway đổi 503 thành 504 khi upstream sập thật (chờ quá `GRPC_TIMEOUT`) và nhân tải lên service đang sự cố. Readiness tách khỏi liveness: inventory/order có `internal/grpcserver/readiness.go` ping Postgres mỗi 5s, đặt trạng thái health theo tên service (`ticketing.inventory.v1.InventoryService`...), readinessProbe hỏi tên đó, livenessProbe hỏi service `""` (Postgres sập: pod bị rút khỏi DNS, không bị restart); Nest giữ readiness `/healthz` + liveness TCP + startupProbe từ B4. Drain: `lifecycle.preStop.sleep` 5s (native, image distroless không có `sleep`) cho mọi Deployment, `terminationGracePeriodSeconds: 30`. Script đo: `make k8s-lbtest` (`deploy/k8s/test/lbtest.sh` + `lbprobe.js`: k6 trong cluster gọi `GET /events/:id/seats` thẳng vào Service gateway, `X-Forwarded-For` ngẫu nhiên để né rate limit 120/phút/IP; đếm log `ListSeatAvailability` mỗi pod inventory) và `make k8s-lbtest mode=roll deploys="..."`. Kết quả (3 pod inventory, 10 VU, đợi 40s sau khi scale): **trước** (ClusterIP, pick_first) 34.314 RPC vào **1 pod**, 2 pod còn lại 0; **sau** 100.597 request 100% thành công, chia **33.531 / 33.534 / 33.532** (lần đo ngay sau khi scale 3→2→3 liên tục lệch 11.027/7.106/7.016, đo lại 60s ra 26.516/26.515/26.511). Rolling restart dưới tải nhẹ (5 VU) sau khi sửa: inventory → catalog → gateway → inventory → order: **232.532 request, 0 lỗi**; inventory ×3 cách nhau 35s: **164.290 request, 0 lỗi**. `make k8s-e2e` PASS với 2 replica (74 request, 145 assertion). Test: Go short, gateway unit 39 + e2e 64, catalog unit 23 + e2e 16 đều PASS. Khác plan: (1) dùng `preStop.sleep` native, không thêm `SHUTDOWN_DRAIN_DELAY`; (2) Go không thêm startupProbe (khởi động < 1s; Postgres chưa sẵn sàng thì process thoát và được restart); (3) phép đo chạy trong cluster vào Service gateway, không qua Traefik (qua Traefik mọi request cùng một IP, đụng rate limit).

**M9: chịu được sự cố dưới tải**

| Bước | Làm gì | Xong khi |
|---|---|---|
| B6 | Kustomize overlays `dev`/`loadtest`, metrics-server + HPA, PDB, topology spread, NetworkPolicy; cân nhắc `limit_req` ở ingress (cắt tải rẻ hơn 429 của gateway, xem M7) | HPA scale khi tải; pod lạ không gọi được inventory/Postgres |
| B7 | k6 chạy trong cluster (Job), `verify.mjs` chạy trong cluster | 3 kịch bản của Phase 3 chạy được, verify 17/17 PASS |
| B8 | Rolling update + kill pod giữa lúc tải, ghi kết quả vào `deploy/k8s/README.md` | Các kịch bản 4.5 PASS, có số đo |

Tài nguyên: Docker Desktop (WSL2) đang có ~7,65 GB RAM / 12 vCPU trên máy 16 GB. Khi làm K8s phải tắt stack compose (`make down`) và các project khác để giải phóng RAM; trước B7/B8 cân nhắc nâng `memory` trong `%USERPROFILE%\.wslconfig`.

**Trạng thái B6 (đã xong):** metrics-server (chart 3.14.0, `--kubelet-insecure-tls` vì kubelet của kind dùng cert tự ký, `deploy/k8s/infra/metrics-server-values.yaml`) cài trong `make k8s-up`. `base/hpa.yaml`: HPA `autoscaling/v2` cho gateway và inventory theo CPU 70% của requests (100m), `scaleDown.stabilizationWindowSeconds: 120`; hai Deployment này bỏ field `replicas` để HPA là nơi duy nhất quyết định (để lại thì mỗi lần `apply` sẽ đặt lại số bản). `base/pdb.yaml`: PDB `maxUnavailable: 1` cho cả 5 service. Mọi Deployment có `topologySpreadConstraints` (theo `kubernetes.io/hostname`, maxSkew 1, `DoNotSchedule`, `nodeTaintsPolicy: Honor` để không tính control-plane bị taint, `matchLabelKeys: [pod-template-hash]` để rolling update không bị kẹt bởi pod cũ). NetworkPolicy chỉ chặn chiều vào: `infra/networkpolicy.yaml` (default deny cả namespace; Postgres ← 5 service + Job migrate; Redis ← inventory, gateway; Redpanda ← order, payment, Job topic, pod của chính chart) và `base/networkpolicy.yaml` (inventory ← gateway, catalog, order; catalog ← gateway, order; order ← gateway; gateway/payment ← namespace `traefik` + pod label `app.kubernetes.io/component=loadtest`, `lbtest.sh` gắn label này). Overlays: `overlays/dev` (mặc định của `make k8s-deploy`: catalog/order/payment 1 bản, HPA 1–3) và `overlays/loadtest` (HPA gateway 3–6, inventory 2–4; nới `RATE_LIMIT_*`, `LOG_LEVEL=warn`, `PAYMENT_TIMEOUT=30s` như `docker-compose.loadtest.yml`), chọn bằng `K8S_ENV=dev|loadtest|base`. Đã kiểm chứng: pod busybox không label bị chặn ở cả 8 cổng (inventory, catalog, order, Postgres, Redis, Redpanda, gateway, payment); pod mang label `app=gateway`/`app=order` chỉ mở đúng các cổng theo đồ thị gọi; pod label loadtest chỉ vào được gateway/payment; `make k8s-e2e` PASS (74 request, 145 assertion, cả Saga qua Redpanda). HPA (overlay dev, `VUS=40 DUR=180s make k8s-lbtest`): CPU gateway lên 948%, gateway 1→2→3 và inventory 1→3 trong ~60s, **246.048 request, 0 lỗi** trong lúc giãn, RPC chia 24.758/27.769/27.596 cho 3 pod inventory mới, pod chia 2/1 trên 2 worker; hết tải 119s thì cả hai co về 1. Overlay base: 5 service × 2 pod chia 1/1 trên 2 worker. Khác plan: (1) **đổi CNI từ kindnet sang Calico** (`v3.33.1`, `deploy/k8s/kind-config.yaml` tắt CNI mặc định, pod CIDR 192.168.0.0/16): kindnet có engine NetworkPolicy nhưng kernel WSL2 của Docker Desktop (5.15-microsoft) thiếu tính năng nftables nó cần (log `netlink receive: operation not supported`), nên mọi policy bị bỏ qua mà không báo lỗi, đo được pod lạ vẫn gọi được Postgres; phải tạo lại cluster (`make k8s-down && make k8s-up`); (2) PDB dùng `maxUnavailable: 1` thay cho `minAvailable: 1`: với service 1 bản (overlay dev), `minAvailable: 1` chặn drain node vĩnh viễn; (3) **không thêm rate limit ở Traefik**: trong kind mọi request từ máy host qua NAT của Docker đều mang cùng một IP nguồn nên limit theo IP ở Traefik thành limit toàn cục, còn bộ đếm của Traefik nằm trong RAM từng pod; gateway đã rate limit theo IP/user bằng Redis dùng chung giữa các replica; (4) overlay dev không đổi `LOG_LEVEL` (base đã là `info`).

**Trạng thái B7 (đã xong):** image `ticketing/loadtest:local` (`loadtest/Dockerfile`: node 24 + `pg` + binary k6 0.54.0 chép từ image grafana/k6, kèm `seed.mjs`, `verify.mjs`, `k6/`) và `deploy/k8s/loadtest/run.sh`: mỗi bước một Job, dùng chung PVC `loadtest-data` (`seed.json` ~1,6 MB vượt giới hạn 1 MiB của ConfigMap). `make k8s-seed` → `make k8s-loadtest script=...` (summary k6 in ra log giữa hai dấu mốc rồi chép về `loadtest/results/<script>.json`) → `make k8s-verify`; biến tham số (`VUS`, `RATE`, `MIX`, `PEAK`, `USERS`...) đặt ở host được chuyển vào pod. Seed/verify đọc mật khẩu Postgres từ `postgres-auth`, JWT secret/admin từ Secret của gateway (tên có hash, lấy từ Deployment). NetworkPolicy: pod seed/verify mang `app=loadtest` (policy postgres cho vào DB), pod k6 mang `app=k6` (không vào được DB); cả hai có `component=loadtest`. Chạy trên overlay `loadtest` (`K8S_ENV=loadtest make k8s-deploy`); spike cần `kubectl set env deploy/gateway RATE_LIMIT_HOLD=10` (xong thì `RATE_LIMIT_HOLD-`). Kết quả (5.000 user, event 100 ghế, verify **17/17 PASS cả ba lần**):

**Trạng thái B8 (đã xong, M9 và Phase 4 hoàn thành):** `deploy/k8s/test/chaos.sh` + `make k8s-chaos scenario=roll|saga|redis`: tự seed, chạy k6 trong cluster, gây sự cố sau `AT` giây (mặc định 15) rồi chạy verify; roll/redis dùng contention open model 500 req/s trong 90s (tải bền vững, để lỗi đếm được là do sự cố chứ không do quá tải), `SCRIPT=full_flow` để restart giữa Saga. Kết quả cuối (overlay `loadtest`, verify **17/17 PASS mọi lần**): rolling restart inventory → gateway dưới contention **45.001 request, 0 lỗi**, p99 101ms; rolling restart order → payment → catalog giữa full_flow **0 lỗi**, `saga_stuck` 0; kill cứng (`--grace-period=0 --force`) pod order rồi pod payment giữa full_flow: Saga chạy tiếp (100 confirmed / 46 cancelled / 8 refunded), **22 lỗi 504 (0,1%)**, `saga_stuck` 0; kill cứng Redis giữa contention **45.001 request, 0 lỗi**, p99 1,02s. Kết quả và bảng tổng hợp mục 4.5 ở `deploy/k8s/README.md`.

Lỗi tìm ra khi kill cứng pod (pod chết không đóng TCP, kết nối tới nó thành "lỗ đen"), đều đã sửa và đo lại: (1) kill pod order → **94 lỗi 504**: gateway gửi RPC vào kết nối gRPC tới pod đã chết, treo tới hết deadline 3s → keepalive phía client (`grpc.keepalive_time_ms` 10s / timeout 3s ở gateway và catalog; `keepalive.ClientParameters{Time: 10s, Timeout: 3s}` ở `dial` của order), server Go thêm `KeepaliveEnforcementPolicy{MinTime: 5s}` (mặc định 5 phút, ping dày hơn bị đóng kết nối `too_many_pings`) → còn 22 lỗi, tức khoảng mù ~13s (10s là mức thấp nhất grpc-go cho phép); (2) kill pod payment → **44 lỗi 500 "too many clients already"**: pod chết để lại 10–12 kết nối "ma" trên Postgres (TCP keepalive mặc định 2 giờ), cộng pool mỗi pod (pgx 12, pg 10) × số pod khi HPA giãn vượt `max_connections` 100 → Postgres `-c tcp_keepalives_idle=30 -c tcp_keepalives_interval=10 -c tcp_keepalives_count=3 -c max_connections=200` (`infra/postgres/statefulset.yaml`) → 0; (3) kill Redis → **3.118 request treo 60s + 1.065 lỗi 504** dù dữ liệu vẫn đúng: gateway (ioredis không `commandTimeout`, `enableOfflineQueue: false` không giúp vì ioredis vẫn tưởng đang kết nối) và inventory (go-redis mặc định đọc 3s × 3 lần, quá deadline của gateway trước khi kịp xuống Postgres) → gateway `commandTimeout: 1000` + `RedisThrottlerStorage` tự `disconnect(true)` khi lệnh timeout (tối đa 5s một lần, có unit test `redis-throttler.storage.spec.ts`), inventory `DialTimeout` 500ms, `Read/WriteTimeout` 300ms, `MaxRetries: -1` → 0 lỗi.

Khác plan / ghi nhận: (1) **thử nới `retryThrottling` 10 → 100 token để xóa 503 `REFUSED_STREAM` còn lại từ B7: hết lỗi nhưng contention 5.000 VU tụt còn 317–354 RPS so với 1.039–1.329 RPS** (A/B cùng cluster, 2 lần mỗi bên): lúc quá tải số stream bị từ chối lớn hơn nhiều so với số lỗi nhìn thấy, retry nhiều hơn chỉ nhân tải → hoàn nguyên về 10, chấp nhận ~0,3% lỗi lúc quá tải gấp đôi (0 lỗi ở 500 req/s); (2) chưa sửa: pod mới do HPA tạo chết một lần lúc khởi động (`postgres ping: context deadline exceeded`) vì Calico chưa kịp thêm IP pod vào luật NetworkPolicy của Postgres, lần restart sau chạy bình thường; (3) "dựng từ cluster trống" lấy từ B6 (tạo lại cluster khi đổi sang Calico), "scale 3 replica chia đều" lấy số của B5 và lần HPA giãn ở B6 (24.758 / 27.769 / 27.596); (4) chỉ kill pod app và Redis; Postgres/Redpanda chỉ một bản, kill chúng nằm ngoài phạm vi. Test: Go short inventory/order, gateway unit 42 + e2e 64, catalog unit 23 + e2e 16 PASS; `make k8s-e2e` PASS (145 assertion) trên overlay dev.
- `contention` 5.000 VU/30s: **100/100 ghế**, 26.759–39.989 request (672–1.044 RPS), 101–155 lỗi 503 (0,4%, dưới ngưỡng 1%); open model `RATE=1000`: 990 RPS, trung vị 89ms, p95 1,35s, p99 6,75s, 34 lỗi 503.
- `full_flow` 500 VU: 100% check, **0 lỗi**, 151 đơn → 100 `confirmed` / 40 `cancelled` / 11 `refunded`, `saga_stuck` 0; saga success trung vị 2,4s.
- `spike` 0→4.000 VU, `RATE_LIMIT_HOLD=10`: `rate_limit_violations` 0, 60% request nhận 429, recovery 401 request 0 lỗi (p99 12,9ms), 84 lỗi 503 (0,12%).

Ba lỗi hạ tầng tìm ra khi đưa tải vào cluster, theo thứ tự: (1) **Traefik bị OOMKilled** ở limit 256Mi với ~6.300 kết nối (k6 ↔ Traefik ↔ gateway): trước khi chết Traefik GC liên tục, request treo, chỉ được 13–20 RPS → limit 1Gi (`deploy/k8s/infra/traefik-values.yaml`); (2) **readiness của gateway** hỏi `/healthz`, chạy chung event loop với request thật: lúc quá tải nó trễ quá cả 3s, mọi replica cùng bị rút khỏi Service và Traefik trả 503 cho 55% request → readiness chuyển sang `tcpSocket` (startupProbe vẫn hỏi `/healthz`; giữ ghế/đặt đơn không cần Postgres nên Postgres sập cũng không nên rút gateway); payment giữ `/healthz` nhưng nâng `timeoutSeconds` lên 3; (3) **Traefik mở/đóng kết nối tới gateway liên tục**: mặc định chỉ giữ 200 kết nối rảnh mỗi backend, Traefik ăn 5,2 core → `--serversTransport.maxIdleConnsPerHost=2000` (745 → 1.044 RPS). Thêm: k6 gọi Traefik bằng FQDN có dấu chấm cuối (`traefik.traefik.svc.cluster.local.`), tránh ndots:5 nhân số truy vấn DNS lúc 5.000 VU khởi động; overlay `loadtest` đặt CPU giống compose (gateway 1,5, order 1), k6 giới hạn 2 CPU.

Khác plan / chưa đạt: (1) thông lượng `contention` closed model thấp hơn compose (~1.000 so với 2.614 RPS; p95 ở 1.000 req/s là 1,35s so với 305ms): Traefik vẫn ăn 3–5 core khi giữ 5.000 kết nối, đặt trên node control-plane chung với API server/etcd, cộng thêm encapsulation của Calico, trên cùng 12 vCPU của Docker Desktop; HPA có scale gateway 3→6 và inventory 2→4 nhưng chậm hơn một đợt 30s (metrics 15s + khởi động pod), đúng bài học flash sale: phải scale trước (min replicas) chứ không trông vào HPA; (2) **lỗi 503 còn lại (0,1–0,4%) đều là `REFUSED_STREAM`** của grpc-js: server Go gửi GOAWAY khi hết `MaxConnectionAge` 30s, gateway quá tải xử lý GOAWAY trễ nên tiếp tục gửi stream lên kết nối đang đóng, và `retryThrottling` (10 token) hết token sau vài lần retry trong một đợt; để lại cho B8 (rolling update/kill pod dưới tải đo đúng loại lỗi này); (3) `make k8s-e2e` vẫn PASS (74 request, 145 assertion) sau các thay đổi probe/Traefik.


**Hoàn thành Phase 4 khi:** chạy được các kịch bản trên và `deploy/k8s/README.md` (không dùng `docs/` vì bị gitignore) ghi lại kiến trúc triển khai, lệnh dựng cluster và kết quả kiểu: *"Rolling update inventory dưới tải 5.000 VU: 0 vé bán vượt, lỗi < X%"*.

---

## Verification tổng
- `make up && make migrate && make seed` → toàn bộ stack healthy.
- `make test`: unit + integration bằng testcontainers cho Go, jest e2e cho Nest.
- Bộ Postman collection (có Postman CLI) chạy luồng end-to-end: `postman collection run`.
- `make loadtest && make verify` → mọi bất biến trong 3.3 đều PASS.
- Trên K8s: `make k8s-up k8s-images k8s-infra k8s-deploy && make k8s-loadtest` → bất biến 3.3 vẫn PASS, kể cả khi rolling update và kill pod (mục 4.5).

## Thứ tự thực hiện (milestone)
1. M0: repo, compose, proto/buf.
2. M1: Gateway auth.
3. M2: Catalog.
4. M3: Inventory + test tranh chấp.
5. M4: Order + outbox relay.
6. M5: Payment + webhook.
7. M6: Saga nhánh lỗi, DLQ, chaos.
8. M7: k6 + verify + docs.
9. M8: K8s: cluster kind + hạ tầng + manifest, migration Job, probe/drain, gRPC load balancing.
10. M9: K8s: HPA/PDB/NetworkPolicy, k6 trong cluster, rolling update và chaos dưới tải, `deploy/k8s/README.md`. Chi tiết từng bước: mục 4.6 (M8 = B0–B5, M9 = B6–B8).
