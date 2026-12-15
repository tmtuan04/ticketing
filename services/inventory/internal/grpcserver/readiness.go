package grpcserver

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// WatchReadiness ping Postgres mỗi `interval` và ghi kết quả vào trạng thái health của `service`
// (SERVING khi ping được, NOT_SERVING khi không), chạy tới khi ctx bị hủy.
//
// Hai câu hỏi health tách riêng cho K8s:
//   - service "" (mặc định luôn SERVING khi process sống) → livenessProbe: chỉ restart khi process treo.
//   - service = tên gRPC service (vd ticketing.inventory.v1.InventoryService) → readinessProbe:
//     Postgres không với tới thì pod bị rút khỏi Service/DNS nhưng KHÔNG bị restart, vì restart
//     không sửa được Postgres mà còn làm mọi pod restart dây chuyền.
//
// Sau hs.Shutdown() (lúc tắt) health server bỏ qua mọi SetServingStatus, nên vòng này dừng muộn
// vài ms cũng không bật lại SERVING.
func WatchReadiness(ctx context.Context, hs *health.Server, service string, pool *pgxpool.Pool, interval time.Duration, log *slog.Logger) {
	// Chưa ping lần nào thì chưa sẵn sàng.
	hs.SetServingStatus(service, healthpb.HealthCheckResponse_NOT_SERVING)
	last := healthpb.HealthCheckResponse_NOT_SERVING
	first := true

	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := pool.Ping(pingCtx)
		cancel()
		if ctx.Err() != nil {
			return
		}

		st := healthpb.HealthCheckResponse_SERVING
		if err != nil {
			st = healthpb.HealthCheckResponse_NOT_SERVING
		}
		if st != last || first {
			hs.SetServingStatus(service, st)
			if err != nil {
				log.Warn("readiness: postgres unreachable", "err", err)
			} else if !first {
				log.Info("readiness: postgres reachable again")
			}
			last, first = st, false
		}

		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
