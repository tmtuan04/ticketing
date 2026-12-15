// Điểm khởi động của order service: đọc config, mở Postgres, kết nối gRPC tới inventory và
// catalog, dựng gRPC server, chạy nền outbox relay + consumer payment.events + timeout worker rồi
// chờ tín hiệu tắt. Cấu trúc giống hệt inventory/cmd/server
// (xem các ghi chú [Go] bên đó); ở đây chỉ chú thích phần khác.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/resolver/dns"

	catalogv1 "github.com/tmtuan04/ticketing/gen/go/ticketing/catalog/v1"
	inventoryv1 "github.com/tmtuan04/ticketing/gen/go/ticketing/inventory/v1"
	orderv1 "github.com/tmtuan04/ticketing/gen/go/ticketing/order/v1"
	"github.com/tmtuan04/ticketing/order/internal/config"
	"github.com/tmtuan04/ticketing/order/internal/consumer"
	"github.com/tmtuan04/ticketing/order/internal/expiry"
	"github.com/tmtuan04/ticketing/order/internal/grpcserver"
	"github.com/tmtuan04/ticketing/order/internal/outbox"
	"github.com/tmtuan04/ticketing/order/internal/service"
)

const shutdownTimeout = 10 * time.Second

func main() {
	// Image distroless không có curl: docker healthcheck gọi "/order healthcheck".
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(healthcheck())
	}
	// Job migrate trên K8s chạy cùng image: /order migrate (xem migrate.go).
	if len(os.Args) > 1 && os.Args[1] == "migrate" {
		os.Exit(migrateUp())
	}
	if err := run(); err != nil {
		slog.Error("order stopped", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("postgres: %w", err)
	}
	defer pool.Close()
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		return fmt.Errorf("postgres ping: %w", err)
	}

	// Kết nối gRPC tới service khác. grpc.NewClient không kết nối ngay (lazy): lần gọi đầu mới
	// dial, và tự kết nối lại khi mất. Vì vậy order vẫn khởi động được khi inventory chưa lên.
	//
	// Resolve lại DNS tối thiểu mỗi 1s (mặc định 30s): khi mọi pod inventory cũ cùng tắt lúc rolling
	// update, client cần hỏi lại DNS ngay để thấy pod mới thay vì chờ tới 30s. Phải gọi trước mọi
	// gRPC client (không an toàn khi đổi lúc đang chạy).
	dns.SetMinResolutionInterval(time.Second)
	inventoryConn, err := dial(cfg.InventoryGRPCURL)
	if err != nil {
		return fmt.Errorf("inventory client: %w", err)
	}
	defer inventoryConn.Close()
	catalogConn, err := dial(cfg.CatalogGRPCURL)
	if err != nil {
		return fmt.Errorf("catalog client: %w", err)
	}
	defer catalogConn.Close()

	svc := service.New(pool,
		inventoryv1.NewInventoryServiceClient(inventoryConn),
		catalogv1.NewCatalogServiceClient(catalogConn),
		service.Config{PaymentTimeout: cfg.PaymentTimeout, HoldBuffer: cfg.HoldBuffer, CallTimeout: cfg.CallTimeout},
		log)

	lis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	srv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(grpcserver.UnaryInterceptor(log)),
		// Đóng kết nối định kỳ để client (gateway) resolve lại DNS và thấy pod mới khi scale,
		// giống inventory/cmd/server/main.go.
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionAge:      cfg.MaxConnectionAge,
			MaxConnectionAgeGrace: 10 * time.Second,
		}),
		// Cho phép client ping keepalive mỗi >= 5s (mặc định server chỉ chấp nhận 5 phút, ping dày hơn
		// bị đóng kết nối "too_many_pings"). Client ping để phát hiện pod chết cứng (B8).
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second}),
	)
	orderv1.RegisterOrderServiceServer(srv, grpcserver.New(svc, log))
	hs := health.NewServer()
	healthpb.RegisterHealthServer(srv, hs)
	reflection.Register(srv)

	// Kafka client cho relay. Giống grpc.NewClient: không kết nối ngay, Redpanda chưa lên thì relay
	// chỉ backoff rồi thử lại, order vẫn nhận CreateOrder (message nằm chờ trong outbox).
	producer, err := outbox.NewProducer(cfg.KafkaBrokers, cfg.DeliveryTimeout)
	if err != nil {
		return fmt.Errorf("kafka: %w", err)
	}
	defer producer.Close()

	// Consumer payment.events: nửa sau của Saga. Record lỗi được đẩy sang DLQ bằng chính producer của relay.
	cons, err := consumer.New(consumer.Config{
		Brokers:     cfg.KafkaBrokers,
		Group:       cfg.KafkaGroupID,
		Topic:       service.TopicPaymentEvents,
		MaxAttempts: cfg.ConsumerAttempts,
		MinBackoff:  cfg.ConsumerBackoff,
		MaxBackoff:  30 * time.Second,
	}, producer, svc.HandlePaymentEvent, log)
	if err != nil {
		return fmt.Errorf("kafka consumer: %w", err)
	}

	var wg sync.WaitGroup
	wg.Go(func() { outbox.New(pool, producer, cfg.OutboxInterval, cfg.OutboxBatchSize, log).Run(ctx) })
	wg.Go(func() {
		cons.Run(ctx)
		cons.Close()
	})
	wg.Go(func() { expiry.New(svc, cfg.ExpiryInterval, cfg.ExpiryBatchSize, log).Run(ctx) })
	// Readiness theo Postgres (K8s readinessProbe hỏi theo tên service), liveness là service "".
	wg.Go(func() {
		grpcserver.WatchReadiness(ctx, hs, orderv1.OrderService_ServiceDesc.ServiceName, pool, 5*time.Second, log)
	})

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(lis) }()
	log.Info("order listening", "addr", lis.Addr().String(),
		"payment_timeout", cfg.PaymentTimeout.String(), "hold_buffer", cfg.HoldBuffer.String())

	select {
	case <-ctx.Done():
	case err := <-serveErr:
		stop()
		wg.Wait()
		return fmt.Errorf("grpc serve: %w", err)
	}

	log.Info("shutting down")
	hs.Shutdown()
	stopped := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(shutdownTimeout):
		log.Warn("graceful stop timed out, forcing")
		srv.Stop()
	}
	// Chờ relay, consumer và timeout worker dừng (việc đang dở bị ROLLBACK, record chưa mark được giao
	// lại) trước khi các defer đóng producer và pool.
	wg.Wait()
	return nil
}

// dial tạo client connection nội bộ (không TLS) có interceptor chép x-request-id.
//
// round_robin: grpc.NewClient mặc định resolve addr bằng DNS. Trỏ addr vào Service headless của K8s
// (vd inventory-headless:50051) thì DNS trả IP của từng pod, client mở một kết nối tới mỗi pod và
// chia RPC lần lượt. Mặc định (pick_first) chỉ dùng một kết nối, nên mọi RPC dồn vào một pod.
// Với compose (DNS chỉ có 1 IP) thì round_robin và pick_first như nhau.
//
// retryPolicy: RPC gặp UNAVAILABLE (mọi pod cũ vừa tắt, client chưa resolve lại thấy pod mới) được
// gửi lại tối đa 3 lần, backoff ngẫu nhiên 50–500ms; retryThrottling tắt retry khi tỉ lệ lỗi cao
// (upstream sập thật). Chỉ cho InventoryService và CatalogService (đọc hoặc idempotent: HoldSeats
// có idempotency key, Confirm/Release/Extend gọi lại an toàn).
// RPC bị từ chối vì GOAWAY (REFUSED_STREAM) thì grpc-go đã tự gửi lại, không tính vào đây.
// Xem thêm gateway/src/common/grpc-client.ts (cùng cấu hình phía Nest).
const clientServiceConfig = `{
  "loadBalancingConfig": [{"round_robin": {}}],
  "retryThrottling": {"maxTokens": 10, "tokenRatio": 0.1},
  "methodConfig": [{
    "name": [{"service": "ticketing.inventory.v1.InventoryService"}, {"service": "ticketing.catalog.v1.CatalogService"}],
    "retryPolicy": {
      "maxAttempts": 3,
      "initialBackoff": "0.05s",
      "maxBackoff": "0.5s",
      "backoffMultiplier": 2,
      "retryableStatusCodes": ["UNAVAILABLE"]
    }
  }]
}`

func dial(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(clientServiceConfig),
		// Ping khi có RPC đang chạy (10s là mức tối thiểu grpc-go cho phép), không có trả lời sau 3s
		// thì coi kết nối chết: pod bị kill cứng không kịp đóng TCP, thiếu ping thì RPC gửi vào kết
		// nối đó treo tới hết deadline (đo ở B8: 91 lỗi 504 khi kill pod order giữa full_flow).
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 10 * time.Second, Timeout: 3 * time.Second}),
		grpc.WithChainUnaryInterceptor(grpcserver.PropagateRequestID()),
	)
}

// healthcheck gọi gRPC Health.Check tới chính server trong container (exit 0 = khỏe).
func healthcheck() int {
	addr := os.Getenv("GRPC_ADDR")
	if addr == "" {
		addr = ":50053"
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return 1
	}
	conn, err := grpc.NewClient("localhost:"+port, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return 1
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		return 1
	}
	return 0
}
