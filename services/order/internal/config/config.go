// Package config đọc cấu hình order từ biến môi trường; mặc định dùng cho chạy local với
// stack docker compose. Cùng cách làm như inventory/internal/config.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	GRPCAddr         string        // địa chỉ lắng nghe gRPC, vd ":50053"
	DatabaseURL      string        // connection string Postgres (order_db)
	InventoryGRPCURL string        // "host:port" của inventory
	CatalogGRPCURL   string        // "host:port" của catalog
	PaymentTimeout   time.Duration // thời gian user có để trả tiền
	HoldBuffer       time.Duration // hold sống thêm bấy nhiêu sau payment deadline
	CallTimeout      time.Duration // deadline mỗi lời gọi gRPC xuống inventory/catalog
	KafkaBrokers     []string      // địa chỉ Redpanda, vd ["redpanda:9092"]
	DeliveryTimeout  time.Duration // quá thời gian này chưa publish được thì relay ROLLBACK và thử lại
	OutboxInterval   time.Duration // chu kỳ relay quét outbox
	OutboxBatchSize  int32         // số message tối đa mỗi transaction của relay
	KafkaGroupID     string        // consumer group đọc payment.events; các replica cùng group chia partition
	ConsumerAttempts int           // lỗi không rõ loại: thử bấy nhiêu lần rồi đẩy DLQ
	ConsumerBackoff  time.Duration // chờ giữa hai lần thử đầu, nhân đôi dần tới 30s
	ExpiryInterval   time.Duration // chu kỳ timeout worker quét đơn quá hạn
	ExpiryBatchSize  int32         // số đơn tối đa mỗi transaction của timeout worker
	LogLevel         slog.Level
	MaxConnectionAge time.Duration // đóng kết nối gRPC phía server sau khoảng này để client resolve lại DNS
}

func Load() (Config, error) {
	c := Config{
		GRPCAddr:         env("GRPC_ADDR", ":50053"),
		DatabaseURL:      env("DATABASE_URL", "postgres://app:app@localhost:5440/order_db?sslmode=disable"),
		InventoryGRPCURL: env("INVENTORY_GRPC_URL", "localhost:50051"),
		CatalogGRPCURL:   env("CATALOG_GRPC_URL", "localhost:50052"),
	}
	var errs []error
	c.PaymentTimeout = duration("PAYMENT_TIMEOUT", 10*time.Minute, &errs)
	c.HoldBuffer = duration("HOLD_BUFFER", 2*time.Minute, &errs)
	c.CallTimeout = duration("GRPC_CALL_TIMEOUT", 3*time.Second, &errs)
	c.KafkaBrokers = strings.Split(env("KAFKA_BROKERS", "localhost:19092"), ",")
	c.DeliveryTimeout = duration("KAFKA_DELIVERY_TIMEOUT", 5*time.Second, &errs)
	c.OutboxInterval = duration("OUTBOX_POLL_INTERVAL", 500*time.Millisecond, &errs)
	c.OutboxBatchSize = int32(integer("OUTBOX_BATCH_SIZE", 100, &errs))
	c.KafkaGroupID = env("KAFKA_GROUP_ID", "order")
	c.ConsumerAttempts = integer("CONSUMER_MAX_ATTEMPTS", 5, &errs)
	c.ConsumerBackoff = duration("CONSUMER_RETRY_BACKOFF", 200*time.Millisecond, &errs)
	c.ExpiryInterval = duration("EXPIRY_INTERVAL", 2*time.Second, &errs)
	c.ExpiryBatchSize = int32(integer("EXPIRY_BATCH_SIZE", 50, &errs))
	c.MaxConnectionAge = duration("GRPC_MAX_CONNECTION_AGE", 30*time.Second, &errs)
	if err := c.LogLevel.UnmarshalText([]byte(env("LOG_LEVEL", "info"))); err != nil {
		errs = append(errs, fmt.Errorf("LOG_LEVEL: %w", err))
	}
	// PaymentTimeout + HoldBuffer là ttl gửi cho inventory.ExtendHold, phải không vượt
	// MAX_HOLD_EXTENSION của inventory (mặc định 15m). Order không đọc được config của inventory,
	// nên nếu đổi một bên thì đổi cả bên kia; sai thì CreateOrder trả INVALID_ARGUMENT từ inventory.
	return c, errors.Join(errs...)
}

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func duration(key string, def time.Duration, errs *[]error) time.Duration {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		*errs = append(*errs, fmt.Errorf("%s: must be a positive duration, got %q", key, v))
		return def
	}
	return d
}

func integer(key string, def int, errs *[]error) int {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		*errs = append(*errs, fmt.Errorf("%s: must be a positive integer, got %q", key, v))
		return def
	}
	return n
}
