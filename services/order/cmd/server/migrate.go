package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/pgx/v5" // đăng ký driver "pgx5"
	"github.com/golang-migrate/migrate/v4/source/iofs"

	"github.com/tmtuan04/ticketing/order/internal/config"
	"github.com/tmtuan04/ticketing/order/migrations"
)

// migrateUp chạy mọi migration còn thiếu (lệnh `order migrate`, dùng cho Job migrate trên K8s).
// Giống inventory/cmd/server/migrate.go: advisory lock của golang-migrate cho phép chạy trùng,
// ErrNoChange không phải lỗi. Trả về exit code 0 = thành công, 1 = lỗi.
func migrateUp() int {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := runMigrations(); err != nil {
		log.Error("migrate failed", "err", err)
		return 1
	}
	log.Info("migrate done")
	return 0
}

func runMigrations() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	src, err := iofs.New(migrations.FS, ".")
	if err != nil {
		return fmt.Errorf("migration source: %w", err)
	}
	m, err := migrate.NewWithSourceInstance("iofs", src, pgx5URL(cfg.DatabaseURL))
	if err != nil {
		return fmt.Errorf("migrate init: %w", err)
	}
	defer m.Close()
	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return err
	}
	return nil
}

// pgx5URL đổi scheme postgres:// thành pgx5:// (tên driver pgx/v5 của golang-migrate).
func pgx5URL(dsn string) string {
	for _, scheme := range []string{"postgres://", "postgresql://"} {
		if rest, ok := strings.CutPrefix(dsn, scheme); ok {
			return "pgx5://" + rest
		}
	}
	return dsn
}
