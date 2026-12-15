package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/golang-migrate/migrate/v4"
	// [Go] Import chỉ để chạy hàm init() của package (đăng ký driver "pgx5" với golang-migrate),
	// không dùng tên nào trong đó nên đặt alias `_`.
	_ "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	"github.com/golang-migrate/migrate/v4/source/iofs"

	"github.com/tmtuan04/ticketing/inventory/internal/config"
	"github.com/tmtuan04/ticketing/inventory/migrations"
)

// migrateUp chạy mọi migration còn thiếu (lệnh `inventory migrate`, dùng cho Job migrate trên K8s).
// Trả về exit code: 0 = thành công (kể cả khi không có gì để chạy), 1 = lỗi.
//
// Chạy song song nhiều bản vẫn an toàn: golang-migrate giữ advisory lock của Postgres trong lúc
// chạy, bản đến sau chờ rồi thấy đã ở phiên bản mới nhất.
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

	// ErrNoChange nghĩa là DB đã ở phiên bản mới nhất: không phải lỗi.
	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return err
	}
	return nil
}

// pgx5URL đổi scheme postgres:// (dùng chung với pgxpool) thành pgx5://, là tên driver pgx/v5
// đăng ký với golang-migrate. Bảng phiên bản vẫn là schema_migrations như CLI migrate dùng ở
// compose, nên hai cách chạy migration dùng lẫn cho nhau được.
func pgx5URL(dsn string) string {
	for _, scheme := range []string{"postgres://", "postgresql://"} {
		if rest, ok := strings.CutPrefix(dsn, scheme); ok {
			return "pgx5://" + rest
		}
	}
	return dsn
}
