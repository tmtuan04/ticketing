// Package migrations nhúng các file migration SQL vào binary để `order migrate` chạy được trong
// image distroless. Cùng cách làm với inventory/migrations/embed.go (xem chú thích bên đó).
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
