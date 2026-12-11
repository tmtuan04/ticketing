// Package migrations nhúng các file migration SQL vào binary, để `inventory migrate` chạy được
// ngay trong image distroless (không cần mount thư mục migrations/ như compose làm với image
// migrate/migrate). Migration đi cùng image với code nên schema luôn khớp đúng phiên bản code.
//
// [Go] Chỉ thị //go:embed (Go 1.16+) chép file vào binary lúc biên dịch. Mẫu *.sql chỉ lấy
// file SQL; sqlc và CLI migrate vẫn đọc thư mục này như cũ (cả hai bỏ qua file .go).
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
