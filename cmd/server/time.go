package main

import (
	"context"
	"time"

	"github.com/coder/websocket"
)

func (s *server) sendTime(ctx context.Context, conn *websocket.Conn) error {
	// 切断されると ctx がキャンセルされ、データを受信すると接続が閉じる。
	ctx = conn.CloseRead(ctx)

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.shutdown:
			return closeForShutdown(conn)
		case <-ctx.Done():
			return ctx.Err()
		case now := <-ticker.C:
			if err := send(ctx, conn, message{websocket.MessageText, []byte(now.Format(time.RFC3339))}); err != nil {
				return err
			}
		}
	}
}
