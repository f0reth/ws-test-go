package testserver

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"ws-test/internal/protocol"

	"github.com/coder/websocket"
)

// 仮想時間でも動かせるよう、クライアントが使う http.DefaultClient をメモリ上のサーバーにつなぐ。
func Start(t *testing.T, handler http.HandlerFunc) string {
	t.Helper()
	srv := httptest.NewTestServer(t, handler)
	original := http.DefaultClient
	http.DefaultClient = srv.Client()
	t.Cleanup(func() { http.DefaultClient = original })
	return srv.URL
}

// n は何回目の接続かを1から数えたもの。
func StartWebSocket(t *testing.T, handle func(ctx context.Context, n int32, conn *websocket.Conn)) string {
	t.Helper()
	var count atomic.Int32
	return Start(t, func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{protocol.STOMPSubprotocol}})
		if err != nil {
			return
		}
		defer conn.CloseNow()
		handle(r.Context(), count.Add(1), conn)
	})
}
