package reconnect

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestBacksOffWhenConnectionsCloseImmediately(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if conn, err := websocket.Accept(w, r, nil); err == nil {
			conn.CloseNow()
		}
	}))
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	cfg := DefaultConfig()
	cfg.MinBackoff = 100 * time.Millisecond
	var connected []time.Time
	Run(ctx, srv.URL, cfg, func(conn *websocket.Conn) error {
		defer conn.CloseNow()
		connected = append(connected, time.Now())
		if len(connected) == 4 {
			return nil
		}
		return errors.New("closed")
	})
	if len(connected) != 4 {
		t.Fatalf("connected %d times, want 4", len(connected))
	}
	// 待ち時間の合計は、延長されれば 0.7 秒、されなければ 0.3 秒。
	if got := connected[3].Sub(connected[0]); got < 600*time.Millisecond {
		t.Errorf("reconnected 3 times in %v", got)
	}
}
