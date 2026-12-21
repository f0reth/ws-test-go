package reconnect

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
)

var testConfig = Config{
	DialTimeout: 10 * time.Second,
	MinBackoff:  time.Second,
	MaxBackoff:  4 * time.Second,
}

// 仮想時間で動かせるよう、Run が使う http.DefaultClient をメモリ上のサーバーにつなぐ。
func startServer(t *testing.T, handler http.HandlerFunc) string {
	t.Helper()
	srv := httptest.NewTestServer(t, handler)
	original := http.DefaultClient
	http.DefaultClient = srv.Client()
	t.Cleanup(func() { http.DefaultClient = original })
	return srv.URL
}

func accept(w http.ResponseWriter, r *http.Request) {
	if conn, err := websocket.Accept(w, r, nil); err == nil {
		defer conn.CloseNow()
		conn.Read(r.Context())
	}
}

func TestBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		url := startServer(t, accept)
		sessions := []struct{ duration, wantBackoff time.Duration }{
			{0, 1 * time.Second},
			{0, 2 * time.Second},
			{0, 4 * time.Second},
			{0, 4 * time.Second},
			{testConfig.MaxBackoff - 1, 4 * time.Second},
			{testConfig.MaxBackoff, 1 * time.Second},
			{0, 2 * time.Second},
		}
		n := 0
		var closed time.Time
		Run(t.Context(), url, testConfig, func(conn *websocket.Conn) error {
			defer conn.CloseNow()
			if n > 0 {
				if got, want := time.Since(closed), sessions[n-1].wantBackoff; got != want {
					t.Errorf("reconnected %v after session %d, want %v", got, n, want)
				}
			}
			if n == len(sessions) {
				return nil
			}
			time.Sleep(sessions[n].duration)
			n++
			closed = time.Now()
			return errors.New("closed")
		})
		if n != len(sessions) {
			t.Errorf("stopped after %d sessions, want %d", n, len(sessions))
		}
	})
}

func TestRetriesFailedDials(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		requests := 0
		url := startServer(t, func(w http.ResponseWriter, r *http.Request) {
			requests++
			switch requests {
			case 1:
				<-r.Context().Done() // 応答しない
			case 2:
				w.WriteHeader(http.StatusServiceUnavailable)
			default:
				accept(w, r)
			}
		})
		start := time.Now()
		Run(t.Context(), url, testConfig, func(conn *websocket.Conn) error {
			return conn.CloseNow()
		})
		if got, want := time.Since(start), testConfig.DialTimeout+3*testConfig.MinBackoff; got != want {
			t.Errorf("connected after %v, want %v", got, want)
		}
	})
}

func TestCancelStopsWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		url := startServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		})
		ctx, cancel := context.WithTimeout(t.Context(), testConfig.MinBackoff/2)
		defer cancel()
		start := time.Now()
		Run(ctx, url, testConfig, func(*websocket.Conn) error { return nil })
		if got, want := time.Since(start), testConfig.MinBackoff/2; got != want {
			t.Errorf("stopped after %v, want %v", got, want)
		}
	})
}
