package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"ws-test/internal/protocol"

	"github.com/coder/websocket"
)

// startServer は何番目の接続かを handle に渡すサーバーを起動する。
func startServer(t *testing.T, handle func(ctx context.Context, n int32, conn *websocket.Conn)) string {
	t.Helper()
	var count atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		handle(r.Context(), count.Add(1), conn)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func echo(ctx context.Context, conn *websocket.Conn) {
	for {
		typ, msg, err := conn.Read(ctx)
		if err != nil || conn.Write(ctx, typ, msg) != nil {
			return
		}
	}
}

func runWithTimeout(t *testing.T, ctx context.Context, url string, in io.Reader) string {
	t.Helper()
	var out bytes.Buffer
	done := make(chan struct{})
	go func() {
		runEcho(ctx, url, in, &out)
		close(done)
	}()
	select {
	case <-done:
		return out.String()
	case <-time.After(10 * time.Second):
		t.Fatal("timeout")
		return ""
	}
}

func TestSendsAllLinesAndWaitsForReplies(t *testing.T) {
	url := startServer(t, func(ctx context.Context, _ int32, conn *websocket.Conn) { echo(ctx, conn) })

	var input strings.Builder
	for i := range 1000 {
		fmt.Fprintln(&input, i)
	}
	if got := runWithTimeout(t, t.Context(), url, strings.NewReader(input.String())); got != input.String() {
		t.Errorf("got %d bytes, want %d bytes", len(got), input.Len())
	}
}

func TestSendsLinesUpToSizeLimit(t *testing.T) {
	url := startServer(t, func(ctx context.Context, _ int32, conn *websocket.Conn) {
		conn.SetReadLimit(protocol.MaxEchoBytes)
		echo(ctx, conn)
	})
	limit := strings.Repeat("x", protocol.MaxEchoBytes)
	for _, newline := range []string{"", "\n", "\r\n"} {
		if got := runWithTimeout(t, t.Context(), url, strings.NewReader(limit+newline)); got != limit+"\n" {
			t.Errorf("newline %q: got %d bytes, want %d bytes", newline, len(got), len(limit)+1)
		}
		if got := runWithTimeout(t, t.Context(), url, strings.NewReader(limit+"x"+newline)); got != "" {
			t.Errorf("newline %q: got %d bytes over the limit, want none", newline, len(got))
		}
	}
}

func TestBacksOffWhenConnectionsCloseImmediately(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	var first, last time.Time
	url := startServer(t, func(_ context.Context, n int32, conn *websocket.Conn) {
		switch n {
		case 1:
			first = time.Now()
		case 4:
			last = time.Now()
			cancel()
		}
	})
	in, _ := io.Pipe() // 入力が終わらないようにする
	runWithTimeout(t, ctx, url, in)
	// 待ち時間の合計は、延長されれば 1.75〜3.5 秒、されなければ 0.75〜1.5 秒。
	if got := last.Sub(first); got < 1700*time.Millisecond {
		t.Errorf("reconnected 3 times in %v", got)
	}
}

func TestReconnects(t *testing.T) {
	in, input := io.Pipe()
	url := startServer(t, func(ctx context.Context, n int32, conn *websocket.Conn) {
		if n == 1 {
			conn.Read(ctx)
			conn.Close(websocket.StatusGoingAway, "") // 返信せずに切断する
			return
		}
		go func() {
			fmt.Fprintln(input, "after")
			input.Close()
		}()
		echo(ctx, conn)
	})
	go fmt.Fprintln(input, "lost")

	got := strings.Fields(runWithTimeout(t, t.Context(), url, in))
	if want := []string{"after"}; !slices.Equal(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestDoesNotReconnectAfterInputEnds(t *testing.T) {
	var conns atomic.Int32
	url := startServer(t, func(ctx context.Context, n int32, conn *websocket.Conn) {
		conns.Store(n)
		conn.Read(ctx)
		time.Sleep(100 * time.Millisecond) // クライアントが入力の終わりを検出するのを待つ
	})
	runWithTimeout(t, t.Context(), url, strings.NewReader("lost\n"))
	if got := conns.Load(); got != 1 {
		t.Errorf("got %d connections, want 1", got)
	}
}

func TestStopsWhenInputEndsWhileServerIsDown(t *testing.T) {
	srv := httptest.NewServer(nil)
	srv.Close()
	in, input := io.Pipe()
	time.AfterFunc(100*time.Millisecond, func() { input.Close() })
	runWithTimeout(t, t.Context(), srv.URL, in)
}

func TestKeepsUnsentInputWhileServerIsDown(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		echo(r.Context(), conn)
	}))
	t.Cleanup(srv.Close)

	want := "a\nb\n"
	if got := runWithTimeout(t, t.Context(), srv.URL, strings.NewReader(want)); got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestCancelClosesNormally(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	status := make(chan websocket.StatusCode, 1)
	url := startServer(t, func(ctx context.Context, _ int32, conn *websocket.Conn) {
		conn.Read(ctx) // クライアント側の接続完了を待つ
		cancel()
		_, _, err := conn.Read(ctx)
		status <- websocket.CloseStatus(err)
	})

	in, input := io.Pipe()
	go fmt.Fprintln(input, "x")
	runWithTimeout(t, ctx, url, in)
	select {
	case got := <-status:
		if got != websocket.StatusNormalClosure {
			t.Errorf("got close status %v, want %v", got, websocket.StatusNormalClosure)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout")
	}
}
