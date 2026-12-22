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
	"testing/synctest"
	"time"

	"ws-test/internal/protocol"
	"ws-test/internal/reconnect"
	"ws-test/internal/testserver"

	"github.com/coder/websocket"
	"github.com/go-stomp/stomp/v3"
)

func echo(ctx context.Context, conn *websocket.Conn) error {
	for {
		typ, msg, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		if err := conn.Write(ctx, typ, msg); err != nil {
			return err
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

func TestDecode(t *testing.T) {
	got, err := decode(&stomp.Message{Body: []byte(`{"id":"a","time":"2026-01-02T03:04:05Z"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if want := (protocol.TimeMessage{ID: "a", Time: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}); got != want {
		t.Errorf("got %v, want %v", got, want)
	}
	if _, err := decode(&stomp.Message{Body: []byte("not json")}); err == nil {
		t.Error("accepted a body that is not JSON")
	}
}

func TestTimeStopsOnOutputError(t *testing.T) {
	url := testserver.StartWebSocket(t, func(ctx context.Context, _ int32, conn *websocket.Conn) {
		conn.Write(ctx, websocket.MessageText, []byte("time"))
		conn.Read(ctx)
	})
	r, w := io.Pipe()
	r.Close()
	defer w.Close()
	done := make(chan struct{})
	go func() {
		runTime(t.Context(), url, w)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("client continued after output error")
	}
}

func TestReadLinesStopsWithUnsentInput(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- readLines(ctx, strings.NewReader("unsent\n"), make(chan string))
	}()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("readLines blocked on unsent input")
	}
}

func TestSendsAllLinesAndWaitsForReplies(t *testing.T) {
	status := make(chan websocket.StatusCode, 1)
	url := testserver.StartWebSocket(t, func(ctx context.Context, _ int32, conn *websocket.Conn) {
		status <- websocket.CloseStatus(echo(ctx, conn))
	})

	var input strings.Builder
	for i := range 1000 {
		fmt.Fprintln(&input, i)
	}
	if got := runWithTimeout(t, t.Context(), url, strings.NewReader(input.String())); got != input.String() {
		t.Errorf("got %d bytes, want %d bytes", len(got), input.Len())
	}
	if got := <-status; got != websocket.StatusNormalClosure {
		t.Errorf("got close status %v, want %v", got, websocket.StatusNormalClosure)
	}
}

func TestLimitsLinesWaitingForReplies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var received atomic.Int32
		reply := make(chan struct{})
		defer close(reply)
		url := testserver.StartWebSocket(t, func(ctx context.Context, _ int32, conn *websocket.Conn) {
			go func() {
				for range reply {
					conn.Write(ctx, websocket.MessageText, []byte("ok"))
				}
			}()
			for {
				if _, _, err := conn.Read(ctx); err != nil {
					return
				}
				received.Add(1)
			}
		})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			runEcho(ctx, url, strings.NewReader(strings.Repeat("x\n", protocol.MaxEchoInFlight*2)), io.Discard)
			close(done)
		}()
		synctest.Wait()
		if got := received.Load(); got != protocol.MaxEchoInFlight {
			t.Errorf("sent %d lines without replies, want %d", got, protocol.MaxEchoInFlight)
		}
		reply <- struct{}{}
		synctest.Wait()
		if got := received.Load(); got != protocol.MaxEchoInFlight+1 {
			t.Errorf("sent %d lines after a reply, want %d", got, protocol.MaxEchoInFlight+1)
		}
		cancel()
		<-done
	})
}

func TestReconnectsWhenServerStopsResponding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		connected := make(chan int32, 10)
		url := testserver.StartWebSocket(t, func(ctx context.Context, n int32, conn *websocket.Conn) {
			connected <- n
			if n == 1 {
				<-t.Context().Done() // 受信しないので ping に応答しない
				return
			}
			conn.Read(ctx)
		})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			runTime(ctx, url, io.Discard)
			close(done)
		}()
		<-connected
		start := time.Now()
		<-connected
		if got, want := time.Since(start), pingInterval+pingTimeout+reconnect.DefaultConfig().MinBackoff; got != want {
			t.Errorf("reconnected after %v, want %v", got, want)
		}
		time.Sleep(time.Minute)
		if len(connected) > 0 {
			t.Error("disconnected from a server that responds to pings")
		}
		cancel()
		<-done
	})
}

func TestStopsInputAtLineOverSizeLimit(t *testing.T) {
	url := testserver.StartWebSocket(t, func(ctx context.Context, _ int32, conn *websocket.Conn) {
		conn.SetReadLimit(-1)
		for {
			typ, msg, err := conn.Read(ctx)
			if err != nil {
				return
			}
			if len(msg) > protocol.MaxEchoBytes {
				msg = []byte("over the limit")
			}
			conn.Write(ctx, typ, msg)
		}
	})
	limit := strings.Repeat("x", protocol.MaxEchoBytes)
	for _, newline := range []string{"", "\n", "\r\n"} {
		if got := runWithTimeout(t, t.Context(), url, strings.NewReader(limit+newline)); got != limit+"\n" {
			t.Errorf("newline %q: got %d bytes, want %d bytes", newline, len(got), len(limit)+1)
		}
		if got := runWithTimeout(t, t.Context(), url, strings.NewReader("before\n"+limit+"x"+newline+"after")); got != "before\n" {
			t.Errorf("newline %q: got %.20q over the limit, want only the line before it", newline, got)
		}
	}
}

func TestReconnects(t *testing.T) {
	in, input := io.Pipe()
	url := testserver.StartWebSocket(t, func(ctx context.Context, n int32, conn *websocket.Conn) {
		if n == 1 {
			conn.Read(ctx)
			conn.Close(websocket.StatusGoingAway, "")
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
	url := testserver.StartWebSocket(t, func(ctx context.Context, n int32, conn *websocket.Conn) {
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
	url := testserver.StartWebSocket(t, func(ctx context.Context, _ int32, conn *websocket.Conn) {
		conn.Read(ctx) // クライアントの接続完了を待つ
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
