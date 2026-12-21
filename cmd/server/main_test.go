package main

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"ws-test/internal/protocol"

	"github.com/coder/websocket"
)

type testServer struct {
	url      string
	shutdown context.CancelFunc
	done     chan error
}

func start(t *testing.T, process func(context.Context, []byte) []byte) testServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return startOn(t, ln, process)
}

func startOn(t *testing.T, ln net.Listener, process func(context.Context, []byte) []byte) testServer {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- run(ctx, ln, process) }()
	return testServer{"ws://" + ln.Addr().String(), cancel, done}
}

func dial(t *testing.T, url string) (context.Context, *websocket.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	conn, _, err := websocket.Dial(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.CloseNow() })
	return ctx, conn
}

func write(t *testing.T, ctx context.Context, conn *websocket.Conn, msg string) {
	t.Helper()
	if err := conn.Write(ctx, websocket.MessageText, []byte(msg)); err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, ctx context.Context, conn *websocket.Conn) string {
	t.Helper()
	_, msg, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return string(msg)
}

func wantClose(t *testing.T, ctx context.Context, conn *websocket.Conn, want websocket.StatusCode) {
	t.Helper()
	for {
		_, _, err := conn.Read(ctx)
		if err == nil {
			continue
		}
		if got := websocket.CloseStatus(err); got != want {
			t.Errorf("got close status %v (%v), want %v", got, err, want)
		}
		return
	}
}

func wait[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timeout")
		panic("unreachable")
	}
}

func TestEcho(t *testing.T) {
	ctx, conn := dial(t, start(t, process).url+"/echo")
	for _, want := range []message{
		{websocket.MessageText, []byte("こんにちは")},
		{websocket.MessageBinary, []byte{0xff, 0x00}},
	} {
		if err := conn.Write(ctx, want.typ, want.data); err != nil {
			t.Fatal(err)
		}
		typ, data, err := conn.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if typ != want.typ || !bytes.Equal(data, want.data) {
			t.Errorf("got %v %q, want %v %q", typ, data, want.typ, want.data)
		}
	}
}

func TestSlowMessageDoesNotBlockOthers(t *testing.T) {
	release := make(chan struct{})
	ctx, conn := dial(t, start(t, func(_ context.Context, msg []byte) []byte {
		if string(msg) == "slow" {
			<-release
		}
		return msg
	}).url+"/echo")

	write(t, ctx, conn, "slow")
	write(t, ctx, conn, "fast")
	if got := read(t, ctx, conn); got != "fast" {
		t.Errorf("got %q, want fast", got)
	}
	close(release)
	if got := read(t, ctx, conn); got != "slow" {
		t.Errorf("got %q, want slow", got)
	}
}

func TestAcceptsMessagesUpToSizeLimit(t *testing.T) {
	ctx, conn := dial(t, start(t, process).url+"/echo")
	conn.SetReadLimit(protocol.MaxEchoBytes)
	want := strings.Repeat("x", protocol.MaxEchoBytes)
	write(t, ctx, conn, want)
	if got := read(t, ctx, conn); got != want {
		t.Errorf("got %d bytes, want %d bytes", len(got), len(want))
	}
	write(t, ctx, conn, want+"x")
	wantClose(t, ctx, conn, websocket.StatusMessageTooBig)
}

func TestAcceptsMessagesUpToConcurrencyLimit(t *testing.T) {
	ctx, conn := dial(t, start(t, process).url+"/echo")
	for range protocol.MaxEchoInFlight {
		write(t, ctx, conn, "x")
	}
	for range 10000 {
		read(t, ctx, conn)
		write(t, ctx, conn, "x")
	}
}

func TestDisconnectsOverConcurrencyLimit(t *testing.T) {
	started, canceled := make(chan struct{}, protocol.MaxEchoInFlight+1), make(chan struct{}, protocol.MaxEchoInFlight+1)
	ctx, conn := dial(t, start(t, blockUntilCanceled(started, canceled)).url+"/echo")
	for range protocol.MaxEchoInFlight {
		write(t, ctx, conn, "x")
		wait(t, started)
	}
	write(t, ctx, conn, "x")
	wantClose(t, ctx, conn, websocket.StatusPolicyViolation)
	for range protocol.MaxEchoInFlight {
		wait(t, canceled)
	}
	if len(started) > 0 {
		t.Error("processed a message over the limit")
	}
}

func TestDisconnectCancelsProcessing(t *testing.T) {
	started, canceled := make(chan struct{}, protocol.MaxEchoInFlight), make(chan struct{}, protocol.MaxEchoInFlight)
	ctx, conn := dial(t, start(t, blockUntilCanceled(started, canceled)).url+"/echo")
	for range protocol.MaxEchoInFlight {
		write(t, ctx, conn, "x")
		wait(t, started)
	}
	conn.CloseNow()
	for range protocol.MaxEchoInFlight {
		wait(t, canceled)
	}
}

func blockUntilCanceled(started, canceled chan<- struct{}) func(context.Context, []byte) []byte {
	return func(ctx context.Context, msg []byte) []byte {
		started <- struct{}{}
		<-ctx.Done()
		canceled <- struct{}{}
		return msg
	}
}

func TestShutdownFinishesProcessing(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	srv := start(t, func(_ context.Context, msg []byte) []byte {
		close(started)
		<-release
		return msg
	})
	ctx, conn := dial(t, srv.url+"/echo")

	write(t, ctx, conn, "slow")
	wait(t, started)
	srv.shutdown()
	select {
	case err := <-srv.done:
		t.Fatalf("stopped while processing: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	close(release)

	if got := read(t, ctx, conn); got != "slow" {
		t.Errorf("got %q, want slow", got)
	}
	wantClose(t, ctx, conn, websocket.StatusGoingAway)
	if err := wait(t, srv.done); err != nil {
		t.Error(err)
	}
}

func TestShutdownWaitsForProcessingAfterDisconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		srv, dial := startPipe(t, func(_ context.Context, msg []byte) []byte {
			<-release
			return msg
		})
		ctx, conn := dial("/echo")
		write(t, ctx, conn, "x")
		synctest.Wait()
		conn.CloseNow()
		srv.shutdown()
		time.Sleep(time.Second)
		select {
		case err := <-srv.done:
			t.Errorf("stopped while processing: %v", err)
			close(release)
		default:
			close(release)
			if err := <-srv.done; err != nil {
				t.Error(err)
			}
		}
	})
}

func TestShutdownTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		srv, dial := startPipe(t, func(_ context.Context, msg []byte) []byte {
			<-release
			return msg
		})
		ctx, conn := dial("/echo")
		write(t, ctx, conn, "x")
		synctest.Wait()
		srv.shutdown()
		start := time.Now()
		if err := <-srv.done; !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got error %v, want %v", err, context.DeadlineExceeded)
		}
		if got := time.Since(start); got != shutdownTimeout {
			t.Errorf("stopped after %v, want %v", got, shutdownTimeout)
		}
	})
}

func TestTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, dial := startPipe(t, process)
		ctx, conn := dial("/time")
		for range 3 {
			want := time.Now().Add(time.Second)
			if got := read(t, ctx, conn); got != want.Format(time.RFC3339) || !time.Now().Equal(want) {
				t.Errorf("got %q at %v, want at %v", got, time.Now(), want)
			}
		}
		srv.shutdown()
		wantClose(t, ctx, conn, websocket.StatusGoingAway)
		if err := <-srv.done; err != nil {
			t.Error(err)
		}
	})
}

func TestTimeRejectsClientMessage(t *testing.T) {
	ctx, conn := dial(t, start(t, process).url+"/time")
	write(t, ctx, conn, "hello")
	wantClose(t, ctx, conn, websocket.StatusPolicyViolation)
}

// net.Pipe はバッファがなく、相手が受信しない限り送信がブロックする。
type pipeListener struct {
	conns  chan net.Conn
	closed chan struct{}
}

func (l pipeListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.conns:
		return conn, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l pipeListener) Close() error {
	close(l.closed)
	return nil
}

func (l pipeListener) Addr() net.Addr { return &net.TCPAddr{} }

// synctest の中で呼ぶ。
func startPipe(t *testing.T, process func(context.Context, []byte) []byte) (testServer, func(path string) (context.Context, *websocket.Conn)) {
	t.Helper()
	ln := pipeListener{make(chan net.Conn), make(chan struct{})}
	srv := startOn(t, ln, process)
	client := &http.Client{Transport: &http.Transport{DialContext: ln.dial}}
	return srv, func(path string) (context.Context, *websocket.Conn) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		t.Cleanup(cancel)
		conn, _, err := websocket.Dial(ctx, srv.url+path, &websocket.DialOptions{
			HTTPClient:   client,
			Subprotocols: []string{protocol.STOMPSubprotocol},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.CloseNow() })
		return ctx, conn
	}
}

func (l pipeListener) dial(context.Context, string, string) (net.Conn, error) {
	client, server := net.Pipe()
	l.conns <- server
	return client, nil
}

func TestDisconnectsClientThatStopsReading(t *testing.T) {
	for path, msg := range map[string]string{
		"/echo":  "x",
		"/time":  "",
		"/stomp": stompConnect,
	} {
		t.Run(path, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv, dial := startPipe(t, process)
				ctx, conn := dial(path)
				if msg != "" {
					write(t, ctx, conn, msg)
				}

				time.Sleep(writeTimeout + 2*time.Second) // /time は1秒後に送信を始める
				if _, got, err := conn.Read(ctx); err == nil {
					t.Errorf("got message %q, want disconnection", got)
				}
				srv.shutdown()
				if err := <-srv.done; err != nil {
					t.Error(err)
				}
			})
		})
	}
}
