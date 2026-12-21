package stompclient

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"ws-test/internal/protocol"

	"github.com/coder/websocket"
	"github.com/go-stomp/stomp/v3"
	"github.com/go-stomp/stomp/v3/frame"
)

const testDestination = "/topic/test"

func startServer(t *testing.T, handle func(ctx context.Context, n int32, ws *websocket.Conn)) string {
	t.Helper()
	var count atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{protocol.STOMPSubprotocol}})
		if err != nil {
			return
		}
		defer ws.CloseNow()
		handle(r.Context(), count.Add(1), ws)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func serve(ctx context.Context, ws *websocket.Conn, count int) *frame.Reader {
	nc := websocket.NetConn(ctx, ws, websocket.MessageText)
	r, w := frame.NewReader(nc), frame.NewWriter(nc)
	r.Read() // CONNECT
	w.Write(frame.New(frame.CONNECTED, frame.Version, "1.2"))
	sub, err := r.Read()
	if err != nil {
		return r
	}
	for i := range count {
		f := frame.New(frame.MESSAGE,
			frame.Destination, sub.Header.Get(frame.Destination),
			frame.Subscription, sub.Header.Get(frame.Id),
			frame.MessageId, strconv.Itoa(i),
			frame.Ack, "ack-"+strconv.Itoa(i))
		f.Body = []byte(strconv.Itoa(i))
		w.Write(f)
	}
	return r
}

func waitDisconnect(r *frame.Reader) {
	for {
		if f, err := r.Read(); err != nil || f != nil && f.Command == frame.DISCONNECT {
			return
		}
	}
}

func forwardResponses(r *frame.Reader, responses chan<- string) {
	for {
		f, err := r.Read()
		if err != nil || f.Command == frame.DISCONNECT {
			return
		}
		responses <- f.Command + " " + f.Header.Get(frame.Id)
	}
}

func wait[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(10 * time.Second):
		t.Fatal("timeout")
		panic("unreachable")
	}
}

func testConfig() Config {
	cfg := DefaultConfig()
	cfg.Concurrency = 3
	cfg.QueueSize = 10
	cfg.Reconnect.MinBackoff = 10 * time.Millisecond
	return cfg
}

func start(t *testing.T, ctx context.Context, url string, cfg Config, handle func(*stomp.Message) error) <-chan struct{} {
	t.Helper()
	client, err := New(url, testDestination, handle, cfg)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		client.Run(ctx)
	}()
	return done
}

func TestProcessesConcurrentlyUpToLimit(t *testing.T) {
	cfg := testConfig()
	url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		waitDisconnect(serve(ctx, ws, cfg.Concurrency*3))
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var running, peak atomic.Int32
	processed := make(chan struct{}, cfg.Concurrency*3)
	done := start(t, ctx, url, cfg, func(*stomp.Message) error {
		n := running.Add(1)
		defer running.Add(-1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		time.Sleep(50 * time.Millisecond)
		processed <- struct{}{}
		return nil
	})
	for range cfg.Concurrency * 3 {
		wait(t, processed)
	}
	if got := peak.Load(); int(got) != cfg.Concurrency {
		t.Errorf("got peak %d, want %d", got, cfg.Concurrency)
	}
	cancel()
	wait(t, done)
}

func TestReconnectsWithoutInterruptingProcessing(t *testing.T) {
	cfg := testConfig()
	url := startServer(t, func(ctx context.Context, n int32, ws *websocket.Conn) {
		r := serve(ctx, ws, int(n))
		if n == 1 {
			ws.Close(websocket.StatusGoingAway, "")
			return
		}
		waitDisconnect(r)
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	release, finished := make(chan struct{}), make(chan struct{}, 3)
	reconnected := make(chan struct{})
	done := start(t, ctx, url, cfg, func(msg *stomp.Message) error {
		if string(msg.Body) == "1" {
			close(reconnected)
		}
		<-release
		finished <- struct{}{}
		return nil
	})
	wait(t, reconnected)
	close(release)
	for range 3 {
		wait(t, finished)
	}
	cancel()
	wait(t, done)
}

func TestReconnectsWhileQueueIsFull(t *testing.T) {
	cfg := testConfig()
	reconnected := make(chan struct{})
	url := startServer(t, func(ctx context.Context, n int32, ws *websocket.Conn) {
		if n == 1 {
			serve(ctx, ws, cfg.Concurrency+cfg.QueueSize+100)
			ws.Close(websocket.StatusGoingAway, "")
			return
		}
		close(reconnected)
		waitDisconnect(serve(ctx, ws, 0))
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	release := make(chan struct{})
	var processed atomic.Int32
	done := start(t, ctx, url, cfg, func(*stomp.Message) error {
		<-release
		processed.Add(1)
		return nil
	})
	wait(t, reconnected)
	cancel()
	close(release)
	wait(t, done)
	if got := processed.Load(); int(got) != cfg.Concurrency {
		t.Errorf("processed %d messages, want %d", got, cfg.Concurrency)
	}
}

func TestDropsOnlyMessagesOverCapacity(t *testing.T) {
	for _, queueSize := range []int{0, 1, 10} {
		t.Run(strconv.Itoa(queueSize), func(t *testing.T) {
			cfg := testConfig()
			cfg.QueueSize = queueSize
			capacity := cfg.Concurrency + cfg.QueueSize
			reconnected := make(chan struct{})
			url := startServer(t, func(ctx context.Context, n int32, ws *websocket.Conn) {
				if n == 1 {
					serve(ctx, ws, capacity+5)
					ws.Close(websocket.StatusGoingAway, "")
					return
				}
				close(reconnected) // 1回目の接続のメッセージはすべて受信済み
				waitDisconnect(serve(ctx, ws, 0))
			})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			release, processed := make(chan struct{}), make(chan string, capacity+5)
			done := start(t, ctx, url, cfg, func(msg *stomp.Message) error {
				<-release
				processed <- string(msg.Body)
				return nil
			})
			wait(t, reconnected)
			close(release)
			got := map[string]bool{}
			for range capacity {
				got[wait(t, processed)] = true
			}
			for i := range capacity {
				if !got[strconv.Itoa(i)] {
					t.Errorf("message %d was dropped", i)
				}
			}
			cancel()
			wait(t, done)
			if n := len(processed); n > 0 {
				t.Errorf("processed %d messages over capacity", n)
			}
		})
	}
}

func TestAcksAfterProcessing(t *testing.T) {
	acks := make(chan string, 2)
	url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		forwardResponses(serve(ctx, ws, 2), acks)
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	release := map[string]chan struct{}{"0": make(chan struct{}), "1": make(chan struct{})}
	done := start(t, ctx, url, testConfig(), func(msg *stomp.Message) error {
		<-release[string(msg.Body)]
		return nil
	})
	for _, body := range []string{"1", "0"} {
		select {
		case id := <-acks:
			t.Fatalf("got %s before processing finished", id)
		case <-time.After(100 * time.Millisecond):
		}
		close(release[body])
		if got, want := wait(t, acks), "ACK ack-"+body; got != want {
			t.Errorf("got %s, want %s", got, want)
		}
	}
	cancel()
	wait(t, done)
}

func TestNacksFailedMessages(t *testing.T) {
	responses := make(chan string, 2)
	url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		forwardResponses(serve(ctx, ws, 2), responses)
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cfg := testConfig()
	cfg.Concurrency = 1 // 届いた順に処理させる
	done := start(t, ctx, url, cfg, func(msg *stomp.Message) error {
		if string(msg.Body) == "0" {
			return errors.New("failed")
		}
		return nil
	})
	for _, want := range []string{"NACK ack-0", "ACK ack-1"} {
		if got := wait(t, responses); got != want {
			t.Errorf("got %s, want %s", got, want)
		}
	}
	cancel()
	wait(t, done)
}

func TestNacksLargeBacklogWithoutReconnecting(t *testing.T) {
	const count = 2000
	responses := make(chan string, count)
	url := startServer(t, func(ctx context.Context, n int32, ws *websocket.Conn) {
		if n > 1 {
			t.Error("reconnected")
		}
		forwardResponses(serve(ctx, ws, count), responses)
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cfg := testConfig()
	cfg.Concurrency, cfg.QueueSize = 1, 0
	release := make(chan struct{})
	done := start(t, ctx, url, cfg, func(*stomp.Message) error {
		<-release
		return nil
	})
	for i := 1; i < count; i++ {
		if got, want := wait(t, responses), "NACK ack-"+strconv.Itoa(i); got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
	close(release)
	if got := wait(t, responses); got != "ACK ack-0" {
		t.Errorf("got %s, want ACK ack-0", got)
	}
	cancel()
	wait(t, done)
}

func TestNacksMessagesOverCapacity(t *testing.T) {
	responses := make(chan string, 2)
	url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		forwardResponses(serve(ctx, ws, 2), responses)
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cfg := testConfig()
	cfg.Concurrency, cfg.QueueSize = 1, 0
	release := make(chan struct{})
	done := start(t, ctx, url, cfg, func(*stomp.Message) error {
		<-release
		return nil
	})
	if got := wait(t, responses); got != "NACK ack-1" {
		t.Errorf("got %s, want NACK ack-1", got)
	}
	close(release)
	if got := wait(t, responses); got != "ACK ack-0" {
		t.Errorf("got %s, want ACK ack-0", got)
	}
	cancel()
	wait(t, done)
}

func bodyKey(msg *stomp.Message) (string, error) { return string(msg.Body), nil }

func TestProcessesRedeliveredMessageOnce(t *testing.T) {
	redelivered, acks := make(chan struct{}), make(chan string, 1)
	url := startServer(t, func(ctx context.Context, n int32, ws *websocket.Conn) {
		r := serve(ctx, ws, 1)
		if n == 1 {
			ws.Close(websocket.StatusGoingAway, "")
			return
		}
		close(redelivered)
		if f, err := r.Read(); err == nil {
			acks <- f.Command + " " + f.Header.Get(frame.Id)
		}
		waitDisconnect(r)
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cfg := testConfig()
	cfg.DedupKey = bodyKey
	release := make(chan struct{})
	var processed atomic.Int32
	done := start(t, ctx, url, cfg, func(*stomp.Message) error {
		processed.Add(1)
		<-release
		return nil
	})
	wait(t, redelivered)
	select {
	case got := <-acks:
		t.Fatalf("got %s while processing", got)
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	if got := wait(t, acks); got != "ACK ack-0" {
		t.Errorf("got %s, want ACK ack-0", got)
	}
	cancel()
	wait(t, done)
	if got := processed.Load(); got != 1 {
		t.Errorf("processed %d times, want 1", got)
	}
}

func TestQueuedDuplicateRetriesAfterFailure(t *testing.T) {
	cfg := testConfig()
	cfg.Concurrency = 1
	cfg.DedupKey = func(*stomp.Message) (string, error) { return "same", nil }
	responses := make(chan string, 2)
	url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		forwardResponses(serve(ctx, ws, 2), responses)
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := start(t, ctx, url, cfg, func(msg *stomp.Message) error {
		if string(msg.Body) == "0" {
			return errors.New("failed")
		}
		return nil
	})
	for _, want := range []string{"NACK ack-0", "ACK ack-1"} {
		if got := wait(t, responses); got != want {
			t.Errorf("got %s, want %s", got, want)
		}
	}
	cancel()
	wait(t, done)
}

func TestDuplicatesShareResultWithoutBlockingWorkers(t *testing.T) {
	for _, tt := range []struct {
		err  error
		want string
	}{{nil, "ACK"}, {errors.New("failed"), "NACK"}} {
		t.Run(tt.want, func(t *testing.T) {
			cfg := testConfig()
			duplicates := cfg.Concurrency + 1
			other := strconv.Itoa(duplicates) // 最後に届く、重複ではないメッセージ
			cfg.DedupKey = func(msg *stomp.Message) (string, error) {
				if string(msg.Body) == other {
					return "other", nil
				}
				return "same", nil
			}
			responses := make(chan string, duplicates+1)
			url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
				forwardResponses(serve(ctx, ws, duplicates+1), responses)
			})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			release := make(chan struct{})
			var processed atomic.Int32
			done := start(t, ctx, url, cfg, func(msg *stomp.Message) error {
				if string(msg.Body) == other {
					return nil
				}
				processed.Add(1)
				<-release
				return tt.err
			})
			if got, want := wait(t, responses), "ACK ack-"+other; got != want {
				t.Fatalf("got %s, want %s", got, want)
			}
			close(release)
			got := map[string]bool{}
			for range duplicates {
				got[wait(t, responses)] = true
			}
			for i := range duplicates {
				if want := tt.want + " ack-" + strconv.Itoa(i); !got[want] {
					t.Errorf("missing %s in %v", want, got)
				}
			}
			if n := processed.Load(); n != 1 {
				t.Errorf("processed %d times, want 1", n)
			}
			cancel()
			wait(t, done)
		})
	}
}

func TestNacksMessagesWithoutDedupKey(t *testing.T) {
	responses := make(chan string, 3)
	url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		forwardResponses(serve(ctx, ws, 3), responses)
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cfg := testConfig()
	cfg.Concurrency = 1 // 届いた順に処理させる
	cfg.DedupKey = func(msg *stomp.Message) (string, error) {
		switch string(msg.Body) {
		case "0":
			return "", errors.New("invalid")
		case "1":
			return "", nil
		}
		return bodyKey(msg)
	}
	processed := make(chan string, 3)
	done := start(t, ctx, url, cfg, func(msg *stomp.Message) error {
		processed <- string(msg.Body)
		return nil
	})
	if got := wait(t, processed); got != "2" {
		t.Errorf("processed %s, want 2", got)
	}
	for _, want := range []string{"NACK ack-0", "NACK ack-1", "ACK ack-2"} {
		if got := wait(t, responses); got != want {
			t.Errorf("got %s, want %s", got, want)
		}
	}
	cancel()
	wait(t, done)
}

func TestCancelAcksRunningTasksBeforeDisconnect(t *testing.T) {
	cfg := testConfig()
	commands := make(chan string, 100)
	url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		// 処理待ちが溜まっていても切断できることを確認するため、多めに送る。
		r := serve(ctx, ws, 100)
		for {
			f, err := r.Read()
			if err != nil {
				return
			}
			if f.Command == frame.NACK { // 上限を超えた分
				continue
			}
			commands <- f.Command
			if f.Command == frame.DISCONNECT {
				frame.NewWriter(websocket.NetConn(ctx, ws, websocket.MessageText)).
					Write(frame.New(frame.RECEIPT, frame.ReceiptId, f.Header.Get(frame.Receipt)))
			}
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	started, release := make(chan struct{}, 100), make(chan struct{})
	done := start(t, ctx, url, cfg, func(*stomp.Message) error {
		started <- struct{}{}
		<-release
		return nil
	})
	for range cfg.Concurrency {
		wait(t, started)
	}
	cancel()
	select {
	case <-done:
		t.Fatal("stopped while processing")
	case got := <-commands:
		t.Fatalf("got %s while processing", got)
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	for range cfg.Concurrency {
		if got := wait(t, commands); got != frame.ACK {
			t.Errorf("got %s, want ACK", got)
		}
	}
	if got := wait(t, commands); got != frame.DISCONNECT {
		t.Errorf("got %s, want DISCONNECT", got)
	}
	wait(t, done)
}

func TestSendsHeartBeats(t *testing.T) {
	const interval = 100 * time.Millisecond
	beats := make(chan time.Time, 100)
	url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		nc := websocket.NetConn(ctx, ws, websocket.MessageText)
		r := frame.NewReader(nc)
		r.Read() // CONNECT
		frame.NewWriter(nc).Write(frame.New(frame.CONNECTED, frame.Version, "1.2", frame.HeartBeat, "0,1"))
		r.Read() // SUBSCRIBE
		for {
			f, err := r.Read()
			if err != nil || f != nil {
				return
			}
			beats <- time.Now()
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cfg := testConfig()
	cfg.HeartBeatInterval = interval
	done := start(t, ctx, url, cfg, func(*stomp.Message) error { return nil })
	first := wait(t, beats)
	for range 2 {
		wait(t, beats)
	}
	if got := time.Since(first); got < interval*3/2 {
		t.Errorf("sent 2 heart-beats in %v, want about %v", got, 2*interval)
	}
	cancel()
	wait(t, done)
}

func TestPassesDestinationAndConnOpts(t *testing.T) {
	frames := make(chan *frame.Frame, 2)
	url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		nc := websocket.NetConn(ctx, ws, websocket.MessageText)
		r := frame.NewReader(nc)
		connect, _ := r.Read()
		frames <- connect
		frame.NewWriter(nc).Write(frame.New(frame.CONNECTED, frame.Version, "1.2"))
		subscribe, _ := r.Read()
		frames <- subscribe
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cfg := testConfig()
	cfg.ConnOpts = []func(*stomp.Conn) error{stomp.ConnOpt.Login("user", "pass")}
	done := start(t, ctx, url, cfg, func(*stomp.Message) error { return nil })
	if got := wait(t, frames).Header.Get(frame.Login); got != "user" {
		t.Errorf("got login %q, want user", got)
	}
	if got := wait(t, frames).Header.Get(frame.Destination); got != testDestination {
		t.Errorf("got destination %q, want %q", got, testDestination)
	}
	cancel()
	wait(t, done)
}

func TestBlockedWriteTimesOut(t *testing.T) {
	client, peer := net.Pipe()
	defer client.Close()
	defer peer.Close()
	timer := time.AfterFunc(2*time.Second, func() { peer.Close() })
	defer timer.Stop()
	conn := writeTimeoutConn{client, 20 * time.Millisecond}
	if _, err := conn.Write([]byte("blocked")); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("expected write deadline, got %v", err)
	}
}

func TestNewValidates(t *testing.T) {
	handle := func(*stomp.Message) error { return nil }
	if _, err := New("", testDestination, nil, DefaultConfig()); err == nil {
		t.Error("nil handle was accepted")
	}
	for name, tt := range map[string]struct {
		change func(*Config)
		want   []string
	}{
		"default":           {func(*Config) {}, nil},
		"zero allowed":      {func(c *Config) { c.QueueSize, c.HeartBeatInterval, c.ReadTimeout = 0, 0, 0 }, nil},
		"equal backoff":     {func(c *Config) { c.Reconnect.MaxBackoff = c.Reconnect.MinBackoff }, nil},
		"Concurrency":       {func(c *Config) { c.Concurrency = 0 }, []string{"Concurrency"}},
		"QueueSize":         {func(c *Config) { c.QueueSize = -1 }, []string{"QueueSize"}},
		"DedupTTL":          {func(c *Config) { c.DedupTTL = 0 }, []string{"DedupTTL"}},
		"WriteTimeout":      {func(c *Config) { c.WriteTimeout = 0 }, []string{"WriteTimeout"}},
		"ConnectTimeout":    {func(c *Config) { c.ConnectTimeout = 0 }, []string{"ConnectTimeout"}},
		"HeartBeatInterval": {func(c *Config) { c.HeartBeatInterval = -1 }, []string{"HeartBeatInterval"}},
		"ReadTimeout":       {func(c *Config) { c.ReadTimeout = -1 }, []string{"ReadTimeout"}},
		"DisconnectTimeout": {func(c *Config) { c.DisconnectTimeout = 0 }, []string{"DisconnectTimeout"}},
		"DialTimeout":       {func(c *Config) { c.Reconnect.DialTimeout = 0 }, []string{"DialTimeout"}},
		"MinBackoff":        {func(c *Config) { c.Reconnect.MinBackoff = 0 }, []string{"MinBackoff"}},
		"MaxBackoff":        {func(c *Config) { c.Reconnect.MaxBackoff = c.Reconnect.MinBackoff - 1 }, []string{"MaxBackoff"}},
		"all errors":        {func(c *Config) { *c = Config{} }, []string{"DialTimeout", "MinBackoff", "Concurrency", "DedupTTL", "ConnectTimeout", "DisconnectTimeout"}},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := DefaultConfig()
			tt.change(&cfg)
			_, err := New("", testDestination, handle, cfg)
			if (err != nil) != (len(tt.want) > 0) {
				t.Fatalf("got error %v, want fields %v", err, tt.want)
			}
			for _, field := range tt.want {
				if !strings.Contains(err.Error(), field+" must") {
					t.Errorf("got error %q, want it to mention %s", err, field)
				}
			}
		})
	}
}
