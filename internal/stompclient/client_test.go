package stompclient

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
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

// startServer は何番目の接続かを handle に渡すサーバーを起動する。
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

// serve は購読を受け付け、0 から順に count 件のメッセージを送る。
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

// waitDisconnect はクライアントが切断するまで、届いた ack などを読み捨てる。
func waitDisconnect(r *frame.Reader) {
	for {
		if f, err := r.Read(); err != nil || f != nil && f.Command == frame.DISCONNECT {
			return
		}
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

// start はクライアントを起動し、終了すると閉じられる channel を返す。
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
		r := serve(ctx, ws, int(n)) // 1回目は "0"、2回目は "0" と "1"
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

// 処理が詰まってキューが溢れていても、切断を検知して再接続する。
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
	if got := processed.Load(); int(got) != cfg.Concurrency { // 処理待ちのものは破棄する
		t.Errorf("processed %d messages, want %d", got, cfg.Concurrency)
	}
}

// 一度に届いても、同時処理数と処理待ちの上限の合計までは受け付け、超えた分だけを破棄する。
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

// 処理が終わったメッセージにだけ、終わった順に ack を返す。
func TestAcksAfterProcessing(t *testing.T) {
	acks := make(chan string, 2)
	url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		r := serve(ctx, ws, 2)
		for {
			f, err := r.Read()
			if err != nil || f.Command != frame.ACK {
				return
			}
			acks <- f.Header.Get(frame.Id)
		}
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
		if got, want := wait(t, acks), "ack-"+body; got != want {
			t.Errorf("got %s, want %s", got, want)
		}
	}
	cancel()
	wait(t, done)
}

// 処理がエラーになったメッセージには ack を返さず、次のメッセージの処理を続ける。
func TestDoesNotAckFailedMessages(t *testing.T) {
	acks := make(chan string, 2)
	url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		r := serve(ctx, ws, 2)
		for {
			f, err := r.Read()
			if err != nil || f.Command != frame.ACK {
				return
			}
			acks <- f.Header.Get(frame.Id)
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cfg := testConfig()
	cfg.Concurrency = 1 // 届いた順に1件ずつ処理させる
	done := start(t, ctx, url, cfg, func(msg *stomp.Message) error {
		if string(msg.Body) == "0" {
			return errors.New("failed")
		}
		return nil
	})
	if got := wait(t, acks); got != "ack-1" {
		t.Errorf("got %s, want ack-1", got)
	}
	cancel()
	wait(t, done)
}

func bodyKey(msg *stomp.Message) (string, error) { return string(msg.Body), nil }

// 処理中に接続が切れて同じメッセージが再び届いたら、処理は1回だけにし、新しい接続で ack を返す。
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

// 処理中のものがキャンセル後に失敗しても、終わるのを待っていた重複メッセージの処理は始めない。
func TestDoesNotRetryDuplicatesAfterCancel(t *testing.T) {
	cfg := testConfig()
	cfg.DedupKey = func(*stomp.Message) (string, error) { return "same", nil }
	url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		waitDisconnect(serve(ctx, ws, cfg.Concurrency))
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	started, release := make(chan struct{}, cfg.Concurrency), make(chan struct{})
	done := start(t, ctx, url, cfg, func(*stomp.Message) error {
		started <- struct{}{}
		<-release
		return errors.New("failed")
	})
	wait(t, started)
	time.Sleep(100 * time.Millisecond) // 残りのメッセージが待ち始めるのを待つ
	cancel()
	close(release)
	wait(t, done)
	if n := len(started); n > 0 {
		t.Errorf("started %d more tasks after cancel", n)
	}
}

// 一意な値を取り出せないメッセージは処理せず、ack も返さない。
func TestDoesNotProcessMessagesWithoutDedupKey(t *testing.T) {
	acks := make(chan string, 3)
	url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		r := serve(ctx, ws, 3)
		for {
			f, err := r.Read()
			if err != nil || f.Command != frame.ACK {
				return
			}
			acks <- f.Header.Get(frame.Id)
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cfg := testConfig()
	cfg.Concurrency = 1 // 届いた順に1件ずつ処理させる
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
	if got := wait(t, acks); got != "ack-2" {
		t.Errorf("got %s, want ack-2", got)
	}
	cancel()
	wait(t, done)
}

// キャンセルされても、処理中のメッセージの ack を返してから切断する。
func TestCancelAcksRunningTasksBeforeDisconnect(t *testing.T) {
	cfg := testConfig()
	commands := make(chan string, 100)
	url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		// 処理待ちのメッセージが溜まっていても切断できることを確認するため、多めに送る。
		r := serve(ctx, ws, 100)
		for {
			f, err := r.Read()
			if err != nil {
				return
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

func TestNewValidates(t *testing.T) {
	handle := func(*stomp.Message) error { return nil }
	if _, err := New("", testDestination, nil, DefaultConfig()); err == nil {
		t.Error("nil handle was accepted")
	}
	for name, tt := range map[string]struct {
		change func(*Config)
		want   []string // エラーに含まれる項目。空なら正しい設定
	}{
		"default":           {func(*Config) {}, nil},
		"zero allowed":      {func(c *Config) { c.QueueSize, c.HeartBeatInterval, c.ReadTimeout = 0, 0, 0 }, nil},
		"equal backoff":     {func(c *Config) { c.Reconnect.MaxBackoff = c.Reconnect.MinBackoff }, nil},
		"Concurrency":       {func(c *Config) { c.Concurrency = 0 }, []string{"Concurrency"}},
		"QueueSize":         {func(c *Config) { c.QueueSize = -1 }, []string{"QueueSize"}},
		"DedupTTL":          {func(c *Config) { c.DedupTTL = 0 }, []string{"DedupTTL"}},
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
