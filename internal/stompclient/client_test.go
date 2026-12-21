package stompclient

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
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
func start(ctx context.Context, url string, cfg Config, handle func(*stomp.Message)) <-chan struct{} {
	client := New(url, testDestination, handle, cfg)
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
	done := start(ctx, url, cfg, func(*stomp.Message) {
		n := running.Add(1)
		defer running.Add(-1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		time.Sleep(50 * time.Millisecond)
		processed <- struct{}{}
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
	done := start(ctx, url, cfg, func(msg *stomp.Message) {
		if string(msg.Body) == "1" {
			close(reconnected)
		}
		<-release
		finished <- struct{}{}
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
	done := start(ctx, url, cfg, func(*stomp.Message) {
		<-release
		processed.Add(1)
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
			done := start(ctx, url, cfg, func(msg *stomp.Message) {
				<-release
				processed <- string(msg.Body)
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
	done := start(ctx, url, testConfig(), func(msg *stomp.Message) { <-release[string(msg.Body)] })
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
	done := start(ctx, url, cfg, func(*stomp.Message) {
		started <- struct{}{}
		<-release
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
	done := start(ctx, url, cfg, func(*stomp.Message) {})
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
	done := start(ctx, url, cfg, func(*stomp.Message) {})
	if got := wait(t, frames).Header.Get(frame.Login); got != "user" {
		t.Errorf("got login %q, want user", got)
	}
	if got := wait(t, frames).Header.Get(frame.Destination); got != testDestination {
		t.Errorf("got destination %q, want %q", got, testDestination)
	}
	cancel()
	wait(t, done)
}
