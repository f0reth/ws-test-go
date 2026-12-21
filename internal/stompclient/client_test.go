package stompclient

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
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
	srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{protocol.STOMPSubprotocol}})
		if err != nil {
			return
		}
		defer ws.CloseNow()
		handle(r.Context(), count.Add(1), ws)
	}))
	// 仮想時間でも動かせるよう、クライアントが使う http.DefaultClient をメモリ上のサーバーにつなぐ。
	original := http.DefaultClient
	http.DefaultClient = srv.Client()
	t.Cleanup(func() { http.DefaultClient = original })
	return srv.URL
}

type session struct {
	*frame.Reader
	*frame.Writer
	connect, subscribe *frame.Frame
}

func accept(ctx context.Context, ws *websocket.Conn, connectedHeaders ...string) session {
	nc := websocket.NetConn(ctx, ws, websocket.MessageText)
	s := session{Reader: frame.NewReader(nc), Writer: frame.NewWriter(nc)}
	s.connect, _ = s.Read()
	s.Write(frame.New(frame.CONNECTED, append([]string{frame.Version, "1.2"}, connectedHeaders...)...))
	s.subscribe, _ = s.Read()
	return s
}

func (s session) sendMessage(i int) {
	if s.subscribe == nil { // 購読前に切断された
		return
	}
	f := frame.New(frame.MESSAGE,
		frame.Destination, s.subscribe.Header.Get(frame.Destination),
		frame.Subscription, s.subscribe.Header.Get(frame.Id),
		frame.MessageId, strconv.Itoa(i),
		frame.Ack, "ack-"+strconv.Itoa(i))
	f.Body = []byte(strconv.Itoa(i))
	s.Write(f)
}

func serve(ctx context.Context, ws *websocket.Conn, count int) session {
	s := accept(ctx, ws)
	for i := range count {
		s.sendMessage(i)
	}
	return s
}

func (s session) waitDisconnect() {
	for {
		if f, err := s.Read(); err != nil || f != nil && f.Command == frame.DISCONNECT {
			return
		}
	}
}

func (s session) forwardResponses(responses chan<- string) {
	for {
		f, err := s.Read()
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
		serve(ctx, ws, cfg.Concurrency*3).waitDisconnect()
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
		s := serve(ctx, ws, int(n))
		if n == 1 {
			ws.Close(websocket.StatusGoingAway, "")
			return
		}
		s.waitDisconnect()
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
				serve(ctx, ws, 0).waitDisconnect()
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
		serve(ctx, ws, 2).forwardResponses(acks)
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
		serve(ctx, ws, 2).forwardResponses(responses)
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
		serve(ctx, ws, count).forwardResponses(responses)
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

func TestReconnectsPromptlyWithUnsentNacks(t *testing.T) {
	const drops = 10 // 切断時に NACK が溜まっているとは限らないため、繰り返す
	reconnected := make(chan struct{})
	url := startServer(t, func(ctx context.Context, n int32, ws *websocket.Conn) {
		if n <= drops {
			serve(ctx, ws, 2000)
			ws.Close(websocket.StatusGoingAway, "")
			return
		}
		close(reconnected)
		accept(ctx, ws).waitDisconnect()
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cfg := testConfig()
	cfg.Reconnect.MaxBackoff = cfg.Reconnect.MinBackoff
	release := make(chan struct{})
	done := start(t, ctx, url, cfg, func(*stomp.Message) error {
		<-release
		return nil
	})
	wait(t, reconnected) // 送信キューが埋まったまま切断すると、1回で10秒待たされる
	close(release)
	cancel()
	wait(t, done)
}

func TestFreesCapacityAfterProcessing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		responses := make(chan string, 1)
		url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
			s := accept(ctx, ws)
			for i := range 3 {
				s.sendMessage(i)
				f, err := s.Read()
				if err != nil {
					return
				}
				responses <- f.Command
				time.Sleep(time.Millisecond) // 応答した直後に枠が空くのを待つ
			}
			s.waitDisconnect()
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		cfg := testConfig()
		cfg.Concurrency, cfg.QueueSize = 1, 0
		done := start(t, ctx, url, cfg, func(*stomp.Message) error { return nil })
		for i := range 3 {
			if got := wait(t, responses); got != frame.ACK {
				t.Errorf("message %d: got %s, want ACK", i, got)
			}
		}
		cancel()
		wait(t, done)
	})
}

func sameKey(*stomp.Message) (string, error) { return "same", nil }

func TestProcessesRedeliveredMessageOnce(t *testing.T) {
	redelivered, acks := make(chan struct{}), make(chan string, 1)
	url := startServer(t, func(ctx context.Context, n int32, ws *websocket.Conn) {
		s := serve(ctx, ws, 1)
		if n == 1 {
			ws.Close(websocket.StatusGoingAway, "")
			return
		}
		close(redelivered)
		if f, err := s.Read(); err == nil {
			acks <- f.Command + " " + f.Header.Get(frame.Id)
		}
		s.waitDisconnect()
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cfg := testConfig()
	cfg.DedupKey = sameKey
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

func TestDuplicateIsProcessedAgainOnlyAfterFailure(t *testing.T) {
	for _, tt := range []struct {
		first         error
		want          []string
		wantProcessed int32
	}{
		{nil, []string{"ACK ack-0", "ACK ack-1"}, 1},
		{errors.New("failed"), []string{"NACK ack-0", "ACK ack-1"}, 2},
	} {
		t.Run(tt.want[0], func(t *testing.T) {
			responses := make(chan string, 2)
			url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
				serve(ctx, ws, 2).forwardResponses(responses)
			})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			cfg := testConfig()
			cfg.Concurrency = 1 // 1件目の処理が終わってから2件目を取り出させる
			cfg.DedupKey = sameKey
			var processed atomic.Int32
			done := start(t, ctx, url, cfg, func(*stomp.Message) error {
				if processed.Add(1) == 1 {
					return tt.first
				}
				return nil
			})
			for _, want := range tt.want {
				if got := wait(t, responses); got != want {
					t.Errorf("got %s, want %s", got, want)
				}
			}
			cancel()
			wait(t, done)
			if got := processed.Load(); got != tt.wantProcessed {
				t.Errorf("processed %d times, want %d", got, tt.wantProcessed)
			}
		})
	}
}

func TestForgetsSucceededKeyAfterTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig()
		cfg.DedupKey = sameKey
		responses := make(chan string, 1)
		url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
			s := accept(ctx, ws)
			for i, delay := range []time.Duration{0, cfg.DedupTTL - time.Millisecond, 2 * time.Millisecond} {
				time.Sleep(delay)
				s.sendMessage(i)
				f, err := s.Read()
				if err != nil {
					return
				}
				responses <- f.Command
			}
			s.waitDisconnect()
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var processed atomic.Int32
		done := start(t, ctx, url, cfg, func(*stomp.Message) error {
			processed.Add(1)
			time.Sleep(2 * cfg.DedupTTL) // TTL は処理が終わってから数える
			return nil
		})
		for i, want := range []int32{1, 1, 2} {
			if got := <-responses; got != frame.ACK {
				t.Errorf("message %d: got %s, want ACK", i, got)
			}
			if got := processed.Load(); got != want {
				t.Errorf("processed %d times after message %d, want %d", got, i, want)
			}
		}
		cancel()
		wait(t, done)
	})
}

func TestDuplicatesShareResultWithoutBlockingWorkers(t *testing.T) {
	for _, tt := range []struct {
		err  error
		want string
	}{{nil, "ACK"}, {errors.New("failed"), "NACK"}} {
		t.Run(tt.want, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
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
					serve(ctx, ws, duplicates+1).forwardResponses(responses)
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
				synctest.Wait() // すべての重複が保留されるのを待つ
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
		})
	}
}

func TestNacksMessagesWithoutDedupKey(t *testing.T) {
	responses := make(chan string, 3)
	url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		serve(ctx, ws, 3).forwardResponses(responses)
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
		return "key", nil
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
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig()
		commands := make(chan string, 100)
		url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
			// 処理待ちが溜まっていても切断できることを確認するため、多めに送る。
			s := serve(ctx, ws, 100)
			for {
				f, err := s.Read()
				if err != nil {
					return
				}
				if f.Command == frame.NACK { // 上限を超えた分
					continue
				}
				commands <- f.Command
				if f.Command == frame.DISCONNECT {
					for i := range 100 { // 切断の応答の前に届いても、応答を受け取れる
						s.sendMessage(i)
					}
					s.Write(frame.New(frame.RECEIPT, frame.ReceiptId, f.Header.Get(frame.Receipt)))
				}
			}
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var processed atomic.Int32
		release := make(chan struct{})
		done := start(t, ctx, url, cfg, func(*stomp.Message) error {
			processed.Add(1)
			<-release
			return nil
		})
		time.Sleep(time.Second)
		cancel()
		time.Sleep(time.Second)
		select {
		case <-done:
			t.Fatal("stopped while processing")
		case got := <-commands:
			t.Fatalf("got %s while processing", got)
		default:
		}
		released := time.Now()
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
		if got := time.Since(released); got >= cfg.DisconnectTimeout {
			t.Errorf("disconnected in %v, want no timeout", got)
		}
		if got := processed.Load(); int(got) != cfg.Concurrency {
			t.Errorf("processed %d messages, want %d", got, cfg.Concurrency)
		}
	})
}

func TestCancelWhileDisconnectedWaitsForRunningTasks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig()
		cfg.Reconnect.MinBackoff = cfg.Reconnect.MaxBackoff
		started, release := make(chan struct{}), make(chan struct{})
		url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
			serve(ctx, ws, 1)
			<-started
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		done := start(t, ctx, url, cfg, func(*stomp.Message) error {
			close(started)
			<-release
			return nil
		})
		time.Sleep(time.Second)
		cancel()
		synctest.Wait()
		select {
		case <-done:
			t.Error("stopped while processing")
		default:
		}
		close(release)
		<-done
	})
}

func TestStopsWithoutDisconnectReceipt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
			s := accept(ctx, ws)
			for {
				if _, err := s.Read(); err != nil {
					return
				}
			}
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		cfg := testConfig()
		done := start(t, ctx, url, cfg, func(*stomp.Message) error { return nil })
		time.Sleep(time.Second)
		cancel()
		canceled := time.Now()
		<-done
		if got := time.Since(canceled); got != cfg.DisconnectTimeout {
			t.Errorf("stopped after %v, want %v", got, cfg.DisconnectTimeout)
		}
	})
}

func TestReconnectsWhenServerHangs(t *testing.T) {
	cfg := testConfig()
	cfg.WriteTimeout = cfg.ConnectTimeout / 2
	for name, tt := range map[string]struct {
		serve func(context.Context, *websocket.Conn, *stallableConn)
		want  time.Duration
	}{
		"no CONNECTED": {
			serve: func(ctx context.Context, ws *websocket.Conn, _ *stallableConn) {
				for {
					if _, _, err := ws.Read(ctx); err != nil {
						return
					}
				}
			},
			want: cfg.ConnectTimeout,
		},
		"no heart-beat": {
			serve: func(ctx context.Context, ws *websocket.Conn, _ *stallableConn) {
				accept(ctx, ws, frame.HeartBeat, "1000,0").waitDisconnect()
			},
			want: cfg.ReadTimeout * 3 / 2,
		},
		"blocked write": {
			serve: func(ctx context.Context, ws *websocket.Conn, conn *stallableConn) {
				s := accept(ctx, ws)
				conn.stalled.Store(true)
				for i := range cfg.Concurrency + cfg.QueueSize + 1 { // 最後の1件に NACK を返させる
					s.sendMessage(i)
				}
				s.waitDisconnect()
			},
			want: cfg.WriteTimeout,
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conns := make(chan *stallableConn, 2)
				reconnected := make(chan struct{})
				url := startServer(t, func(ctx context.Context, n int32, ws *websocket.Conn) {
					conn := <-conns
					if n == 1 {
						tt.serve(ctx, ws, conn)
						return
					}
					close(reconnected)
					accept(ctx, ws).waitDisconnect()
				})
				transport := http.DefaultClient.Transport.(*http.Transport)
				dial := transport.DialContext
				transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
					conn, err := dial(ctx, network, addr)
					if err != nil {
						return nil, err
					}
					c := &stallableConn{Conn: conn, closed: make(chan struct{})}
					conns <- c
					return c, nil
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				release := make(chan struct{})
				started := time.Now()
				done := start(t, ctx, url, cfg, func(*stomp.Message) error {
					<-release
					return nil
				})
				<-reconnected
				if got, want := time.Since(started), tt.want+cfg.Reconnect.MinBackoff; got != want {
					t.Errorf("reconnected after %v, want %v", got, want)
				}
				close(release)
				cancel()
				<-done
			})
		})
	}
}

// stalled にすると、書き込みが閉じるまでブロックする。
type stallableConn struct {
	net.Conn
	stalled   atomic.Bool
	closed    chan struct{}
	closeOnce sync.Once
}

func (c *stallableConn) Write(p []byte) (int, error) {
	if c.stalled.Load() {
		<-c.closed
		return 0, net.ErrClosed
	}
	return c.Conn.Write(p)
}

func (c *stallableConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

func TestSendsHeartBeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		beats := make(chan struct{})
		url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
			s := accept(ctx, ws, frame.HeartBeat, "0,1")
			for {
				f, err := s.Read()
				if err != nil || f != nil {
					return
				}
				beats <- struct{}{}
			}
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		cfg := testConfig()
		started := time.Now()
		done := start(t, ctx, url, cfg, func(*stomp.Message) error { return nil })
		for i := range 3 {
			<-beats
			if got, want := time.Since(started), time.Duration(i+1)*cfg.HeartBeatInterval; got != want {
				t.Errorf("got heart-beat %d after %v, want %v", i, got, want)
			}
		}
		cancel()
		<-done
	})
}

func TestHandshake(t *testing.T) {
	sessions, subprotocol := make(chan session, 1), make(chan string, 1)
	url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		subprotocol <- ws.Subprotocol()
		s := accept(ctx, ws)
		sessions <- s
		s.waitDisconnect()
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cfg := testConfig()
	cfg.ConnOpts = []func(*stomp.Conn) error{stomp.ConnOpt.Login("user", "pass")}
	done := start(t, ctx, url, cfg, func(*stomp.Message) error { return nil })
	if got := wait(t, subprotocol); got != protocol.STOMPSubprotocol {
		t.Errorf("got subprotocol %q, want %q", got, protocol.STOMPSubprotocol)
	}
	s := wait(t, sessions)
	for _, tt := range []struct {
		frame        *frame.Frame
		header, want string
	}{
		{s.connect, frame.AcceptVersion, "1.2"},
		{s.connect, frame.Login, "user"},
		{s.subscribe, frame.Destination, testDestination},
		{s.subscribe, frame.Ack, "client-individual"},
	} {
		if got := tt.frame.Header.Get(tt.header); got != tt.want {
			t.Errorf("%s: got %s %q, want %q", tt.frame.Command, tt.header, got, tt.want)
		}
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
