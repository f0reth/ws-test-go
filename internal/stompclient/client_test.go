package stompclient

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"ws-test/internal/protocol"
	"ws-test/internal/testserver"

	"github.com/coder/websocket"
	"github.com/go-stomp/stomp/v3"
	"github.com/go-stomp/stomp/v3/frame"
)

const testDestination = "/topic/test"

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

type testClient struct {
	cancel context.CancelFunc
	done   <-chan struct{}
}

func decodeBody(msg *stomp.Message) (string, error) { return string(msg.Body), nil }

func start(t *testing.T, url string, cfg Config, process func(string) error) testClient {
	t.Helper()
	return startHandler(t, url, cfg, Handler[string]{Decode: decodeBody, Process: process})
}

func startHandler(t *testing.T, url string, cfg Config, handler Handler[string]) testClient {
	t.Helper()
	client, err := New(url, testDestination, handler, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		client.Run(ctx)
	}()
	return testClient{cancel, done}
}

func (c testClient) stop(t *testing.T) {
	t.Helper()
	c.cancel()
	wait(t, c.done)
}

func TestProcessesConcurrentlyUpToLimit(t *testing.T) {
	cfg := testConfig()
	url := testserver.StartWebSocket(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		serve(ctx, ws, cfg.Concurrency*3).waitDisconnect()
	})

	var running, peak atomic.Int32
	processed := make(chan struct{}, cfg.Concurrency*3)
	client := start(t, url, cfg, func(string) error {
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
	client.stop(t)
}

func TestReconnectsWithoutInterruptingProcessing(t *testing.T) {
	cfg := testConfig()
	url := testserver.StartWebSocket(t, func(ctx context.Context, n int32, ws *websocket.Conn) {
		s := serve(ctx, ws, int(n))
		if n == 1 {
			ws.Close(websocket.StatusGoingAway, "")
			return
		}
		s.waitDisconnect()
	})

	release, finished := make(chan struct{}), make(chan struct{}, 3)
	reconnected := make(chan struct{})
	client := start(t, url, cfg, func(body string) error {
		if body == "1" {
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
	client.stop(t)
}

func TestDropsOnlyMessagesOverCapacity(t *testing.T) {
	for _, queueSize := range []int{0, 1, 10} {
		t.Run(strconv.Itoa(queueSize), func(t *testing.T) {
			cfg := testConfig()
			cfg.QueueSize = queueSize
			capacity := cfg.Concurrency + cfg.QueueSize
			reconnected := make(chan struct{})
			url := testserver.StartWebSocket(t, func(ctx context.Context, n int32, ws *websocket.Conn) {
				if n == 1 {
					serve(ctx, ws, capacity+5)
					ws.Close(websocket.StatusGoingAway, "")
					return
				}
				close(reconnected) // 1回目の接続のメッセージはすべて受信済み
				serve(ctx, ws, 0).waitDisconnect()
			})

			release, processed := make(chan struct{}), make(chan string, capacity+5)
			client := start(t, url, cfg, func(body string) error {
				<-release
				processed <- body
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
			client.stop(t)
			if n := len(processed); n > 0 {
				t.Errorf("processed %d messages over capacity", n)
			}
		})
	}
}

func TestAcksAfterProcessing(t *testing.T) {
	acks := make(chan string, 2)
	url := testserver.StartWebSocket(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		serve(ctx, ws, 2).forwardResponses(acks)
	})

	release := map[string]chan struct{}{"0": make(chan struct{}), "1": make(chan struct{})}
	client := start(t, url, testConfig(), func(body string) error {
		<-release[body]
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
	client.stop(t)
}

func TestNacksFailedMessages(t *testing.T) {
	responses := make(chan string, 2)
	url := testserver.StartWebSocket(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		serve(ctx, ws, 2).forwardResponses(responses)
	})

	cfg := testConfig()
	cfg.Concurrency = 1 // 届いた順に処理させる
	client := start(t, url, cfg, func(body string) error {
		if body == "0" {
			return errors.New("failed")
		}
		return nil
	})
	for _, want := range []string{"NACK ack-0", "ACK ack-1"} {
		if got := wait(t, responses); got != want {
			t.Errorf("got %s, want %s", got, want)
		}
	}
	client.stop(t)
}

func TestNacksLargeBacklogWithoutReconnecting(t *testing.T) {
	const count = 2000
	responses := make(chan string, count)
	url := testserver.StartWebSocket(t, func(ctx context.Context, n int32, ws *websocket.Conn) {
		if n > 1 {
			t.Error("reconnected")
		}
		serve(ctx, ws, count).forwardResponses(responses)
	})

	cfg := testConfig()
	cfg.Concurrency, cfg.QueueSize = 1, 0
	release := make(chan struct{})
	client := start(t, url, cfg, func(string) error {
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
	client.stop(t)
}

func TestReconnectsPromptlyWithUnsentNacks(t *testing.T) {
	const drops = 10 // 切断時に NACK が溜まっているとは限らないため、繰り返す
	reconnected := make(chan struct{})
	url := testserver.StartWebSocket(t, func(ctx context.Context, n int32, ws *websocket.Conn) {
		if n <= drops {
			serve(ctx, ws, 2000)
			ws.Close(websocket.StatusGoingAway, "")
			return
		}
		close(reconnected)
		accept(ctx, ws).waitDisconnect()
	})

	cfg := testConfig()
	cfg.Reconnect.MaxBackoff = cfg.Reconnect.MinBackoff
	release := make(chan struct{})
	client := start(t, url, cfg, func(string) error {
		<-release
		return nil
	})
	wait(t, reconnected) // 送信キューが埋まったまま切断すると、1回で10秒待たされる
	close(release)
	client.stop(t)
}

func TestFreesCapacityAfterProcessing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		responses := make(chan string, 1)
		url := testserver.StartWebSocket(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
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

		cfg := testConfig()
		cfg.Concurrency, cfg.QueueSize = 1, 0
		client := start(t, url, cfg, func(string) error { return nil })
		for i := range 3 {
			if got := wait(t, responses); got != frame.ACK {
				t.Errorf("message %d: got %s, want ACK", i, got)
			}
		}
		client.stop(t)
	})
}

func sameKey(string) string { return "same" }

func TestProcessesRedeliveredMessageOnce(t *testing.T) {
	redelivered, acks := make(chan struct{}), make(chan string, 1)
	url := testserver.StartWebSocket(t, func(ctx context.Context, n int32, ws *websocket.Conn) {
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

	cfg := testConfig()
	release := make(chan struct{})
	var processed atomic.Int32
	client := startHandler(t, url, cfg, Handler[string]{Decode: decodeBody, Key: sameKey, Process: func(string) error {
		processed.Add(1)
		<-release
		return nil
	}})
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
	client.stop(t)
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
			url := testserver.StartWebSocket(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
				serve(ctx, ws, 2).forwardResponses(responses)
			})

			cfg := testConfig()
			cfg.Concurrency = 1 // 1件目の処理が終わってから2件目を取り出させる
			var processed atomic.Int32
			client := startHandler(t, url, cfg, Handler[string]{Decode: decodeBody, Key: sameKey, Process: func(string) error {
				if processed.Add(1) == 1 {
					return tt.first
				}
				return nil
			}})
			for _, want := range tt.want {
				if got := wait(t, responses); got != want {
					t.Errorf("got %s, want %s", got, want)
				}
			}
			client.stop(t)
			if got := processed.Load(); got != tt.wantProcessed {
				t.Errorf("processed %d times, want %d", got, tt.wantProcessed)
			}
		})
	}
}

func TestForgetsSucceededKeyAfterTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig()
		responses := make(chan string, 1)
		url := testserver.StartWebSocket(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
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

		var processed atomic.Int32
		client := startHandler(t, url, cfg, Handler[string]{Decode: decodeBody, Key: sameKey, Process: func(string) error {
			processed.Add(1)
			time.Sleep(2 * cfg.DedupTTL) // TTL は処理が終わってから数える
			return nil
		}})
		for i, want := range []int32{1, 1, 2} {
			if got := <-responses; got != frame.ACK {
				t.Errorf("message %d: got %s, want ACK", i, got)
			}
			if got := processed.Load(); got != want {
				t.Errorf("processed %d times after message %d, want %d", got, i, want)
			}
		}
		client.stop(t)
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
				key := func(body string) string {
					if body == other {
						return "other"
					}
					return "same"
				}
				responses := make(chan string, duplicates+1)
				url := testserver.StartWebSocket(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
					serve(ctx, ws, duplicates+1).forwardResponses(responses)
				})

				release := make(chan struct{})
				var processed atomic.Int32
				client := startHandler(t, url, cfg, Handler[string]{Decode: decodeBody, Key: key, Process: func(body string) error {
					if body == other {
						return nil
					}
					processed.Add(1)
					<-release
					return tt.err
				}})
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
				client.stop(t)
			})
		})
	}
}

func TestNacksUndecodableMessagesAndEmptyKeys(t *testing.T) {
	responses := make(chan string, 3)
	url := testserver.StartWebSocket(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		serve(ctx, ws, 3).forwardResponses(responses)
	})

	cfg := testConfig()
	cfg.Concurrency = 1 // 届いた順に処理させる
	decode := func(msg *stomp.Message) (string, error) {
		body := string(msg.Body)
		if body == "0" {
			return body, errors.New("invalid")
		}
		return body, nil
	}
	key := func(body string) string {
		if body == "1" {
			return ""
		}
		return "key"
	}
	processed := make(chan string, 3)
	client := startHandler(t, url, cfg, Handler[string]{Decode: decode, Key: key, Process: func(body string) error {
		processed <- body
		return nil
	}})
	if got := wait(t, processed); got != "2" {
		t.Errorf("processed %s, want 2", got)
	}
	for _, want := range []string{"NACK ack-0", "NACK ack-1", "ACK ack-2"} {
		if got := wait(t, responses); got != want {
			t.Errorf("got %s, want %s", got, want)
		}
	}
	client.stop(t)
}

func TestCancelAcksRunningTasksBeforeDisconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig()
		commands := make(chan string, 100)
		url := testserver.StartWebSocket(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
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

		var processed atomic.Int32
		release := make(chan struct{})
		client := start(t, url, cfg, func(string) error {
			processed.Add(1)
			<-release
			return nil
		})
		time.Sleep(time.Second)
		client.cancel()
		time.Sleep(time.Second)
		select {
		case <-client.done:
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
		wait(t, client.done)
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
		url := testserver.StartWebSocket(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
			serve(ctx, ws, 1)
			<-started
		})

		client := start(t, url, cfg, func(string) error {
			close(started)
			<-release
			return nil
		})
		time.Sleep(time.Second)
		client.cancel()
		synctest.Wait()
		select {
		case <-client.done:
			t.Error("stopped while processing")
		default:
		}
		close(release)
		<-client.done
	})
}

func TestStopsWithoutDisconnectReceipt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		url := testserver.StartWebSocket(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
			s := accept(ctx, ws)
			for {
				if _, err := s.Read(); err != nil {
					return
				}
			}
		})

		cfg := testConfig()
		client := start(t, url, cfg, func(string) error { return nil })
		time.Sleep(time.Second)
		client.cancel()
		canceled := time.Now()
		<-client.done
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
				url := testserver.StartWebSocket(t, func(ctx context.Context, n int32, ws *websocket.Conn) {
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

				release := make(chan struct{})
				started := time.Now()
				client := start(t, url, cfg, func(string) error {
					<-release
					return nil
				})
				<-reconnected
				if got, want := time.Since(started), tt.want+cfg.Reconnect.MinBackoff; got != want {
					t.Errorf("reconnected after %v, want %v", got, want)
				}
				close(release)
				client.stop(t)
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
		url := testserver.StartWebSocket(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
			s := accept(ctx, ws, frame.HeartBeat, "0,1")
			for {
				f, err := s.Read()
				if err != nil || f != nil {
					return
				}
				beats <- struct{}{}
			}
		})

		cfg := testConfig()
		started := time.Now()
		client := start(t, url, cfg, func(string) error { return nil })
		for i := range 3 {
			<-beats
			if got, want := time.Since(started), time.Duration(i+1)*cfg.HeartBeatInterval; got != want {
				t.Errorf("got heart-beat %d after %v, want %v", i, got, want)
			}
		}
		client.stop(t)
	})
}

func TestHandshake(t *testing.T) {
	sessions, subprotocol := make(chan session, 1), make(chan string, 1)
	url := testserver.StartWebSocket(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		subprotocol <- ws.Subprotocol()
		s := accept(ctx, ws)
		sessions <- s
		s.waitDisconnect()
	})

	cfg := testConfig()
	cfg.ConnOpts = []func(*stomp.Conn) error{stomp.ConnOpt.Login("user", "pass")}
	client := start(t, url, cfg, func(string) error { return nil })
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
	client.stop(t)
}

func TestNewValidates(t *testing.T) {
	handler := Handler[string]{Decode: decodeBody, Process: func(string) error { return nil }}
	for _, h := range []Handler[string]{{Decode: handler.Decode}, {Process: handler.Process}} {
		if _, err := New("", testDestination, h, DefaultConfig()); err == nil {
			t.Error("handler without Decode or Process was accepted")
		}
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
			_, err := New("", testDestination, handler, cfg)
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
