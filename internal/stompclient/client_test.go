package stompclient

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"ws-test/internal/protocol"
	"ws-test/internal/reconnect"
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
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		New(url, testDestination, handler, cfg).Run(ctx)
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

func TestNacksOnlyMessagesOverQueueSize(t *testing.T) {
	const over = 5
	cfg := testConfig()
	capacity := cfg.Concurrency + cfg.QueueSize
	started, release := make(chan struct{}, capacity), make(chan struct{})
	responses, reconnected := make(chan string, over), make(chan struct{})
	url := testserver.StartWebSocket(t, func(ctx context.Context, n int32, ws *websocket.Conn) {
		if n > 1 {
			close(reconnected)
			accept(ctx, ws).waitDisconnect()
			return
		}
		s := serve(ctx, ws, cfg.Concurrency)
		for range cfg.Concurrency { // すべてのワーカーが埋まるのを待つ
			<-started
		}
		for i := range cfg.QueueSize + over {
			s.sendMessage(cfg.Concurrency + i)
		}
		for range over {
			f, err := s.Read()
			if err != nil {
				return
			}
			responses <- f.Command + " " + f.Header.Get(frame.Id)
		}
		ws.Close(websocket.StatusGoingAway, "")
	})

	processed := make(chan string, capacity+over)
	client := start(t, url, cfg, func(body string) error {
		started <- struct{}{}
		<-release
		processed <- body
		return nil
	})
	for i := range over {
		if got, want := wait(t, responses), "NACK ack-"+strconv.Itoa(capacity+i); got != want {
			t.Errorf("got %s, want %s", got, want)
		}
	}
	wait(t, reconnected) // 待機中のメッセージは再接続しても残る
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
	const count = 50000 // go-stomp の既定の送信キューでは止まる量
	started, release := make(chan struct{}), make(chan struct{})
	responses := make(chan string, count)
	url := testserver.StartWebSocket(t, func(ctx context.Context, n int32, ws *websocket.Conn) {
		if n > 1 {
			t.Error("reconnected")
		}
		s := serve(ctx, ws, 1)
		<-started
		go func() {
			for i := 1; i < count; i++ {
				s.sendMessage(i)
			}
		}()
		s.forwardResponses(responses)
	})

	cfg := testConfig()
	cfg.Concurrency, cfg.QueueSize = 1, 0
	client := start(t, url, cfg, func(string) error {
		close(started)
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
	synctest.Test(t, func(t *testing.T) {
		const drops = 5 // 切断時に NACK が溜まっているとは限らないため、繰り返す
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

		release := make(chan struct{})
		started := time.Now()
		client := start(t, url, testConfig(), func(string) error {
			<-release
			return nil
		})
		<-reconnected
		// 再接続の間隔 1+2+4+8+16 だけ待つ。
		if got, want := time.Since(started), (1<<drops-1)*reconnect.MinBackoff; got != want {
			t.Errorf("reconnected after %v, want %v", got, want)
		}
		close(release)
		client.stop(t)
	})
}

func sameKey(string) string { return "same" }

func TestNacksDuplicateWhileProcessing(t *testing.T) {
	responses, redeliver := make(chan string), make(chan struct{})
	url := testserver.StartWebSocket(t, func(ctx context.Context, n int32, ws *websocket.Conn) {
		s := serve(ctx, ws, 1)
		if n == 1 {
			ws.Close(websocket.StatusGoingAway, "")
			return
		}
		go func() {
			<-redeliver
			s.sendMessage(1)
		}()
		s.forwardResponses(responses)
	})

	release, finished := make(chan struct{}), make(chan struct{})
	var processed atomic.Int32
	client := startHandler(t, url, testConfig(), Handler[string]{Decode: decodeBody, Key: sameKey, Process: func(string) error {
		processed.Add(1)
		<-release
		close(finished)
		return nil
	}})
	if got := wait(t, responses); got != "NACK ack-0" {
		t.Errorf("got %s while processing, want NACK ack-0", got)
	}
	close(release)
	wait(t, finished)
	time.Sleep(100 * time.Millisecond) // 成功が記録されるのを待つ
	close(redeliver)
	if got := wait(t, responses); got != "ACK ack-1" {
		t.Errorf("got %s after processing, want ACK ack-1", got)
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
		if got := time.Since(released); got >= disconnectTimeout {
			t.Errorf("disconnected in %v, want no timeout", got)
		}
		if got := processed.Load(); int(got) != cfg.Concurrency {
			t.Errorf("processed %d messages, want %d", got, cfg.Concurrency)
		}
	})
}

func TestCancelWhileDisconnectedWaitsForRunningTasks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		url := testserver.StartWebSocket(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
			serve(ctx, ws, 1)
			<-started
		})

		client := start(t, url, testConfig(), func(string) error {
			close(started)
			<-release
			return nil
		})
		time.Sleep(reconnect.MinBackoff / 2) // 切断後、再接続する前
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
		if got := time.Since(canceled); got != disconnectTimeout {
			t.Errorf("stopped after %v, want %v", got, disconnectTimeout)
		}
	})
}

func TestReconnectsWhenServerHangs(t *testing.T) {
	cfg := testConfig()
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
			want: connectTimeout,
		},
		"no heart-beat": {
			serve: func(ctx context.Context, ws *websocket.Conn, _ *stallableConn) {
				accept(ctx, ws, frame.HeartBeat, "1000,0").waitDisconnect()
			},
			want: readTimeout * 3 / 2,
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
			want: writeTimeout,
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
				if got, want := time.Since(started), tt.want+reconnect.MinBackoff; got != want {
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
			if got, want := time.Since(started), time.Duration(i+1)*heartBeatInterval; got != want {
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
