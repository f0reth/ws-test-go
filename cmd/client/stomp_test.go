package main

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"ws-test/internal/protocol"

	"github.com/coder/websocket"
	"github.com/go-stomp/stomp/v3/frame"
)

// serveStomp は購読を受け付け、0 から順に count 件のメッセージを送る。
func serveStomp(ctx context.Context, ws *websocket.Conn, count int) *frame.Reader {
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
			frame.Destination, protocol.TimeTopic,
			frame.Subscription, sub.Header.Get(frame.Id),
			frame.MessageId, strconv.Itoa(i))
		f.Body = []byte(strconv.Itoa(i))
		w.Write(f)
	}
	return r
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

// startStomp は STOMP クライアントを起動し、終了すると閉じられる channel を返す。
func startStomp(ctx context.Context, url string, process func([]byte)) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		runStomp(ctx, url, process)
	}()
	return done
}

func TestStompProcessesConcurrentlyUpToLimit(t *testing.T) {
	url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		serveStomp(ctx, ws, maxTasks*3).Read()
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var running, peak atomic.Int32
	processed := make(chan struct{}, maxTasks*3)
	done := startStomp(ctx, url, func([]byte) {
		n := running.Add(1)
		defer running.Add(-1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		time.Sleep(50 * time.Millisecond)
		processed <- struct{}{}
	})
	for range maxTasks * 3 {
		wait(t, processed)
	}
	if got := peak.Load(); got != maxTasks {
		t.Errorf("got peak %d, want %d", got, maxTasks)
	}
	cancel()
	wait(t, done)
}

func TestStompReconnectsWithoutInterruptingProcessing(t *testing.T) {
	url := startServer(t, func(ctx context.Context, n int32, ws *websocket.Conn) {
		r := serveStomp(ctx, ws, int(n)) // 1回目は "0"、2回目は "0" と "1"
		if n == 1 {
			ws.Close(websocket.StatusGoingAway, "")
			return
		}
		r.Read()
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	release, finished := make(chan struct{}), make(chan struct{}, 3)
	reconnected := make(chan struct{})
	done := startStomp(ctx, url, func(body []byte) {
		if string(body) == "1" {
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
func TestStompReconnectsWhileQueueIsFull(t *testing.T) {
	reconnected := make(chan struct{})
	url := startServer(t, func(ctx context.Context, n int32, ws *websocket.Conn) {
		if n == 1 {
			serveStomp(ctx, ws, maxTasks+maxQueued+100)
			ws.Close(websocket.StatusGoingAway, "")
			return
		}
		close(reconnected)
		serveStomp(ctx, ws, 0).Read()
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	release := make(chan struct{})
	var processed atomic.Int32
	done := startStomp(ctx, url, func([]byte) {
		<-release
		processed.Add(1)
	})
	wait(t, reconnected)
	cancel()
	close(release)
	wait(t, done)
	if got := processed.Load(); got != maxTasks { // 処理待ちのものは破棄する
		t.Errorf("processed %d messages, want %d", got, maxTasks)
	}
}

func TestStompCancelDisconnectsAndWaitsForProcessing(t *testing.T) {
	command := make(chan string, 1)
	url := startServer(t, func(ctx context.Context, _ int32, ws *websocket.Conn) {
		// 処理待ちのメッセージが溜まっていても切断できることを確認するため、多めに送る。
		r := serveStomp(ctx, ws, 100)
		f, err := r.Read()
		if err != nil {
			command <- err.Error()
			return
		}
		command <- f.Command
		frame.NewWriter(websocket.NetConn(ctx, ws, websocket.MessageText)).
			Write(frame.New(frame.RECEIPT, frame.ReceiptId, f.Header.Get(frame.Receipt)))
		r.Read()
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	started, release := make(chan struct{}, 100), make(chan struct{})
	done := startStomp(ctx, url, func([]byte) {
		started <- struct{}{}
		<-release
	})
	for range maxTasks {
		wait(t, started)
	}
	cancel()
	if got := wait(t, command); got != frame.DISCONNECT {
		t.Errorf("got %q, want DISCONNECT", got)
	}
	select {
	case <-done:
		t.Fatal("stopped while processing")
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	wait(t, done)
}
