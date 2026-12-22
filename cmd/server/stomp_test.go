package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"ws-test/internal/protocol"

	"github.com/coder/websocket"
	"github.com/go-stomp/stomp/v3"
	"github.com/go-stomp/stomp/v3/frame"
)

const (
	stompConnect   = "CONNECT\naccept-version:1.1,1.2\n\n\x00"
	stompSubscribe = "SUBSCRIBE\nid:1\ndestination:" + protocol.TimeTopic + "\n\n\x00"
)

// heart-beat なら nil を返す。
func readFrame(t *testing.T, ctx context.Context, conn *websocket.Conn) *frame.Frame {
	t.Helper()
	f, err := frame.NewReader(strings.NewReader(read(t, ctx, conn))).Read()
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func wantFrame(t *testing.T, ctx context.Context, conn *websocket.Conn, command string, headers ...string) {
	t.Helper()
	f := readFrame(t, ctx, conn)
	if f == nil {
		t.Fatalf("got heart-beat, want %s", command)
	}
	if f.Command != command {
		t.Fatalf("got %s, want %s", f.Command, command)
	}
	for i := 0; i < len(headers); i += 2 {
		if got := f.Header.Get(headers[i]); got != headers[i+1] {
			t.Errorf("%s: got %s %q, want %q", command, headers[i], got, headers[i+1])
		}
	}
}

func wantHeartBeats(t *testing.T, ctx context.Context, conn *websocket.Conn, count int) {
	t.Helper()
	for range count {
		want := time.Now().Add(time.Second)
		if f := readFrame(t, ctx, conn); f != nil {
			t.Fatalf("got %s, want heart-beat", f.Command)
		}
		if !time.Now().Equal(want) {
			t.Errorf("got heart-beat at %v, want %v", time.Now(), want)
		}
	}
}

// 実際のクライアントライブラリで一通り通信できることを確認する。
func TestStompClient(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, dial := startPipe(t, process)
		ids := map[string]bool{}
		for range 2 {
			ctx, ws := dial("/stomp")
			if got := ws.Subprotocol(); got != protocol.STOMPSubprotocol {
				t.Errorf("got subprotocol %q, want %q", got, protocol.STOMPSubprotocol)
			}
			conn, err := stomp.Connect(websocket.NetConn(ctx, ws, websocket.MessageText))
			if err != nil {
				t.Fatal(err)
			}
			sub, err := conn.Subscribe(protocol.TimeTopic, stomp.AckClientIndividual)
			if err != nil {
				t.Fatal(err)
			}
			for _, respond := range []func(*stomp.Message) error{conn.Ack, conn.Nack} {
				want := time.Now().Add(time.Second)
				msg := <-sub.C
				if msg.Err != nil {
					t.Fatal(msg.Err)
				}
				var body protocol.TimeMessage
				if err := json.Unmarshal(msg.Body, &body); err != nil {
					t.Fatal(err)
				}
				if !body.Time.Equal(want) || !time.Now().Equal(want) {
					t.Errorf("got %v at %v, want at %v", body.Time, time.Now(), want)
				}
				// クライアントは、再接続してもボディの ID で重複を判定する。
				if body.ID == "" || ids[body.ID] {
					t.Errorf("missing or repeated id %q", body.ID)
				}
				ids[body.ID] = true
				if err := respond(msg); err != nil {
					t.Error(err)
				}
			}
			if err := sub.Unsubscribe(); err != nil {
				t.Error(err)
			}
			if err := conn.Disconnect(); err != nil {
				t.Error(err)
			}
		}
	})
}

func TestStompSession(t *testing.T) {
	for _, command := range []string{frame.CONNECT, frame.STOMP} {
		t.Run(command, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				_, dial := startPipe(t, process)
				ctx, conn := dial("/stomp")
				send := func(msg string) {
					t.Helper()
					write(t, ctx, conn, msg)
				}

				send(strings.Replace(stompConnect, frame.CONNECT, command, 1))
				wantFrame(t, ctx, conn, frame.CONNECTED, frame.Version, "1.2", frame.HeartBeat, "1000,0")
				wantHeartBeats(t, ctx, conn, 15) // CONNECT を待つ上限の10秒を過ぎても切断しない

				send(stompSubscribe)
				wantFrame(t, ctx, conn, frame.MESSAGE, frame.Subscription, "1", frame.Destination, protocol.TimeTopic)
				for _, command := range []string{frame.ACK, frame.NACK} {
					send(command + "\nid:x\nreceipt:" + command + "\n\n\x00")
					wantFrame(t, ctx, conn, frame.RECEIPT, frame.ReceiptId, command)
				}

				send("UNSUBSCRIBE\nid:other\n\n\x00")
				wantFrame(t, ctx, conn, frame.MESSAGE, frame.Subscription, "1")
				send("UNSUBSCRIBE\nid:1\n\n\x00")
				wantHeartBeats(t, ctx, conn, 1)
				send(strings.Replace(stompSubscribe, "id:1", "id:2", 1))
				wantFrame(t, ctx, conn, frame.MESSAGE, frame.Subscription, "2")

				send("DISCONNECT\nreceipt:bye\n\n\x00")
				wantFrame(t, ctx, conn, frame.RECEIPT, frame.ReceiptId, "bye")
				wantClose(t, ctx, conn, websocket.StatusNormalClosure)
			})
		})
	}
}

func TestStompDisconnectsClientWithoutConnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, dial := startPipe(t, process)
		ctx, conn := dial("/stomp")
		start := time.Now()
		if _, msg, err := conn.Read(ctx); err == nil {
			t.Errorf("got message %q, want disconnection", msg)
		}
		if got := time.Since(start); got != stompConnectTimeout {
			t.Errorf("disconnected after %v, want %v", got, stompConnectTimeout)
		}
	})
}

func TestStompShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, dial := startPipe(t, process)
		ctx, conn := dial("/stomp")
		write(t, ctx, conn, stompConnect)
		wantFrame(t, ctx, conn, frame.CONNECTED)
		srv.shutdown()
		wantClose(t, ctx, conn, websocket.StatusGoingAway)
		if err := <-srv.done; err != nil {
			t.Error(err)
		}
	})
}

func TestStompRejectsInvalidFrames(t *testing.T) {
	for name, tt := range map[string]struct {
		frames []string
		want   string
	}{
		"not connected":       {[]string{stompSubscribe}, "expected CONNECT"},
		"old version":         {[]string{"CONNECT\naccept-version:1.0,1.1\n\n\x00"}, "only STOMP 1.2"},
		"no subscription id":  {[]string{stompConnect, strings.Replace(stompSubscribe, "id:1\n", "", 1)}, "missing subscription id"},
		"unknown destination": {[]string{stompConnect, strings.Replace(stompSubscribe, protocol.TimeTopic, "/topic/x", 1)}, "unknown destination"},
		"second subscription": {[]string{stompConnect, stompSubscribe, strings.Replace(stompSubscribe, "id:1", "id:2", 1)}, "only one subscription"},
		"SEND":                {[]string{stompConnect, "SEND\ndestination:" + protocol.TimeTopic + "\n\nx\x00"}, "unsupported command SEND"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, conn := dial(t, start(t, process).url+"/stomp")
			for _, f := range tt.frames {
				write(t, ctx, conn, f)
			}
			for {
				f := readFrame(t, ctx, conn)
				if f == nil || f.Command != frame.ERROR {
					continue // エラーより前の応答
				}
				if got := f.Header.Get(frame.Message); !strings.Contains(got, tt.want) {
					t.Errorf("got error %q, want %q", got, tt.want)
				}
				break
			}
			wantClose(t, ctx, conn, websocket.StatusPolicyViolation)
		})
	}
}
