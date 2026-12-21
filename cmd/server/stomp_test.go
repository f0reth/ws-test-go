package main

import (
	"context"
	"testing"
	"time"

	"ws-test/internal/protocol"

	"github.com/coder/websocket"
	"github.com/go-stomp/stomp/v3"
)

func dialStomp(t *testing.T, url string) *stomp.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	ws, _, err := websocket.Dial(ctx, url+"/stomp", &websocket.DialOptions{Subprotocols: []string{protocol.STOMPSubprotocol}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ws.CloseNow() })
	if got := ws.Subprotocol(); got != protocol.STOMPSubprotocol {
		t.Errorf("got subprotocol %q, want %q", got, protocol.STOMPSubprotocol)
	}
	conn, err := stomp.ConnectWithContext(ctx, websocket.NetConn(ctx, ws, websocket.MessageText))
	if err != nil {
		t.Fatal(err)
	}
	return conn
}

func subscribe(t *testing.T, conn *stomp.Conn, destination string) *stomp.Subscription {
	t.Helper()
	sub, err := conn.Subscribe(destination, stomp.AckAuto)
	if err != nil {
		t.Fatal(err)
	}
	return sub
}

func TestMessageIDAcrossConnections(t *testing.T) {
	srv := start(t, process)
	var previous string
	for range 2 {
		conn := dialStomp(t, srv.url)
		msg := wait(t, subscribe(t, conn, protocol.TimeTopic).C)
		if msg.Err != nil {
			t.Fatal(msg.Err)
		}
		id := msg.Header.Get("message-id")
		if id == "" || id == previous {
			t.Fatalf("missing or repeated message-id %q", id)
		}
		previous = id
		if err := conn.Disconnect(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestStomp(t *testing.T) {
	srv := start(t, process)
	conn := dialStomp(t, srv.url)
	sub := subscribe(t, conn, protocol.TimeTopic)
	for range 2 {
		msg := wait(t, sub.C)
		if msg.Err != nil {
			t.Fatal(msg.Err)
		}
		if _, err := time.Parse(time.RFC3339, string(msg.Body)); err != nil {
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

func TestStompAcceptsAckAndNack(t *testing.T) {
	conn := dialStomp(t, start(t, process).url)
	sub, err := conn.Subscribe(protocol.TimeTopic, stomp.AckClientIndividual)
	if err != nil {
		t.Fatal(err)
	}
	for _, respond := range []func(*stomp.Message) error{conn.Ack, conn.Nack} {
		msg := wait(t, sub.C)
		if msg.Err != nil {
			t.Fatal(msg.Err)
		}
		if err := respond(msg); err != nil {
			t.Fatal(err)
		}
	}
	if err := conn.Disconnect(); err != nil {
		t.Error(err)
	}
}

func TestStompShutdown(t *testing.T) {
	srv := start(t, process)
	sub := subscribe(t, dialStomp(t, srv.url), protocol.TimeTopic)
	wait(t, sub.C)
	srv.shutdown()
	if msg := wait(t, sub.C); msg.Err == nil {
		t.Errorf("got message %q, want error", msg.Body)
	}
	if err := wait(t, srv.done); err != nil {
		t.Error(err)
	}
}

func TestStompRejectsUnknownDestination(t *testing.T) {
	sub := subscribe(t, dialStomp(t, start(t, process).url), "/topic/unknown")
	if msg := wait(t, sub.C); msg.Err == nil {
		t.Errorf("got message %q, want error", msg.Body)
	}
}

func TestStompRejectsSecondSubscription(t *testing.T) {
	conn := dialStomp(t, start(t, process).url)
	subscribe(t, conn, protocol.TimeTopic)
	if msg := wait(t, subscribe(t, conn, protocol.TimeTopic).C); msg.Err == nil {
		t.Errorf("got message %q, want error", msg.Body)
	}
}

func TestStompCanResubscribe(t *testing.T) {
	conn := dialStomp(t, start(t, process).url)
	if err := subscribe(t, conn, protocol.TimeTopic).Unsubscribe(); err != nil {
		t.Fatal(err)
	}
	if msg := wait(t, subscribe(t, conn, protocol.TimeTopic).C); msg.Err != nil {
		t.Error(msg.Err)
	}
}

func TestStompRejectsSend(t *testing.T) {
	conn := dialStomp(t, start(t, process).url)
	if err := conn.Send(protocol.TimeTopic, "text/plain", []byte("x"), stomp.SendOpt.Receipt); err == nil {
		t.Error("SEND was accepted")
	}
}
