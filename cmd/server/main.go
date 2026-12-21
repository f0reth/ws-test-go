package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"ws-test/internal/protocol"

	"github.com/coder/websocket"
)

const (
	addr            = "localhost:8080"
	writeTimeout    = 10 * time.Second // 超えると接続が切れる
	shutdownTimeout = 30 * time.Second
)

var (
	errShutdown     = errors.New("server shutdown")
	errTooManyTasks = errors.New("too many concurrent messages")
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	context.AfterFunc(ctx, stop) // 2回目のシグナルで即終了させる

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("listening on ws://%s (/echo, /time, /stomp)", addr)
	if err := run(ctx, ln, process); err != nil {
		log.Fatal(err)
	}
	log.Print("shutdown complete")
}

// 時間のかかる処理はここに書く。
func process(ctx context.Context, msg []byte) []byte {
	return msg
}

func run(ctx context.Context, ln net.Listener, process func(context.Context, []byte) []byte) error {
	s := &server{process: process, shutdown: ctx.Done()}
	mux := http.NewServeMux()
	mux.HandleFunc("/echo", s.serve(s.echo))
	mux.HandleFunc("/time", s.serve(s.sendTime))
	mux.HandleFunc("/stomp", s.serve(s.stomp, protocol.STOMPSubprotocol))
	httpServer := &http.Server{Handler: mux}

	serveErr := make(chan error, 1)
	go func() { serveErr <- httpServer.Serve(ln) }()
	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
	}

	log.Print("shutting down")
	timeout, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := httpServer.Shutdown(timeout); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}

	// Shutdown は WebSocket 接続の終了を待たない。
	done := make(chan struct{})
	go func() {
		s.conns.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-timeout.Done():
		return fmt.Errorf("waiting for connections: %w", timeout.Err())
	}
}

type server struct {
	process  func(context.Context, []byte) []byte
	shutdown <-chan struct{}
	conns    sync.WaitGroup
}

func (s *server) serve(stream func(context.Context, *websocket.Conn) error, subprotocols ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.conns.Add(1)
		defer s.conns.Done()

		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: subprotocols})
		if err != nil {
			log.Printf("%s %s: accept: %v", r.RemoteAddr, r.URL.Path, err)
			return
		}
		defer conn.CloseNow()

		log.Printf("%s %s: connected", r.RemoteAddr, r.URL.Path)
		err = stream(r.Context(), conn)
		log.Printf("%s %s: disconnected: %v", r.RemoteAddr, r.URL.Path, err)
	}
}

// Read の ctx がキャンセルされると接続が即座に切れるため、その前に呼ぶ。
func closeForShutdown(conn *websocket.Conn) error {
	conn.Close(websocket.StatusGoingAway, errShutdown.Error())
	return errShutdown
}

func send(ctx context.Context, conn *websocket.Conn, msg message) error {
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	return conn.Write(ctx, msg.typ, msg.data)
}

type message struct {
	typ  websocket.MessageType
	data []byte
}

// 上限を超えたら、待たずに切断する。受信を止めると切断を検知できないため。
func (s *server) echo(ctx context.Context, conn *websocket.Conn) error {
	conn.SetReadLimit(protocol.MaxEchoBytes)

	ctx, cancel := context.WithCancel(ctx)
	inbox := make(chan message)
	replies := make(chan message, protocol.MaxEchoInFlight)
	readErr := make(chan error, 1)
	go func() { readErr <- receive(ctx, conn, inbox) }()

	running := 0
	defer func() {
		cancel()
		for range running {
			<-replies
		}
	}()

	stopping := false
	shutdown, input := s.shutdown, inbox
	for !stopping || running > 0 {
		select {
		case <-shutdown:
			stopping = true
			shutdown, input = nil, nil
		case err := <-readErr:
			return err
		case msg := <-input:
			if running == protocol.MaxEchoInFlight {
				conn.Close(websocket.StatusPolicyViolation, errTooManyTasks.Error())
				return errTooManyTasks
			}
			running++
			go func() { replies <- message{msg.typ, s.process(ctx, msg.data)} }()
		case reply := <-replies:
			running-- // 返信直後に次が届いても上限を超えないよう、送信前に減らす
			if err := send(ctx, conn, reply); err != nil {
				return err
			}
		}
	}
	return closeForShutdown(conn)
}

func receive(ctx context.Context, conn *websocket.Conn, inbox chan<- message) error {
	for {
		typ, data, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		select {
		case inbox <- message{typ, data}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (s *server) sendTime(ctx context.Context, conn *websocket.Conn) error {
	// 切断されると ctx がキャンセルされ、データを受信すると接続が閉じる。
	ctx = conn.CloseRead(ctx)

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.shutdown:
			return closeForShutdown(conn)
		case <-ctx.Done():
			return ctx.Err()
		case now := <-ticker.C:
			if err := send(ctx, conn, message{websocket.MessageText, []byte(now.Format(time.RFC3339))}); err != nil {
				return err
			}
		}
	}
}
