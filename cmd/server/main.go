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

	"github.com/coder/websocket"
)

const (
	addr            = "localhost:8080"
	maxTasks        = 8                // 1接続あたりの同時処理数。超えると切断する
	maxMessageSize  = 64 << 10         // /echo で受信するメッセージの上限（バイト）。超えると切断する
	writeTimeout    = 10 * time.Second // 1件の送信の上限。クライアントが受信を止めた場合に切断する
	shutdownTimeout = 30 * time.Second // 処理中のメッセージと切断を待つ上限
)

var (
	errShutdown     = errors.New("server shutdown")
	errTooManyTasks = errors.New("too many concurrent messages")
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	context.AfterFunc(ctx, stop) // 2回目のシグナルでは即座に終了させる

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

// process は受信データを処理して返信を作る。時間のかかる処理はここに書く。
// 接続が切れると ctx がキャンセルされる。
func process(ctx context.Context, msg []byte) []byte {
	return msg
}

// run は ctx がキャンセルされるまで待ち受け、全接続の終了を待ってから戻る。
func run(ctx context.Context, ln net.Listener, process func(context.Context, []byte) []byte) error {
	s := &server{process: process, shutdown: ctx.Done()}
	mux := http.NewServeMux()
	mux.HandleFunc("/echo", s.serve(s.echo))
	mux.HandleFunc("/time", s.serve(s.sendTime))
	mux.HandleFunc("/stomp", s.serve(s.stomp, stompSubprotocol))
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

	// Shutdown は WebSocket 接続の終了を待たないので、ここで待つ。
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

// serve は接続の確立と後始末を行い、通信内容は stream に任せる。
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

// closeForShutdown は正常に切断する。Read の ctx がキャンセルされると接続が即座に切れるため、その前に呼ぶ。
func closeForShutdown(conn *websocket.Conn) error {
	conn.Close(websocket.StatusGoingAway, errShutdown.Error())
	return errShutdown
}

// send は1件送信する。writeTimeout を過ぎると接続は切れる。
func send(ctx context.Context, conn *websocket.Conn, msg message) error {
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	return conn.Write(ctx, msg.typ, msg.data)
}

type message struct {
	typ  websocket.MessageType
	data []byte
}

// echo は双方向通信で、受信したメッセージを並列に処理して返信する。
// 同時処理数の上限を超えて受信したら切断する。受信を止めて待つと、その間の切断を検知できないため。
func (s *server) echo(ctx context.Context, conn *websocket.Conn) error {
	conn.SetReadLimit(maxMessageSize)

	ctx, cancel := context.WithCancel(ctx)
	inbox := make(chan message)
	replies := make(chan message, maxTasks) // 容量が maxTasks なので、処理側はブロックしない
	readErr := make(chan error, 1)
	go func() { readErr <- receive(ctx, conn, inbox) }()

	running := 0 // 処理中の数
	defer func() {
		cancel() // 返信先がないので処理を中断する
		for range running {
			<-replies
		}
	}()

	stopping := false
	shutdown, input := s.shutdown, inbox // 終了処理に入ったら nil にして、以降は選ばれないようにする
	for !stopping || running > 0 {
		select {
		case <-shutdown: // 新しい処理は始めず、処理中のものに返信してから切断する
			stopping = true
			shutdown, input = nil, nil
		case err := <-readErr:
			return err
		case msg := <-input:
			if running == maxTasks {
				conn.Close(websocket.StatusPolicyViolation, errTooManyTasks.Error())
				return errTooManyTasks
			}
			running++
			go func() { replies <- message{msg.typ, s.process(ctx, msg.data)} }()
		case reply := <-replies:
			running-- // 返信を受け取ったクライアントがすぐ次を送っても上限を超えないよう、送信前に減らす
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

// sendTime はサーバーからのみ送信し、1秒ごとに現在時刻を送る。
func (s *server) sendTime(ctx context.Context, conn *websocket.Conn) error {
	// クライアントの切断で ctx がキャンセルされる。データを受信した場合は接続を閉じる。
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
