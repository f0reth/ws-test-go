package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/coder/websocket"
)

const (
	serverURL   = "ws://localhost:8080"
	dialTimeout = 10 * time.Second

	// 再接続の待ち時間。失敗するたびに倍にし、接続が maxBackoff 以上続いたら最小値に戻す。
	minBackoff = 500 * time.Millisecond
	maxBackoff = 30 * time.Second

	// 応答のない接続を検出するための ping。
	pingInterval = 10 * time.Second
	pingTimeout  = 10 * time.Second

	// 返信待ちの上限。サーバーの maxTasks を超えると切断される。
	maxPending = 8

	// 送受信するメッセージの上限（バイト）。サーバーの maxMessageSize と揃える。
	maxMessageSize = 64 << 10
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	context.AfterFunc(ctx, stop) // 2回目のシグナルでは即座に終了させる

	var mode string
	if len(os.Args) == 2 {
		mode = os.Args[1]
	}
	switch mode {
	case "echo":
		runEcho(ctx, serverURL+"/echo", os.Stdin, os.Stdout)
	case "time":
		runTime(ctx, serverURL+"/time", os.Stdout)
	case "stomp":
		runStomp(ctx, serverURL+"/stomp", process)
	default:
		log.Fatal("usage: client echo|time|stomp")
	}
}

// runEcho は ctx がキャンセルされるか、in をすべて送って返信を受け取るまで通信する。
func runEcho(ctx context.Context, url string, in io.Reader, out io.Writer) {
	lines := make(chan string)
	// 未送信の行がなくなったら再接続をやめる。通信中なら返信を待つため、communicate には ctx を渡す。
	inputCtx, endInput := context.WithCancel(ctx)
	go func() {
		defer close(lines)
		defer endInput()
		if err := readLines(in, lines); err != nil {
			log.Printf("read input: %v", err)
		}
	}()
	run(inputCtx, url, func(conn *websocket.Conn) error {
		return communicate(ctx, conn, lines, out)
	})
}

// runTime は ctx がキャンセルされるまで受信する。
func runTime(ctx context.Context, url string, out io.Writer) {
	run(ctx, url, func(conn *websocket.Conn) error {
		return communicate(ctx, conn, nil, out) // lines が nil なので何も送信しない
	})
}

// readLines は入力を1行ずつ lines に送る。maxMessageSize を超える行があれば、そこで入力を終える。
func readLines(r io.Reader, lines chan<- string) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(nil, maxMessageSize+len("\r\n")) // 改行もバッファに入る
	for scanner.Scan() {
		line := scanner.Text()
		if len(line) > maxMessageSize {
			return bufio.ErrTooLong
		}
		lines <- line
	}
	return scanner.Err()
}

// run は接続して session を実行する。session がエラーを返したら、ctx がキャンセルされるまで再接続を繰り返す。
func run(ctx context.Context, url string, session func(*websocket.Conn) error, subprotocols ...string) {
	backoff := minBackoff
	for {
		conn, err := dial(ctx, url, subprotocols)
		if err == nil {
			log.Print("connected")
			start := time.Now()
			err = session(conn)
			if err == nil {
				return
			}
			// 接続直後の失敗が続く場合にも待ち時間を延ばすため、接続できただけでは戻さない。
			if time.Since(start) >= maxBackoff {
				backoff = minBackoff
			}
		}
		if ctx.Err() != nil {
			log.Print(err)
			return
		}

		// 多数のクライアントが同時に再接続しないよう、待ち時間をばらつかせる。
		delay := backoff/2 + rand.N(backoff/2)
		backoff = min(backoff*2, maxBackoff)
		log.Printf("%v; reconnecting in %v", err, delay.Round(time.Millisecond))
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return
		}
	}
}

func dial(ctx context.Context, url string, subprotocols []string) (*websocket.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{Subprotocols: subprotocols})
	return conn, err
}

// communicate は lines を送信し、受信したメッセージを out に書く。
// 再接続が必要ならエラーを返す。返信待ちのメッセージは再送しない。
func communicate(ctx context.Context, conn *websocket.Conn, lines <-chan string, out io.Writer) error {
	defer conn.CloseNow()
	conn.SetReadLimit(maxMessageSize)

	// 通信中に ctx がキャンセルされると正常に切断できないので、通信には別の Context を使う。
	connCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()

	outbox := make(chan string, maxPending)
	inbox := make(chan []byte)
	errs := make(chan error, 3)
	go func() { errs <- send(connCtx, conn, outbox) }()
	go func() { errs <- receive(connCtx, conn, inbox) }()
	go func() { errs <- heartbeat(connCtx, conn) }()

	pending := 0 // 返信待ちの数
	eof := false
	for !eof || pending > 0 {
		input := lines
		if eof || pending == maxPending {
			input = nil
		}
		select {
		case <-ctx.Done():
			conn.Close(websocket.StatusNormalClosure, "")
			return nil
		case err := <-errs:
			if pending > 0 {
				err = fmt.Errorf("%w (%d replies lost)", err, pending)
			}
			return err
		case line, ok := <-input:
			if !ok {
				eof = true
				continue
			}
			pending++
			outbox <- line // 容量が maxPending なのでブロックしない
		case msg := <-inbox:
			fmt.Fprintf(out, "%s\n", msg)
			if pending > 0 {
				pending--
			}
		}
	}
	conn.Close(websocket.StatusNormalClosure, "")
	return nil
}

func send(ctx context.Context, conn *websocket.Conn, outbox <-chan string) error {
	for {
		select {
		case line := <-outbox:
			if err := conn.Write(ctx, websocket.MessageText, []byte(line)); err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func receive(ctx context.Context, conn *websocket.Conn, inbox chan<- []byte) error {
	for {
		_, msg, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		select {
		case inbox <- msg:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func heartbeat(ctx context.Context, conn *websocket.Conn) error {
	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
			err := conn.Ping(pingCtx)
			cancel()
			if err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
