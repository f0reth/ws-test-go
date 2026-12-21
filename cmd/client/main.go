package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"ws-test/internal/protocol"
	"ws-test/internal/reconnect"
	"ws-test/internal/stompclient"

	"github.com/coder/websocket"
	"github.com/go-stomp/stomp/v3"
)

const (
	serverURL = "ws://localhost:8080"

	// 応答のない接続を検出するための ping。
	pingInterval = 10 * time.Second
	pingTimeout  = 10 * time.Second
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
		cfg := stompclient.DefaultConfig()
		cfg.DedupKey = dedupKey
		client, err := stompclient.New(serverURL+"/stomp", protocol.TimeTopic, process, cfg)
		if err != nil {
			log.Fatal(err)
		}
		client.Run(ctx)
	default:
		log.Fatal("usage: client echo|time|stomp")
	}
}

// process は STOMP で受信したデータを処理する。時間のかかる処理はここに書く。
// 切断や終了の操作があっても中断されず、最後まで実行される。エラーを返すと ack を返さない。
func process(msg *stomp.Message) error {
	_, err := fmt.Printf("%s\n", msg.Body)
	return err
}

// dedupKey は STOMP で受信したデータから一意な値を取り出す。同じ値のデータは一度しか処理しない。
func dedupKey(msg *stomp.Message) (string, error) {
	return string(msg.Body), nil // 時刻は1秒ごとに変わるので、そのまま使う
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
	reconnect.Run(inputCtx, url, reconnect.DefaultConfig(), func(conn *websocket.Conn) error {
		return communicate(ctx, conn, lines, out)
	})
}

// runTime は ctx がキャンセルされるまで受信する。
func runTime(ctx context.Context, url string, out io.Writer) {
	reconnect.Run(ctx, url, reconnect.DefaultConfig(), func(conn *websocket.Conn) error {
		return communicate(ctx, conn, nil, out) // lines が nil なので何も送信しない
	})
}

// readLines は入力を1行ずつ lines に送る。protocol.MaxEchoBytes を超える行があれば、そこで入力を終える。
func readLines(r io.Reader, lines chan<- string) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(nil, protocol.MaxEchoBytes+len("\r\n")) // 改行もバッファに入る
	for scanner.Scan() {
		line := scanner.Text()
		if len(line) > protocol.MaxEchoBytes {
			return bufio.ErrTooLong
		}
		lines <- line
	}
	return scanner.Err()
}

// communicate は lines を送信し、受信したメッセージを out に書く。
// 再接続が必要ならエラーを返す。返信待ちのメッセージは再送しない。
func communicate(ctx context.Context, conn *websocket.Conn, lines <-chan string, out io.Writer) error {
	defer conn.CloseNow()
	conn.SetReadLimit(protocol.MaxEchoBytes)

	// 通信中に ctx がキャンセルされると正常に切断できないので、通信には別の Context を使う。
	connCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()

	outbox := make(chan string, protocol.MaxEchoInFlight)
	inbox := make(chan []byte)
	errs := make(chan error, 3)
	go func() { errs <- send(connCtx, conn, outbox) }()
	go func() { errs <- receive(connCtx, conn, inbox) }()
	go func() { errs <- heartbeat(connCtx, conn) }()

	pending := 0 // 返信待ちの数
	eof := false
	for !eof || pending > 0 {
		input := lines
		if eof || pending == protocol.MaxEchoInFlight {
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
			outbox <- line // 容量が protocol.MaxEchoInFlight なのでブロックしない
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
