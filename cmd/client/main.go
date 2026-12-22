package main

import (
	"bufio"
	"context"
	"encoding/json"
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

	pingInterval = 10 * time.Second
	pingTimeout  = 10 * time.Second
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	context.AfterFunc(ctx, stop) // 2回目のシグナルで即終了させる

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
		client, err := stompclient.New(serverURL+"/stomp", protocol.TimeTopic, stompclient.Handler[protocol.TimeMessage]{
			Decode:  decode,
			Key:     func(m protocol.TimeMessage) string { return m.ID },
			Process: process,
		}, stompclient.DefaultConfig())
		if err != nil {
			log.Fatal(err)
		}
		client.Run(ctx)
	default:
		log.Fatal("usage: client echo|time|stomp")
	}
}

func decode(msg *stomp.Message) (protocol.TimeMessage, error) {
	var m protocol.TimeMessage
	err := json.Unmarshal(msg.Body, &m)
	return m, err
}

// 時間のかかる処理はここに書く。
func process(m protocol.TimeMessage) error {
	_, err := fmt.Println(m.ID, m.Time)
	return err
}

func runEcho(ctx context.Context, url string, in io.Reader, out io.Writer) {
	lines := make(chan string)
	// 未送信の行がなくなったら再接続をやめる。返信は待つため、communicate には ctx を渡す。
	inputCtx, endInput := context.WithCancel(ctx)
	defer endInput()
	go func() {
		defer close(lines)
		defer endInput()
		if err := readLines(inputCtx, in, lines); err != nil {
			log.Printf("read input: %v", err)
		}
	}()
	reconnect.Run(inputCtx, url, reconnect.DefaultConfig(), func(conn *websocket.Conn) error {
		return communicate(ctx, conn, lines, out)
	})
}

func runTime(ctx context.Context, url string, out io.Writer) {
	reconnect.Run(ctx, url, reconnect.DefaultConfig(), func(conn *websocket.Conn) error {
		return communicate(ctx, conn, nil, out)
	})
}

func readLines(ctx context.Context, r io.Reader, lines chan<- string) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(nil, protocol.MaxEchoBytes+len("\r\n")) // 改行もバッファに入る
	for scanner.Scan() {
		line := scanner.Text()
		if len(line) > protocol.MaxEchoBytes {
			return bufio.ErrTooLong
		}
		select {
		case lines <- line:
		case <-ctx.Done():
			return nil
		}
	}
	return scanner.Err()
}

func communicate(ctx context.Context, conn *websocket.Conn, lines <-chan string, out io.Writer) error {
	defer conn.CloseNow()
	conn.SetReadLimit(protocol.MaxEchoBytes)

	// ctx を使うと、キャンセル時に正常に切断できない。
	connCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()

	outbox := make(chan string, protocol.MaxEchoInFlight)
	inbox := make(chan []byte)
	errs := make(chan error, 3)
	go func() { errs <- send(connCtx, conn, outbox) }()
	go func() { errs <- receive(connCtx, conn, inbox) }()
	go func() { errs <- heartbeat(connCtx, conn) }()

	pending := 0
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
			outbox <- line
		case msg := <-inbox:
			if _, err := fmt.Fprintf(out, "%s\n", msg); err != nil {
				log.Printf("write output: %v", err)
				return nil
			}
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
