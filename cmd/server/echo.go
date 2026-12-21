package main

import (
	"context"
	"errors"

	"ws-test/internal/protocol"

	"github.com/coder/websocket"
)

var errTooManyTasks = errors.New("too many concurrent messages")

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

	shutdown, input := s.shutdown, inbox
	for input != nil || running > 0 {
		select {
		case <-shutdown:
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
