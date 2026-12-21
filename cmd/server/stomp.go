package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"ws-test/internal/protocol"

	"github.com/coder/websocket"
	"github.com/go-stomp/stomp/v3/frame"
)

var errStompDisconnect = errors.New("client sent DISCONNECT")

// stomp は STOMP 1.2 で、/topic/time の購読者に1秒ごとに現在時刻を配信する。
// クライアントからのデータ送信（SEND）は受け付けない。
func (s *server) stomp(ctx context.Context, conn *websocket.Conn) error {
	nc := websocket.NetConn(ctx, conn, websocket.MessageText)
	session := stompSession{conn: nc, writer: frame.NewWriter(nc)}

	frames := make(chan *frame.Frame)
	readErr := make(chan error, 1)
	go func() { readErr <- readFrames(ctx, frame.NewReader(nc), frames) }()

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.shutdown:
			return closeForShutdown(conn)
		case err := <-readErr:
			return err
		case f := <-frames:
			err := session.handle(f)
			if errors.Is(err, errStompDisconnect) {
				conn.Close(websocket.StatusNormalClosure, "")
				return err
			}
			if err != nil {
				session.write(frame.New(frame.ERROR, frame.Message, err.Error()))
				conn.Close(websocket.StatusPolicyViolation, "")
				return err
			}
		case now := <-ticker.C:
			if err := session.sendTime(now); err != nil {
				return err
			}
		}
	}
}

func readFrames(ctx context.Context, reader *frame.Reader, frames chan<- *frame.Frame) error {
	for {
		f, err := reader.Read()
		if err != nil {
			return err
		}
		if f == nil { // heart-beat
			continue
		}
		select {
		case frames <- f:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

type stompSession struct {
	conn      net.Conn
	writer    *frame.Writer
	connected bool
	sub       string // 購読 ID。1接続につき1つで、空なら未購読
	lastMsgID int
}

// write は1フレーム送信する。writeTimeout を過ぎると接続は切れる。f が nil なら heart-beat を送る。
func (s *stompSession) write(f *frame.Frame) error {
	s.conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	return s.writer.Write(f)
}

func (s *stompSession) handle(f *frame.Frame) error {
	if !s.connected {
		return s.connect(f)
	}

	switch f.Command {
	case frame.SUBSCRIBE:
		id := f.Header.Get(frame.Id)
		if id == "" {
			return errors.New("missing subscription id")
		}
		if s.sub != "" {
			return errors.New("only one subscription is allowed")
		}
		if dest := f.Header.Get(frame.Destination); dest != protocol.TimeTopic {
			return fmt.Errorf("unknown destination %q", dest)
		}
		s.sub = id
		return s.sendReceipt(f)
	case frame.UNSUBSCRIBE:
		if f.Header.Get(frame.Id) == s.sub {
			s.sub = ""
		}
		return s.sendReceipt(f)
	case frame.ACK: // 時刻は再送しないので、受け取るだけで記録しない
		return s.sendReceipt(f)
	case frame.DISCONNECT:
		if err := s.sendReceipt(f); err != nil {
			return err
		}
		return errStompDisconnect
	default:
		return fmt.Errorf("unsupported command %s", f.Command)
	}
}

func (s *stompSession) connect(f *frame.Frame) error {
	if f.Command != frame.CONNECT && f.Command != frame.STOMP {
		return fmt.Errorf("expected CONNECT, got %s", f.Command)
	}
	if !slices.Contains(strings.Split(f.Header.Get(frame.AcceptVersion), ","), "1.2") {
		return errors.New("only STOMP 1.2 is supported")
	}
	s.connected = true
	// sendTime が1秒ごとに必ず何かを送る。クライアントには10秒ごとの heart-beat を求める。
	return s.write(frame.New(frame.CONNECTED, frame.Version, "1.2", frame.HeartBeat, "1000,10000"))
}

func (s *stompSession) sendReceipt(f *frame.Frame) error {
	id, ok := f.Header.Contains(frame.Receipt)
	if !ok {
		return nil
	}
	return s.write(frame.New(frame.RECEIPT, frame.ReceiptId, id))
}

// sendTime は購読者に時刻を送る。購読がなければ代わりに heart-beat を送る。
func (s *stompSession) sendTime(now time.Time) error {
	if !s.connected {
		return nil
	}
	if s.sub == "" {
		return s.write(nil)
	}
	body := []byte(now.Format(time.RFC3339))
	s.lastMsgID++
	id := strconv.Itoa(s.lastMsgID)
	f := frame.New(frame.MESSAGE,
		frame.Destination, protocol.TimeTopic,
		frame.Subscription, s.sub,
		frame.MessageId, id,
		frame.Ack, id,
		frame.ContentType, "text/plain",
		frame.ContentLength, strconv.Itoa(len(body)))
	f.Body = body
	return s.write(f)
}
