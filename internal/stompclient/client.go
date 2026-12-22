package stompclient

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"time"

	"ws-test/internal/protocol"
	"ws-test/internal/reconnect"

	"github.com/coder/websocket"
	"github.com/go-stomp/stomp/v3"
)

type Handler[T any] struct {
	Decode  func(*stomp.Message) (T, error)
	Key     func(T) string // 処理に成功したキーは DedupTTL の間、再処理を省く。nil なら重複を判定しない。
	Process func(T) error
}

type Client[T any] struct {
	url         string
	destination string
	handler     Handler[T]
	cfg         Config
	dedup       *dedup
}

func New[T any](url, destination string, handler Handler[T], cfg Config) (*Client[T], error) {
	if handler.Decode == nil || handler.Process == nil {
		return nil, errors.New("stompclient: Decode and Process are required")
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("stompclient: invalid config: %w", err)
	}
	return &Client[T]{url: url, destination: destination, handler: handler, cfg: cfg, dedup: newDedup(cfg.DedupTTL)}, nil
}

func (c *Client[T]) Run(ctx context.Context) {
	q := c.startWorkers(ctx)
	reconnect.Run(ctx, c.url, c.cfg.Reconnect, func(ws *websocket.Conn) error {
		return c.receive(ctx, ws, q)
	}, protocol.STOMPSubprotocol)
	<-q.done
}

func (c *Client[T]) receive(ctx context.Context, ws *websocket.Conn, q *workQueue) error {
	defer ws.CloseNow()

	// キャンセル後も処理中のメッセージの ack を送って正常に切断できるよう、通信に ctx は使わない。
	connCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()

	conn, err := c.connect(ctx, websocket.NetConn(connCtx, ws, websocket.MessageText))
	if err != nil {
		return err
	}
	defer conn.MustDisconnect()

	sub, err := conn.Subscribe(c.destination, stomp.AckClientIndividual)
	if err != nil {
		return err
	}
	// 受信を止めると go-stomp の送信も止まるため、破棄分の NACK は別に送る。
	nacks := make(chan *stomp.Message)
	go sendNacks(connCtx, conn, nacks)
	var pending []*stomp.Message
	for {
		var next *stomp.Message
		var send chan<- *stomp.Message // 送るものがなければ nil のままにして選ばれないようにする
		if len(pending) > 0 {
			next, send = pending[0], nacks
		}
		select {
		case <-q.done:
			return disconnect(conn, sub)
		case msg, ok := <-sub.C:
			if !ok {
				return errors.New("subscription closed")
			}
			if msg.Err != nil {
				return msg.Err
			}
			if !q.enqueue(msg) {
				log.Print("queue is full; message dropped")
				pending = append(pending, msg)
			}
		case send <- next:
			pending = pending[1:]
		}
	}
}

func sendNacks(ctx context.Context, conn *stomp.Conn, nacks <-chan *stomp.Message) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-nacks:
			// 送信キューが埋まると go-stomp は切断も時間切れまで待たせる。
			for ctx.Err() == nil && conn.Stats().CurrentWriteChanSize > 0 {
				time.Sleep(time.Millisecond)
			}
			if ctx.Err() != nil {
				return
			}
			respond(msg, false)
		}
	}
}

// go-stomp は書き込み中に読み取りタイムアウトを検出できない。
type writeTimeoutConn struct {
	net.Conn
	timeout time.Duration
}

func (c writeTimeoutConn) Write(p []byte) (int, error) {
	if err := c.SetWriteDeadline(time.Now().Add(c.timeout)); err != nil {
		return 0, err
	}
	// 残しておくと、期限が次の書き込みと重なったときに正常な接続が切れる。
	defer c.SetWriteDeadline(time.Time{})
	return c.Conn.Write(p)
}

func (c *Client[T]) connect(ctx context.Context, conn net.Conn) (*stomp.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.ConnectTimeout)
	defer cancel()
	opts := append([]func(*stomp.Conn) error{
		stomp.ConnOpt.AcceptVersion(stomp.V12),
		stomp.ConnOpt.HeartBeat(c.cfg.HeartBeatInterval, c.cfg.ReadTimeout),
		// ライブラリの既定では、送信が5秒早まり、受信を5秒長く待つ。
		stomp.ConnOpt.HeartBeatError(0),
		stomp.ConnOpt.HeartBeatGracePeriodMultiplier(1.5),
		stomp.ConnOpt.DisconnectReceiptTimeout(c.cfg.DisconnectTimeout),
	}, c.cfg.ConnOpts...)
	return stomp.ConnectWithContext(ctx, writeTimeoutConn{conn, c.cfg.WriteTimeout}, opts...)
}

func disconnect(conn *stomp.Conn, sub *stomp.Subscription) error {
	// 受信を止めると切断の応答も受け取れないため、読み捨てる。
	go func() {
		for range sub.C {
		}
	}()
	return conn.Disconnect()
}
