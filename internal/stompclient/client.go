package stompclient

import (
	"context"
	"errors"
	"log"
	"net"
	"sync"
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
	succeeded   sync.Map // キーごとの bool。false なら処理中
}

func New[T any](url, destination string, handler Handler[T], cfg Config) *Client[T] {
	return &Client[T]{url: url, destination: destination, handler: handler, cfg: cfg}
}

func (c *Client[T]) Run(ctx context.Context) {
	// 再接続しても処理中・待機中のメッセージを保持する。
	queue := make(chan *stomp.Message, c.cfg.QueueSize)
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.work(ctx, queue)
	}()
	reconnect.Run(ctx, c.url, func(ws *websocket.Conn) error {
		return c.receive(ctx, ws, queue, done)
	}, protocol.STOMPSubprotocol)
	<-done
}

func (c *Client[T]) receive(ctx context.Context, ws *websocket.Conn, queue chan<- *stomp.Message, done <-chan struct{}) error {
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
	for {
		select {
		case <-done:
			return disconnect(conn, sub)
		case msg, ok := <-sub.C:
			if !ok {
				return errors.New("subscription closed")
			}
			if msg.Err != nil {
				return msg.Err
			}
			// 受信を止めると切断を検知できないため、キューが空くのを待たない。
			select {
			case queue <- msg:
			default:
				log.Print("queue is full; message dropped")
				respond(msg, false)
			}
		}
	}
}

// go-stomp は書き込み中に読み取りタイムアウトを検出できない。
type writeTimeoutConn struct{ net.Conn }

func (c writeTimeoutConn) Write(p []byte) (int, error) {
	if err := c.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil {
		return 0, err
	}
	n, err := c.Conn.Write(p)
	if err != nil {
		return n, err
	}
	// 残しておくと、期限が次の書き込みと重なったときに正常な接続が切れる。
	return n, c.SetWriteDeadline(time.Time{})
}

func (c *Client[T]) connect(ctx context.Context, conn net.Conn) (*stomp.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	opts := append([]func(*stomp.Conn) error{
		stomp.ConnOpt.AcceptVersion(stomp.V12),
		stomp.ConnOpt.HeartBeat(heartBeatInterval, readTimeout),
		// ライブラリの既定では、送信が5秒早まり、受信を5秒長く待つ。
		stomp.ConnOpt.HeartBeatError(0),
		stomp.ConnOpt.HeartBeatGracePeriodMultiplier(1.5),
		stomp.ConnOpt.DisconnectReceiptTimeout(disconnectTimeout),
		// 送信待ちのフレーム数。破棄が続いて埋まると、NACK が受信を止め、受信が止まると送信も進まない。
		stomp.ConnOpt.WriteChannelCapacity(1024),
	}, c.cfg.ConnOpts...)
	return stomp.ConnectWithContext(ctx, writeTimeoutConn{conn}, opts...)
}

func disconnect(conn *stomp.Conn, sub *stomp.Subscription) error {
	// 受信を止めると切断の応答も受け取れないため、読み捨てる。
	go func() {
		for range sub.C {
		}
	}()
	return conn.Disconnect()
}
