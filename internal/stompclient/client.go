// Package stompclient は、WebSocket 上の STOMP 1.2 で1つの宛先を購読し、
// 受信したメッセージを並列に処理するクライアントを提供する。切断されると自動で再接続する。
//
//	cfg := stompclient.DefaultConfig()
//	cfg.Concurrency = 16
//	client := stompclient.New("ws://localhost:8080/stomp", "/topic/time", handle, cfg)
//	client.Run(ctx)
package stompclient

import (
	"context"
	"log"
	"net"
	"sync"
	"time"

	"ws-test/internal/protocol"
	"ws-test/internal/reconnect"

	"github.com/coder/websocket"
	"github.com/go-stomp/stomp/v3"
)

// Config はクライアントの設定。DefaultConfig の戻り値を元に、必要な項目だけ変更して使う。
type Config struct {
	Reconnect reconnect.Config

	Concurrency int // 同時処理数（処理用の goroutine の数）。1以上
	QueueSize   int // 処理待ちの上限。超えた分は破棄する

	ConnectTimeout time.Duration // STOMP の接続確立の上限
	// サーバーからの heart-beat もデータもこの時間（+ライブラリの猶予5秒）届かなければ切断とみなす。
	ReadTimeout       time.Duration
	DisconnectTimeout time.Duration // 切断の応答を待つ上限

	// ConnOpts は stomp.ConnOpt.Login や Host など、STOMP 接続の追加オプション。
	ConnOpts []func(*stomp.Conn) error
}

func DefaultConfig() Config {
	return Config{
		Reconnect:         reconnect.DefaultConfig(),
		Concurrency:       8,
		QueueSize:         256,
		ConnectTimeout:    10 * time.Second,
		ReadTimeout:       10 * time.Second,
		DisconnectTimeout: 5 * time.Second,
	}
}

// Client は1つの宛先を購読する。New で作る。
type Client struct {
	url         string
	destination string
	handle      func(*stomp.Message)
	cfg         Config
}

// New は url に接続して destination を購読するクライアントを作る。接続は Run で始まる。
// handle は最大 cfg.Concurrency 件が同時に呼ばれ、切断や終了の操作があっても中断されない。
func New(url, destination string, handle func(*stomp.Message), cfg Config) *Client {
	return &Client{url: url, destination: destination, handle: handle, cfg: cfg}
}

// Run は ctx がキャンセルされるまで受信し、処理中のメッセージの完了を待ってから戻る。
// 処理は接続が切れても続く。処理待ちのメッセージは ctx がキャンセルされると破棄する。
func (c *Client) Run(ctx context.Context) {
	// 受け付けたメッセージ（処理中と処理待ち）の数だけ埋まる。queue も同じ容量なので、受け付けたものは必ず入る。
	accepted := make(chan struct{}, c.cfg.Concurrency+c.cfg.QueueSize)
	queue := make(chan *stomp.Message, cap(accepted))
	var dispatcher sync.WaitGroup
	dispatcher.Go(func() { c.dispatch(ctx, queue, accepted) })
	reconnect.Run(ctx, c.url, c.cfg.Reconnect, func(ws *websocket.Conn) error {
		return c.receive(ctx, ws, queue, accepted)
	}, protocol.STOMPSubprotocol)
	close(queue)
	log.Print("waiting for running tasks")
	dispatcher.Wait()
}

// dispatch は queue のメッセージ1件ごとに goroutine を起動して処理し、すべての完了を待ってから戻る。
// 同時に動く goroutine は cfg.Concurrency 個まで。
func (c *Client) dispatch(ctx context.Context, queue <-chan *stomp.Message, accepted <-chan struct{}) {
	var tasks sync.WaitGroup
	defer tasks.Wait()
	slots := make(chan struct{}, c.cfg.Concurrency)
	for {
		slots <- struct{}{} // 空きができてから取り出す
		msg, ok := <-queue
		if !ok || ctx.Err() != nil {
			return
		}
		tasks.Go(func() {
			c.handle(msg)
			<-accepted
			<-slots
		})
	}
}

// receive は destination を購読し、受信したメッセージを queue に入れる。
// accepted が一杯なら破棄する。受信を止めて待つと、その間の切断を検知できないため。
func (c *Client) receive(ctx context.Context, ws *websocket.Conn, queue chan<- *stomp.Message, accepted chan<- struct{}) error {
	defer ws.CloseNow()

	// 通信中に ctx がキャンセルされると正常に切断できないので、通信には別の Context を使う。
	connCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()

	conn, err := c.connect(ctx, websocket.NetConn(connCtx, ws, websocket.MessageText))
	if err != nil {
		return err
	}
	defer conn.MustDisconnect()

	sub, err := conn.Subscribe(c.destination, stomp.AckAuto)
	if err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return disconnect(conn, sub)
		case msg := <-sub.C:
			if msg.Err != nil {
				return msg.Err
			}
			select {
			case accepted <- struct{}{}:
				queue <- msg
			default:
				log.Print("queue is full; message dropped")
			}
		}
	}
}

func (c *Client) connect(ctx context.Context, conn net.Conn) (*stomp.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.ConnectTimeout)
	defer cancel()
	opts := append([]func(*stomp.Conn) error{
		stomp.ConnOpt.AcceptVersion(stomp.V12),
		stomp.ConnOpt.HeartBeat(0, c.cfg.ReadTimeout),
		stomp.ConnOpt.DisconnectReceiptTimeout(c.cfg.DisconnectTimeout),
	}, c.cfg.ConnOpts...)
	return stomp.ConnectWithContext(ctx, conn, opts...)
}

func disconnect(conn *stomp.Conn, sub *stomp.Subscription) error {
	// 受信を止めると切断の応答も受け取れないので、届いたメッセージは読み捨てる。
	go func() {
		for range sub.C {
		}
	}()
	return conn.Disconnect()
}
