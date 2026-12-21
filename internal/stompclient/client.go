// Package stompclient は、WebSocket 上の STOMP 1.2 で1つの宛先を購読し、
// 受信したメッセージを並列に処理するクライアントを提供する。処理に成功したメッセージには ack を返す。
// 切断されると自動で再接続する。
//
//	cfg := stompclient.DefaultConfig()
//	cfg.Concurrency = 16
//	client, err := stompclient.New("ws://localhost:8080/stomp", "/topic/time", handle, cfg)
//	if err != nil {
//		return err
//	}
//	client.Run(ctx)
package stompclient

import (
	"context"
	"errors"
	"fmt"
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
	QueueSize   int // 処理待ちの上限。超えた分は ack を返さずに破棄する

	// DedupKey はメッセージから一意な値を取り出す。同じ値のメッセージが再び届いたら、処理せずに ack だけを返す。
	// エラーか空文字列を返したメッセージは処理せず、ack も返さない。nil なら重複を確認しない。
	DedupKey func(*stomp.Message) (string, error)
	// 処理に成功した値を覚えておく時間。ack が届かずに切断されてから、再接続して再送されるまでの時間より長くする。
	DedupTTL time.Duration

	ConnectTimeout time.Duration // STOMP の接続確立の上限
	// 他に送るものがないとき、この間隔で heart-beat を送る。0 か、サーバーが求めなければ送らない。
	HeartBeatInterval time.Duration
	// サーバーからの heart-beat もデータもこの時間の1.5倍届かなければ切断とみなす。0 なら検出しない。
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
		DedupTTL:          10 * time.Minute,
		ConnectTimeout:    10 * time.Second,
		HeartBeatInterval: 10 * time.Second,
		ReadTimeout:       10 * time.Second,
		DisconnectTimeout: 5 * time.Second,
	}
}

// Validate は不正な値をすべてまとめたエラーを返す。なければ nil を返す。
func (c Config) Validate() error {
	errs := []error{c.Reconnect.Validate()}
	if c.Concurrency < 1 {
		errs = append(errs, errors.New("Concurrency must be at least 1"))
	}
	if c.QueueSize < 0 {
		errs = append(errs, errors.New("QueueSize must not be negative"))
	}
	if c.DedupTTL <= 0 {
		errs = append(errs, errors.New("DedupTTL must be positive"))
	}
	if c.ConnectTimeout <= 0 {
		errs = append(errs, errors.New("ConnectTimeout must be positive"))
	}
	if c.HeartBeatInterval < 0 {
		errs = append(errs, errors.New("HeartBeatInterval must not be negative"))
	}
	if c.ReadTimeout < 0 {
		errs = append(errs, errors.New("ReadTimeout must not be negative"))
	}
	if c.DisconnectTimeout <= 0 {
		errs = append(errs, errors.New("DisconnectTimeout must be positive"))
	}
	return errors.Join(errs...)
}

// Client は1つの宛先を購読する。New で作る。
type Client struct {
	url         string
	destination string
	handle      func(*stomp.Message) error
	cfg         Config
	dedup       *dedup
}

// New は url に接続して destination を購読するクライアントを作る。接続は Run で始まる。
// cfg に不正な値があればエラーを返す。
// handle は最大 cfg.Concurrency 件が同時に呼ばれ、切断や終了の操作があっても中断されない。
// handle がエラーを返したら、ログに出して ack を返さない。
func New(url, destination string, handle func(*stomp.Message) error, cfg Config) (*Client, error) {
	if handle == nil {
		return nil, errors.New("stompclient: handle is nil")
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("stompclient: invalid config: %w", err)
	}
	return &Client{url: url, destination: destination, handle: handle, cfg: cfg, dedup: newDedup(cfg.DedupTTL)}, nil
}

// Run は ctx がキャンセルされるまで受信し、処理中のメッセージの完了を待って ack を返してから切断する。
// 処理は接続が切れても続く。処理待ちのメッセージは ctx がキャンセルされると破棄する。
func (c *Client) Run(ctx context.Context) {
	// 受け付けたメッセージ（処理中と処理待ち）の数だけ埋まる。queue も同じ容量なので、受け付けたものは必ず入る。
	accepted := make(chan struct{}, c.cfg.Concurrency+c.cfg.QueueSize)
	queue := make(chan *stomp.Message, cap(accepted))
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.dispatch(ctx, queue, accepted)
	}()
	context.AfterFunc(ctx, func() { log.Print("waiting for running tasks") })
	reconnect.Run(ctx, c.url, c.cfg.Reconnect, func(ws *websocket.Conn) error {
		return c.receive(ctx, ws, queue, accepted, done)
	}, protocol.STOMPSubprotocol)
	<-done
}

// dispatch は queue のメッセージ1件ごとに goroutine を起動し、処理に成功したら ack を返す。
// ctx がキャンセルされたら新しい処理は始めず、処理中のものの完了を待ってから戻る。同時に動く goroutine は cfg.Concurrency 個まで。
func (c *Client) dispatch(ctx context.Context, queue <-chan *stomp.Message, accepted <-chan struct{}) {
	var tasks sync.WaitGroup
	defer tasks.Wait()
	slots := make(chan struct{}, c.cfg.Concurrency)
	for {
		slots <- struct{}{} // 空きができてから取り出す
		var msg *stomp.Message
		select {
		case msg = <-queue:
		case <-ctx.Done():
		}
		if ctx.Err() != nil {
			return
		}
		tasks.Go(func() {
			if err := c.process(ctx, msg); err != nil {
				log.Printf("process: %v", err)
			} else if err := msg.Conn.Ack(msg); err != nil {
				// 受信した接続が切れていれば失敗する。別の接続では ack を返せない。
				log.Printf("ack: %v", err)
			}
			<-accepted
			<-slots
		})
	}
}

// process は msg を処理する。同じ DedupKey のメッセージを処理済みなら、何もせずに nil を返す。
func (c *Client) process(ctx context.Context, msg *stomp.Message) error {
	if c.cfg.DedupKey == nil {
		return c.handle(msg)
	}
	key, err := c.cfg.DedupKey(msg)
	if err != nil {
		return fmt.Errorf("dedup key: %w", err)
	}
	if key == "" { // 値のないメッセージ同士を重複とみなして捨てないようにする
		return errors.New("dedup key is empty")
	}
	if !c.dedup.begin(key) {
		log.Printf("duplicate message skipped: %q", key)
		return nil
	}
	if err := ctx.Err(); err != nil { // begin で待っている間にキャンセルされたら、新しい処理は始めない
		c.dedup.end(key, false)
		return err
	}
	err = c.handle(msg)
	c.dedup.end(key, err == nil)
	return err
}

// receive は destination を購読し、受信したメッセージを queue に入れる。
// 処理中のメッセージの ack を送れるよう、ctx のキャンセルではなく、処理がすべて終わって done が閉じられたら切断する。
// accepted が一杯なら破棄する。受信を止めて待つと、その間の切断を検知できないため。
func (c *Client) receive(ctx context.Context, ws *websocket.Conn, queue chan<- *stomp.Message, accepted chan<- struct{}, done <-chan struct{}) error {
	defer ws.CloseNow()

	// 通信中に ctx がキャンセルされると ack の送信や正常な切断ができないので、通信には別の Context を使う。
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
		stomp.ConnOpt.HeartBeat(c.cfg.HeartBeatInterval, c.cfg.ReadTimeout),
		// ライブラリは既定で送信を5秒早め、受信を5秒長く待つ。送信は間隔どおりにし、受信にだけ猶予を持たせる。
		stomp.ConnOpt.HeartBeatError(0),
		stomp.ConnOpt.HeartBeatGracePeriodMultiplier(1.5),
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
