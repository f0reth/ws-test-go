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

type Config struct {
	Reconnect reconnect.Config

	Concurrency int
	QueueSize   int

	DedupKey func(*stomp.Message) (string, error)
	// 切断から再送までの時間より長くする。
	DedupTTL time.Duration

	ConnectTimeout time.Duration
	// 0 か、サーバーが求めなければ送らない。
	HeartBeatInterval time.Duration
	// 0 なら切断を検出しない。
	ReadTimeout       time.Duration
	DisconnectTimeout time.Duration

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

type Client struct {
	url         string
	destination string
	handle      func(*stomp.Message) error
	cfg         Config
	dedup       *dedup
}

func New(url, destination string, handle func(*stomp.Message) error, cfg Config) (*Client, error) {
	if handle == nil {
		return nil, errors.New("stompclient: handle is nil")
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("stompclient: invalid config: %w", err)
	}
	return &Client{url: url, destination: destination, handle: handle, cfg: cfg, dedup: newDedup(cfg.DedupTTL)}, nil
}

func (c *Client) Run(ctx context.Context) {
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

func (c *Client) dispatch(ctx context.Context, queue <-chan *stomp.Message, accepted <-chan struct{}) {
	var tasks sync.WaitGroup
	defer tasks.Wait()
	slots := make(chan struct{}, c.cfg.Concurrency)
	for {
		slots <- struct{}{}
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
				// ack は受信した接続でしか返せず、切れていれば失敗する。
				log.Printf("ack: %v", err)
			}
			<-accepted
			<-slots
		})
	}
}

func (c *Client) process(ctx context.Context, msg *stomp.Message) error {
	if c.cfg.DedupKey == nil {
		return c.handle(msg)
	}
	key, err := c.cfg.DedupKey(msg)
	if err != nil {
		return fmt.Errorf("dedup key: %w", err)
	}
	if key == "" { // 値のないメッセージ同士を重複とみなさない
		return errors.New("dedup key is empty")
	}
	if !c.dedup.begin(key) {
		log.Printf("duplicate message skipped: %q", key)
		return nil
	}
	if err := ctx.Err(); err != nil { // begin で待つ間にキャンセルされた場合
		c.dedup.end(key, false)
		return err
	}
	err = c.handle(msg)
	c.dedup.end(key, err == nil)
	return err
}

// accepted が一杯なら、待たずに破棄する。受信を止めると切断を検知できないため。
func (c *Client) receive(ctx context.Context, ws *websocket.Conn, queue chan<- *stomp.Message, accepted chan<- struct{}, done <-chan struct{}) error {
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
		// ライブラリの既定では、送信が5秒早まり、受信を5秒長く待つ。
		stomp.ConnOpt.HeartBeatError(0),
		stomp.ConnOpt.HeartBeatGracePeriodMultiplier(1.5),
		stomp.ConnOpt.DisconnectReceiptTimeout(c.cfg.DisconnectTimeout),
	}, c.cfg.ConnOpts...)
	return stomp.ConnectWithContext(ctx, conn, opts...)
}

func disconnect(conn *stomp.Conn, sub *stomp.Subscription) error {
	// 受信を止めると切断の応答も受け取れないため、読み捨てる。
	go func() {
		for range sub.C {
		}
	}()
	return conn.Disconnect()
}
