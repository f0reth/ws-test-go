package stompclient

import (
	"errors"
	"time"

	"ws-test/internal/reconnect"

	"github.com/go-stomp/stomp/v3"
)

type Config struct {
	Reconnect reconnect.Config

	Concurrency int
	QueueSize   int

	DedupKey func(*stomp.Message) (string, error)
	// 処理成功から再送分の処理開始までの時間（キューの待ち時間を含む）より長くする。
	DedupTTL time.Duration

	ConnectTimeout time.Duration
	WriteTimeout   time.Duration // 1回の書き込みの上限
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
		WriteTimeout:      10 * time.Second,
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
	if c.WriteTimeout <= 0 {
		errs = append(errs, errors.New("WriteTimeout must be positive"))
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
