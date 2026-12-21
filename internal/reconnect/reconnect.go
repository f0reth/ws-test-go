// Package reconnect は、切断されると自動で再接続する WebSocket クライアントの接続処理を提供する。
package reconnect

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/coder/websocket"
)

// Config は接続の設定。DefaultConfig の戻り値を元に、必要な項目だけ変更して使う。
type Config struct {
	DialTimeout time.Duration

	// 再接続の待ち時間。失敗するたびに倍にし、接続が MaxBackoff 以上続いたら MinBackoff に戻す。
	MinBackoff time.Duration
	MaxBackoff time.Duration
}

func DefaultConfig() Config {
	return Config{
		DialTimeout: 10 * time.Second,
		MinBackoff:  500 * time.Millisecond,
		MaxBackoff:  30 * time.Second,
	}
}

// Validate は不正な値をすべてまとめたエラーを返す。なければ nil を返す。
func (c Config) Validate() error {
	var errs []error
	if c.DialTimeout <= 0 {
		errs = append(errs, errors.New("DialTimeout must be positive"))
	}
	if c.MinBackoff <= 0 {
		errs = append(errs, errors.New("MinBackoff must be positive"))
	}
	if c.MaxBackoff < c.MinBackoff {
		errs = append(errs, errors.New("MaxBackoff must not be less than MinBackoff"))
	}
	return errors.Join(errs...)
}

// Run は接続して session を実行する。session がエラーを返したら、ctx がキャンセルされるまで再接続を繰り返す。
func Run(ctx context.Context, url string, cfg Config, session func(*websocket.Conn) error, subprotocols ...string) {
	backoff := cfg.MinBackoff
	for {
		conn, err := dial(ctx, url, cfg.DialTimeout, subprotocols)
		if err == nil {
			log.Print("connected")
			start := time.Now()
			err = session(conn)
			if err == nil {
				return
			}
			// 接続直後の失敗が続く場合にも待ち時間を延ばすため、接続できただけでは戻さない。
			if time.Since(start) >= cfg.MaxBackoff {
				backoff = cfg.MinBackoff
			}
		}
		if ctx.Err() != nil {
			log.Print(err)
			return
		}

		log.Printf("%v; reconnecting in %v", err, backoff)
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return
		}
		backoff = min(backoff*2, cfg.MaxBackoff)
	}
}

func dial(ctx context.Context, url string, timeout time.Duration, subprotocols []string) (*websocket.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{Subprotocols: subprotocols})
	return conn, err
}
