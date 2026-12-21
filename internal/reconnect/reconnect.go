package reconnect

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/coder/websocket"
)

type Config struct {
	DialTimeout time.Duration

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
			// 接続直後の失敗が続く間も待ち時間を延ばすため、接続しただけでは戻さない。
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
