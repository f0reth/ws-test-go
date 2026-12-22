package reconnect

import (
	"context"
	"log"
	"time"

	"github.com/coder/websocket"
)

const (
	DialTimeout = 10 * time.Second
	MinBackoff  = 500 * time.Millisecond
	MaxBackoff  = 30 * time.Second
)

func Run(ctx context.Context, url string, session func(*websocket.Conn) error, subprotocols ...string) {
	backoff := MinBackoff
	for {
		conn, err := dial(ctx, url, subprotocols)
		if err == nil {
			log.Print("connected")
			start := time.Now()
			err = session(conn)
			if err == nil {
				return
			}
			// 接続直後の失敗が続く間も待ち時間を延ばすため、接続しただけでは戻さない。
			if time.Since(start) >= MaxBackoff {
				backoff = MinBackoff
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
		backoff = min(backoff*2, MaxBackoff)
	}
}

func dial(ctx context.Context, url string, subprotocols []string) (*websocket.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, DialTimeout)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{Subprotocols: subprotocols})
	return conn, err
}
