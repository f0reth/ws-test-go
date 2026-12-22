package stompclient

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/go-stomp/stomp/v3"
)

// ctx がキャンセルされ、処理中のものが終わったら返る。
func (c *Client[T]) work(ctx context.Context, queue <-chan *stomp.Message) {
	var workers sync.WaitGroup
	for range c.cfg.Concurrency {
		workers.Go(func() {
			for {
				select {
				case <-ctx.Done():
					return
				case msg := <-queue:
					if ctx.Err() != nil {
						return
					}
					err := c.process(msg)
					if err != nil {
						log.Printf("process: %v", err)
					}
					respond(msg, err == nil)
				}
			}
		})
	}
	<-ctx.Done()
	log.Print("waiting for running tasks")
	workers.Wait()
}

func (c *Client[T]) process(msg *stomp.Message) error {
	data, err := c.handler.Decode(msg)
	if err != nil {
		return fmt.Errorf("decode: %w", err)
	}
	if c.handler.Key == nil {
		return c.handler.Process(data)
	}
	key := c.handler.Key(data)
	if key == "" { // 値のないメッセージ同士を重複とみなさない
		return errors.New("dedup key is empty")
	}
	succeeded, seen := c.succeeded.LoadOrStore(key, false)
	if succeeded == true {
		log.Printf("duplicate message skipped: %q", key)
		return nil
	}
	if seen {
		return fmt.Errorf("duplicate of running message: %q", key)
	}
	if err := c.handler.Process(data); err != nil {
		c.succeeded.Delete(key)
		return err
	}
	c.succeeded.Store(key, true)
	time.AfterFunc(c.cfg.DedupTTL, func() { c.succeeded.Delete(key) })
	return nil
}

// 応答は受信した接続でのみ返せる。
func respond(msg *stomp.Message, succeeded bool) {
	send := msg.Conn.Nack
	if succeeded {
		send = msg.Conn.Ack
	}
	if err := send(msg); err != nil {
		log.Printf("respond (succeeded: %v): %v", succeeded, err)
	}
}
