package stompclient

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"

	"github.com/go-stomp/stomp/v3"
)

// 再接続しても処理中・待機中のメッセージを保持する。
type workQueue struct {
	messages chan *stomp.Message
	accepted chan struct{}
	done     chan struct{}
}

func (c *Client) startWorkers(ctx context.Context) *workQueue {
	limit := c.cfg.Concurrency + c.cfg.QueueSize
	q := &workQueue{
		messages: make(chan *stomp.Message, limit),
		accepted: make(chan struct{}, limit),
		done:     make(chan struct{}),
	}
	var workers sync.WaitGroup
	for range c.cfg.Concurrency {
		workers.Go(func() { c.work(ctx, q) })
	}
	go func() {
		<-ctx.Done()
		log.Print("waiting for running tasks")
		workers.Wait()
		close(q.done)
	}()
	return q
}

// 受信を止めると切断を検知できないため、処理中と待機中の合計が上限なら待たない。
func (q *workQueue) enqueue(msg *stomp.Message) bool {
	select {
	case q.accepted <- struct{}{}:
		q.messages <- msg
		return true
	default:
		return false
	}
}

func (c *Client) work(ctx context.Context, q *workQueue) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-q.messages:
			if ctx.Err() != nil {
				return
			}
			settled, err := c.process(msg)
			if err != nil {
				log.Printf("process: %v", err)
			}
			for _, msg := range settled {
				respond(msg, err == nil)
				<-q.accepted
			}
		}
	}
}

// 結果が決まったメッセージを返す。処理中のものと重複していれば、その処理が終わったときに一緒に返す。
func (c *Client) process(msg *stomp.Message) ([]*stomp.Message, error) {
	settled := []*stomp.Message{msg}
	if c.cfg.DedupKey == nil {
		return settled, c.handle(msg)
	}
	key, err := c.cfg.DedupKey(msg)
	if err != nil {
		return settled, fmt.Errorf("dedup key: %w", err)
	}
	if key == "" { // 値のないメッセージ同士を重複とみなさない
		return settled, errors.New("dedup key is empty")
	}
	switch c.dedup.begin(key, msg) {
	case keyRunning:
		log.Printf("duplicate of running message held: %q", key)
		return nil, nil
	case keySucceeded:
		log.Printf("duplicate message skipped: %q", key)
		return settled, nil
	}
	err = c.handle(msg)
	return append(settled, c.dedup.end(key, err == nil)...), err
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
