package stompclient

import (
	"sync"
	"time"

	"github.com/go-stomp/stomp/v3"
)

type keyState int

const (
	keyNew keyState = iota
	keyRunning
	keySucceeded
)

type dedup struct {
	ttl       time.Duration
	mu        sync.Mutex
	running   map[string][]*stomp.Message // 値は処理中に届いた重複
	succeeded map[string]struct{}
}

func newDedup(ttl time.Duration) *dedup {
	return &dedup{ttl: ttl, running: map[string][]*stomp.Message{}, succeeded: map[string]struct{}{}}
}

// keyNew を返したら、処理後に end を呼ぶ。keyRunning なら msg を預かり、end が返す。
func (d *dedup) begin(key string, msg *stomp.Message) keyState {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.succeeded[key]; ok {
		return keySucceeded
	}
	if held, ok := d.running[key]; ok {
		d.running[key] = append(held, msg)
		return keyRunning
	}
	d.running[key] = nil
	return keyNew
}

func (d *dedup) end(key string, succeeded bool) []*stomp.Message {
	d.mu.Lock()
	defer d.mu.Unlock()
	held := d.running[key]
	delete(d.running, key)
	if succeeded {
		d.succeeded[key] = struct{}{}
		time.AfterFunc(d.ttl, func() {
			d.mu.Lock()
			defer d.mu.Unlock()
			delete(d.succeeded, key)
		})
	}
	return held
}
