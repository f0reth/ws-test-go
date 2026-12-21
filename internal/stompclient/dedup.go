package stompclient

import (
	"sync"
	"time"
)

type dedup struct {
	ttl   time.Duration
	mu    sync.Mutex
	ended *sync.Cond
	done  map[string]bool
}

func newDedup(ttl time.Duration) *dedup {
	d := &dedup{ttl: ttl, done: map[string]bool{}}
	d.ended = sync.NewCond(&d.mu)
	return d
}

// true を返したら、処理後に end を呼ぶ。
func (d *dedup) begin(key string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for {
		done, ok := d.done[key]
		if done {
			return false
		}
		if !ok {
			d.done[key] = false
			return true
		}
		d.ended.Wait()
	}
}

func (d *dedup) end(key string, succeeded bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ended.Broadcast()
	if !succeeded {
		delete(d.done, key)
		return
	}
	d.done[key] = true
	time.AfterFunc(d.ttl, func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		delete(d.done, key)
	})
}
