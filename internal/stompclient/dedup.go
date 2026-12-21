package stompclient

import (
	"sync"
	"time"
)

// dedup は処理中のキーと、処理に成功してから ttl が経つまでのキーを覚える。
type dedup struct {
	ttl   time.Duration
	mu    sync.Mutex
	ended *sync.Cond      // どれかの処理が終わると通知される
	done  map[string]bool // 処理に成功したら true、処理中は false
}

func newDedup(ttl time.Duration) *dedup {
	d := &dedup{ttl: ttl, done: map[string]bool{}}
	d.ended = sync.NewCond(&d.mu)
	return d
}

// begin は key を処理すべきなら true、処理済みなら false を返す。処理中なら終わるまで待ち、失敗していれば true を返す。
// true を返したら、処理の後に end を呼ぶ。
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

// end は処理の結果を記録する。失敗した key はすぐに忘れ、次に届いたときに処理させる。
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
