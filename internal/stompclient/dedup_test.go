package stompclient

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestDedupSkipsOnlySucceededKeys(t *testing.T) {
	d := newDedup(time.Minute)
	for _, succeeded := range []bool{false, true} {
		if !d.begin("a") {
			t.Fatal("skipped a key that has not succeeded")
		}
		d.end("a", succeeded)
	}
	if d.begin("a") {
		t.Error("did not skip a succeeded key")
	}
	if !d.begin("b") {
		t.Error("skipped another key")
	}
}

func TestDedupWaitsForRunningKey(t *testing.T) {
	for _, succeeded := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			d := newDedup(time.Minute)
			d.begin("a")
			result := make(chan bool, 1)
			go func() { result <- d.begin("a") }()
			synctest.Wait()
			if len(result) > 0 {
				t.Fatal("did not wait")
			}
			d.end("a", succeeded)
			if got := <-result; got == succeeded {
				t.Errorf("succeeded %v: got %v, want %v", succeeded, got, !succeeded)
			}
		})
	}
}

// 処理に成功したキーは ttl が経つと忘れる。処理中のキーは、どれだけ時間がかかっても忘れない。
func TestDedupForgetsSucceededKeyAfterTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDedup(time.Minute)
		d.begin("a")
		time.Sleep(time.Hour)
		if len(d.done) != 1 {
			t.Fatal("forgot the running key")
		}
		d.end("a", true)
		time.Sleep(time.Minute - 1)
		if d.begin("a") {
			t.Error("forgot the key before the TTL")
		}
		time.Sleep(1 * time.Nanosecond)
		synctest.Wait()
		if len(d.done) != 0 {
			t.Error("did not forget the key after the TTL")
		}
	})
}
