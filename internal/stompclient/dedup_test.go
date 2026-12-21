package stompclient

import (
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-stomp/stomp/v3"
)

func TestDedupSkipsOnlySucceededKeys(t *testing.T) {
	d := newDedup(time.Minute)
	for _, succeeded := range []bool{false, true} {
		if got := d.begin("a", nil); got != keyNew {
			t.Fatalf("got %v for a key that has not succeeded, want keyNew", got)
		}
		d.end("a", succeeded)
	}
	if got := d.begin("a", nil); got != keySucceeded {
		t.Errorf("got %v for a succeeded key, want keySucceeded", got)
	}
	if got := d.begin("b", nil); got != keyNew {
		t.Errorf("got %v for another key, want keyNew", got)
	}
}

func TestDedupHoldsDuplicatesOfRunningKey(t *testing.T) {
	for _, succeeded := range []bool{false, true} {
		d := newDedup(time.Minute)
		d.begin("a", &stomp.Message{})
		dups := []*stomp.Message{{}, {}}
		for _, msg := range dups {
			if got := d.begin("a", msg); got != keyRunning {
				t.Fatalf("got %v for a running key, want keyRunning", got)
			}
		}
		if got := d.end("a", succeeded); !slices.Equal(got, dups) {
			t.Errorf("succeeded %v: got %v, want %v", succeeded, got, dups)
		}
	}
}

func TestDedupForgetsSucceededKeyAfterTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDedup(time.Minute)
		d.begin("a", nil)
		time.Sleep(time.Hour)
		if got := d.begin("a", nil); got != keyRunning {
			t.Fatal("forgot the running key")
		}
		d.end("a", true)
		time.Sleep(time.Minute - 1)
		if got := d.begin("a", nil); got != keySucceeded {
			t.Error("forgot the key before the TTL")
		}
		time.Sleep(1 * time.Nanosecond)
		synctest.Wait()
		if len(d.succeeded) != 0 {
			t.Error("did not forget the key after the TTL")
		}
	})
}
