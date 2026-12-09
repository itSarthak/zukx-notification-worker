package outbox

import (
	"context"
	"testing"
	"time"

	"github.com/zukx/notification-worker/internal/broadcast"
)

func TestRetryScheduleIsTwoTenAndFortyFiveSecondsThenFails(t *testing.T) {
	policy := Policy{Delays: DefaultDelays, JitterFraction: 0.25, Rand: func() float64 { return 0 }}
	want := []time.Duration{2 * time.Second, 10 * time.Second, 45 * time.Second}
	for i, expected := range want {
		delay, final := policy.Next(i+1, 0)
		if final || delay != expected {
			t.Errorf("failure %d: got %s final=%v, want %s", i+1, delay, final, expected)
		}
	}
	if _, final := policy.Next(4, 0); !final {
		t.Errorf("the fourth failure must be final")
	}
}

func TestJitterOnlyLengthensTheDelayWithinABound(t *testing.T) {
	policy := Policy{Delays: DefaultDelays, JitterFraction: 0.25, Rand: func() float64 { return 0.999999 }}
	delay, _ := policy.Next(2, 0)
	if delay <= 10*time.Second || delay > 12500*time.Millisecond {
		t.Errorf("jittered delay %s outside (10s, 12.5s]", delay)
	}
}

func TestRetryAfterIsHonoredWhenLongerButBounded(t *testing.T) {
	policy := Policy{Delays: DefaultDelays, JitterFraction: 0, Rand: func() float64 { return 0 }}
	if delay, _ := policy.Next(1, 30*time.Second); delay != 30*time.Second {
		t.Errorf("Retry-After of 30s should win over 2s, got %s", delay)
	}
	if delay, _ := policy.Next(3, time.Second); delay != 45*time.Second {
		t.Errorf("a shorter Retry-After never shortens the schedule, got %s", delay)
	}
	if delay, _ := policy.Next(1, time.Hour); delay != MaxRetryAfter {
		t.Errorf("Retry-After is capped at %s, got %s", MaxRetryAfter, delay)
	}
}

type failing struct {
	calls int
	err   error
}

func (f *failing) Send(context.Context, broadcast.Message) error {
	f.calls++
	return f.err
}

func TestAFailingBroadcastRetriesThenEndsAsFailed(t *testing.T) {
	db := openTestDB(t)
	seed := db.seedNotification(t, seedOptions{})
	sender := &failing{err: &broadcast.SendError{Status: 503, Code: "http_503"}}
	worker := db.worker(sender)

	for attempt := 1; attempt <= 4; attempt++ {
		db.makeDue(t, seed.NotificationID)
		if _, err := worker.RunOnce(context.Background()); err != nil {
			t.Fatalf("run %d: %v", attempt, err)
		}
		state := db.outbox(t, seed.NotificationID)
		if attempt < 4 {
			if state.State != 1 || state.Attempts != attempt {
				t.Fatalf("after failure %d: state=%d attempts=%d", attempt, state.State, state.Attempts)
			}
			if state.LeaseToken != nil {
				t.Errorf("the lease must be released after a failure")
			}
			minimum := []time.Duration{2 * time.Second, 10 * time.Second, 45 * time.Second}[attempt-1]
			if state.NextIn < minimum-time.Second || state.NextIn > minimum*5/4+time.Second {
				t.Errorf("failure %d scheduled %s ahead, want about %s", attempt, state.NextIn, minimum)
			}
			if state.LastError != "http_503" {
				t.Errorf("last_error_code = %q", state.LastError)
			}
		} else if state.State != 4 || state.Attempts != 4 {
			t.Fatalf("after the third retry: state=%d attempts=%d, want failed", state.State, state.Attempts)
		}
	}
	if sender.calls != 4 {
		t.Errorf("expected 4 sends (initial + 3 retries), got %d", sender.calls)
	}
}

func TestRetryAfterFromTheProviderPushesTheNextAttemptOut(t *testing.T) {
	db := openTestDB(t)
	seed := db.seedNotification(t, seedOptions{})
	sender := &failing{err: &broadcast.SendError{Status: 429, Code: "http_429", RetryAfter: 30 * time.Second}}
	if _, err := db.worker(sender).RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	state := db.outbox(t, seed.NotificationID)
	if state.NextIn < 28*time.Second {
		t.Errorf("Retry-After was ignored: next attempt in %s", state.NextIn)
	}
}
