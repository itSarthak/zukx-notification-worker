package outbox

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/zukx/notification-worker/internal/broadcast"
)

type outageSender struct {
	mu    sync.Mutex
	calls int
}

func (f *outageSender) Send(context.Context, broadcast.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return &broadcast.SendError{Code: "timeout"}
}

func TestAnOutageStopsTheBatchAndReleasesUntriedRowsWithoutCountingAnAttempt(t *testing.T) {
	db := openTestDB(t)
	var ids []string
	for i := 0; i < 6; i++ {
		ids = append(ids, db.seedNotification(t, seedOptions{}).NotificationID)
	}
	sender := &outageSender{}
	beats := 0
	worker := db.worker(sender)
	worker.Batch = 6
	worker.MaxFailures = 3
	worker.Beat = func() { beats++ }

	handled, err := worker.RunOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if sender.calls != 3 || handled != 3 {
		t.Fatalf("the batch should stop after three failures in a row: calls=%d handled=%d", sender.calls, handled)
	}
	if beats != 3 {
		t.Errorf("progress is reported once per item, got %d", beats)
	}

	tried, untried := 0, 0
	for _, id := range ids {
		state := db.outbox(t, id)
		switch {
		case state.Attempts == 1:
			tried++
		case state.Attempts == 0 && state.State == 1 && state.LeaseToken == nil && !state.LeaseActive:
			untried++
			if state.NextIn <= 0 || state.NextIn > 10*time.Second {
				t.Errorf("a released row should wait a few seconds, got %s", state.NextIn)
			}
		default:
			t.Errorf("unexpected row state %+v", state)
		}
	}
	if tried != 3 || untried != 3 {
		t.Fatalf("expected 3 tried and 3 released untried rows, got %d and %d", tried, untried)
	}
}

func TestASuccessBetweenFailuresKeepsTheBatchGoing(t *testing.T) {
	db := openTestDB(t)
	for i := 0; i < 5; i++ {
		db.seedNotification(t, seedOptions{})
	}
	sender := &alternating{}
	worker := db.worker(sender)
	worker.Batch = 5
	worker.MaxFailures = 2
	handled, err := worker.RunOnce(context.Background())
	if err != nil || handled != 5 {
		t.Fatalf("handled=%d err=%v", handled, err)
	}
}

type alternating struct{ n int }

func (a *alternating) Send(context.Context, broadcast.Message) error {
	a.n++
	if a.n%2 == 1 {
		return errors.New("boom")
	}
	return nil
}

func TestReleaseOnlyWorksForTheCurrentLeaseHolder(t *testing.T) {
	db := openTestDB(t)
	seed := db.seedNotification(t, seedOptions{})
	first, _ := db.store.Claim(context.Background(), 1, 80*time.Millisecond)
	time.Sleep(150 * time.Millisecond)
	second, _ := db.store.Claim(context.Background(), 1, time.Minute)
	if ok, err := db.store.Release(context.Background(), first[0], time.Second); err != nil || ok {
		t.Fatalf("a stale holder must not release (ok=%v err=%v)", ok, err)
	}
	if ok, err := db.store.Release(context.Background(), second[0], time.Second); err != nil || !ok {
		t.Fatalf("the holder can release (ok=%v err=%v)", ok, err)
	}
	if state := db.outbox(t, seed.NotificationID); state.Attempts != 0 || state.LeaseToken != nil {
		t.Fatalf("release must not count an attempt: %+v", state)
	}
}
