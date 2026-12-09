package outbox

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/zukx/notification-worker/internal/broadcast"
)

// Worker moves outbox rows to a terminal state: published, skipped, or failed.
type Worker struct {
	Store  *Store
	Sender broadcast.Broadcaster
	Policy Policy
	Logger *slog.Logger
	Lease  time.Duration
	Batch  int
	// Beat is called after every item, so health reflects progress inside a long batch.
	Beat func()
	// MaxFailures stops a batch after this many sends in a row fail (default 3); the rest of the
	// batch is released untried. ReleaseAfter is how long released rows wait (default 5s).
	MaxFailures  int
	ReleaseAfter time.Duration
}

func (w *Worker) beat() {
	if w.Beat != nil {
		w.Beat()
	}
}

// RunOnce handles one poll: expire stale like signals, send due notifications, send like toasts.
// It returns how many items it handled.
func (w *Worker) RunOnce(ctx context.Context) (int, error) {
	handled := 0
	if err := w.Store.ExpireSignals(ctx); err != nil {
		return handled, err
	}
	claims, err := w.Store.Claim(ctx, w.Batch, w.Lease)
	if err != nil {
		return handled, err
	}
	maxFailures := w.MaxFailures
	if maxFailures < 1 {
		maxFailures = 3
	}
	failures := 0
	for i, claim := range claims {
		if ctx.Err() != nil || failures >= maxFailures {
			w.release(ctx, claims[i:])
			return handled, nil
		}
		failed, err := w.deliver(ctx, claim)
		if err != nil {
			w.release(ctx, claims[i+1:])
			return handled, err
		}
		if failed {
			failures++
		} else {
			failures = 0
		}
		handled++
		w.beat()
	}
	signals, err := w.Store.ClaimSignals(ctx, w.Batch)
	if err != nil {
		return handled, err
	}
	// Several readers liking one article within a poll become a single message with a count, so an
	// author is interrupted once, not once per like.
	for _, group := range groupSignals(signals) {
		// Best effort, never retried: a late toast about a like is noise.
		err := w.Sender.Send(ctx, broadcast.Message{
			Topic: "notifications:" + group.AuthorID,
			Event: "activity_like",
			Payload: map[string]string{
				"postId": group.PostID,
				"count":  strconv.Itoa(group.Count),
			},
		})
		if err != nil {
			w.Logger.Warn("like toast not sent", "postId", group.PostID, "likes", group.Count, "code", errorCode(err))
		}
		handled += group.Count
		w.beat()
	}
	return handled, nil
}

// release returns untried claims so another poll can pick them up soon, even during shutdown.
func (w *Worker) release(ctx context.Context, claims []Claim) {
	if len(claims) == 0 {
		return
	}
	after := w.ReleaseAfter
	if after <= 0 {
		after = 5 * time.Second
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	for _, claim := range claims {
		if _, err := w.Store.Release(cleanup, claim, after); err != nil {
			w.Logger.Warn("could not release a claimed notification", "notificationId", claim.NotificationID)
			return
		}
	}
	w.Logger.Warn("batch stopped early; untried notifications released", "released", len(claims))
}

// deliver sends one claimed row. failed reports a send the provider did not accept.
func (w *Worker) deliver(ctx context.Context, claim Claim) (failed bool, err error) {
	target, err := w.Store.Target(ctx, claim.NotificationID)
	if err != nil {
		return false, err
	}
	if !target.Eligible {
		ok, err := w.Store.MarkSkipped(ctx, claim)
		w.Logger.Info("notification skipped", "notificationId", claim.NotificationID)
		w.noteLease(ok, claim)
		return false, err
	}
	sendErr := w.Sender.Send(ctx, broadcast.Message{
		Topic:   "notifications:" + target.RecipientID,
		Event:   "inbox_changed",
		Payload: map[string]string{"notificationId": claim.NotificationID},
	})
	if sendErr == nil {
		ok, err := w.Store.MarkPublished(ctx, claim)
		w.noteLease(ok, claim)
		return false, err
	}
	var failure *broadcast.SendError
	var retryAfter time.Duration
	if errors.As(sendErr, &failure) {
		retryAfter = failure.RetryAfter
	}
	delay, final := w.Policy.Next(claim.Attempts+1, retryAfter)
	w.Logger.Warn("notification signal failed",
		"notificationId", claim.NotificationID, "attempt", claim.Attempts+1,
		"code", errorCode(sendErr), "final", final)
	ok, err := w.Store.MarkRetry(ctx, claim, errorCode(sendErr), delay, final)
	w.noteLease(ok, claim)
	return true, err
}

// noteLease makes a lost lease visible: another worker may have sent the same notification.
func (w *Worker) noteLease(held bool, claim Claim) {
	if !held {
		w.Logger.Warn("lease lost before the result was recorded", "notificationId", claim.NotificationID)
	}
}

func errorCode(err error) string {
	var failure *broadcast.SendError
	if errors.As(err, &failure) {
		return failure.Code
	}
	return "unknown"
}

// signalGroup is every pending like toast for one article, in arrival order.
type signalGroup struct {
	AuthorID string
	PostID   string
	Count    int
}

func groupSignals(signals []Signal) []signalGroup {
	var groups []signalGroup
	index := map[[2]string]int{}
	for _, signal := range signals {
		key := [2]string{signal.AuthorID, signal.PostID}
		if i, ok := index[key]; ok {
			groups[i].Count++
			continue
		}
		index[key] = len(groups)
		groups = append(groups, signalGroup{AuthorID: signal.AuthorID, PostID: signal.PostID, Count: 1})
	}
	return groups
}
