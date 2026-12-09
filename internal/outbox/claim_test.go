package outbox

import (
	"context"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/zukx/notification-worker/internal/broadcast"
)

type recorder struct {
	mu       sync.Mutex
	messages []broadcast.Message
}

func (r *recorder) Send(_ context.Context, m broadcast.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.messages = append(r.messages, m)
	return nil
}

func TestClaimLeasesRowsWithSkipLockedAndCommitsBeforeAnyNetworkCall(t *testing.T) {
	db := openTestDB(t)
	var ids []string
	for i := 0; i < 6; i++ {
		ids = append(ids, db.seedNotification(t, seedOptions{}).NotificationID)
	}

	var wg sync.WaitGroup
	results := make([][]Claim, 2)
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			claims, err := db.store.Claim(context.Background(), 4, time.Minute)
			if err != nil {
				t.Error(err)
			}
			results[i] = claims
		}()
	}
	wg.Wait()

	seen := map[string]bool{}
	total := 0
	for _, claims := range results {
		for _, claim := range claims {
			if seen[claim.NotificationID] {
				t.Fatalf("notification %s was claimed twice", claim.NotificationID)
			}
			seen[claim.NotificationID] = true
			total++
		}
	}
	if total != 6 {
		t.Fatalf("expected the 6 pending rows claimed exactly once, got %d", total)
	}
	for _, id := range ids {
		state := db.outbox(t, id)
		if state.LeaseToken == nil || !state.LeaseActive {
			t.Errorf("lease for %s is not visible to another connection: the claim must be committed", id)
		}
		if state.State != 1 {
			t.Errorf("a claimed row stays pending until the send result is recorded")
		}
	}
}

func TestRowsNotYetDueAreNotClaimed(t *testing.T) {
	db := openTestDB(t)
	seed := db.seedNotification(t, seedOptions{})
	db.delay(t, seed.NotificationID, time.Minute)
	claims, err := db.store.Claim(context.Background(), 10, time.Minute)
	if err != nil || len(claims) != 0 {
		t.Fatalf("claims=%v err=%v", claims, err)
	}
}

func TestAStaleLeaseCannotOverwriteANewerClaim(t *testing.T) {
	db := openTestDB(t)
	seed := db.seedNotification(t, seedOptions{})

	first, err := db.store.Claim(context.Background(), 1, 80*time.Millisecond)
	if err != nil || len(first) != 1 {
		t.Fatalf("first claim: %v %v", first, err)
	}
	if again, _ := db.store.Claim(context.Background(), 1, time.Minute); len(again) != 0 {
		t.Fatalf("a live lease must not be claimed by another worker")
	}
	time.Sleep(150 * time.Millisecond)
	second, err := db.store.Claim(context.Background(), 1, time.Minute)
	if err != nil || len(second) != 1 {
		t.Fatalf("an expired lease should be reclaimable: %v %v", second, err)
	}
	if second[0].LeaseToken == first[0].LeaseToken {
		t.Fatalf("the new claim needs a new lease token")
	}

	if ok, err := db.store.MarkPublished(context.Background(), first[0]); err != nil || ok {
		t.Fatalf("the stale worker must not record a result (ok=%v err=%v)", ok, err)
	}
	if ok, err := db.store.MarkRetry(context.Background(), first[0], "http_500", time.Second, false); err != nil || ok {
		t.Fatalf("the stale worker must not reschedule (ok=%v err=%v)", ok, err)
	}
	if state := db.outbox(t, seed.NotificationID); state.State != 1 || state.Attempts != 0 {
		t.Fatalf("stale writes changed the row: %+v", state)
	}
	if ok, err := db.store.MarkPublished(context.Background(), second[0]); err != nil || !ok {
		t.Fatalf("the current holder must succeed (ok=%v err=%v)", ok, err)
	}
	if state := db.outbox(t, seed.NotificationID); state.State != 2 || !state.Published {
		t.Fatalf("expected published, got %+v", state)
	}
}

func TestAnEligibleNotificationIsBroadcastToItsRecipientAndPublished(t *testing.T) {
	db := openTestDB(t)
	seed := db.seedNotification(t, seedOptions{})
	sent := &recorder{}
	if _, err := db.worker(sent).RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(sent.messages) != 1 {
		t.Fatalf("expected one broadcast, got %d", len(sent.messages))
	}
	m := sent.messages[0]
	if m.Topic != "notifications:"+seed.RecipientID || m.Event != "inbox_changed" {
		t.Errorf("unexpected message %+v", m)
	}
	if len(m.Payload) != 1 || m.Payload["notificationId"] != seed.NotificationID {
		t.Errorf("payload must carry only notificationId: %v", m.Payload)
	}
	if state := db.outbox(t, seed.NotificationID); state.State != 2 || !state.Published {
		t.Errorf("expected published, got %+v", state)
	}
}

func TestAnArticleLikeHasNoCommentYetIsStillBroadcast(t *testing.T) {
	db := openTestDB(t)
	seed := db.seedNotification(t, seedOptions{})
	db.asArticleLike(t, seed)
	sent := &recorder{}
	if _, err := db.worker(sent).RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(sent.messages) != 1 {
		t.Fatalf("expected one broadcast, got %d", len(sent.messages))
	}
	m := sent.messages[0]
	if m.Topic != "notifications:"+seed.RecipientID || m.Event != "inbox_changed" {
		t.Errorf("unexpected message %+v", m)
	}
	if state := db.outbox(t, seed.NotificationID); state.State != 2 || !state.Published {
		t.Errorf("expected published, got %+v", state)
	}
}

func TestAnArticleLikeIsSkippedWhenTheArticleIsNoLongerPublic(t *testing.T) {
	db := openTestDB(t)
	seed := db.seedNotification(t, seedOptions{ArchivedPost: true})
	db.asArticleLike(t, seed)
	sent := &recorder{}
	if _, err := db.worker(sent).RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(sent.messages) != 0 {
		t.Errorf("an unavailable article must not broadcast")
	}
	if state := db.outbox(t, seed.NotificationID); state.State != 3 {
		t.Errorf("expected skipped, got %+v", state)
	}
}

func TestAnIneligibleTargetIsSkippedWithoutSending(t *testing.T) {
	cases := map[string]seedOptions{
		"private author":   {PrivateAuthor: true},
		"removed comment":  {RemovedComment: true},
		"archived article": {ArchivedPost: true},
		"unpublished post": {NoPublication: true},
	}
	for name, options := range cases {
		t.Run(name, func(t *testing.T) {
			db := openTestDB(t)
			seed := db.seedNotification(t, options)
			sent := &recorder{}
			if _, err := db.worker(sent).RunOnce(context.Background()); err != nil {
				t.Fatal(err)
			}
			if len(sent.messages) != 0 {
				t.Errorf("an unavailable target must not broadcast")
			}
			if state := db.outbox(t, seed.NotificationID); state.State != 3 {
				t.Errorf("expected skipped, got %+v", state)
			}
		})
	}
}

func TestLikeSignalsOlderThanSixtySecondsExpireUnsent(t *testing.T) {
	db := openTestDB(t)
	owner := db.seedNotification(t, seedOptions{ToastsOn: true})
	stale := db.seedSignal(t, owner.PostID, owner.RecipientID, 90*time.Second)
	fresh := db.seedSignal(t, owner.PostID, owner.RecipientID, 5*time.Second)
	sent := &recorder{}

	if _, err := db.worker(sent).RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	var likes []broadcast.Message
	for _, m := range sent.messages {
		if m.Event == "activity_like" {
			likes = append(likes, m)
		}
	}
	if len(likes) != 1 {
		t.Fatalf("expected one like toast, got %d", len(likes))
	}
	if likes[0].Topic != "notifications:"+owner.RecipientID || len(likes[0].Payload) != 2 || likes[0].Payload["postId"] != owner.PostID || likes[0].Payload["count"] != "1" {
		t.Errorf("unexpected like message %+v", likes[0])
	}
	if state := db.signalState(t, stale); state != 3 {
		t.Errorf("stale signal state = %d, want 3 (expired)", state)
	}
	if state := db.signalState(t, fresh); state != 2 {
		t.Errorf("fresh signal state = %d, want 2 (published)", state)
	}
}

func TestSeveralLikesOnOneArticleBecomeOneToastWithACount(t *testing.T) {
	db := openTestDB(t)
	owner := db.seedNotification(t, seedOptions{ToastsOn: true})
	other := db.seedNotification(t, seedOptions{ToastsOn: true})
	var ids []string
	for i := 0; i < 3; i++ {
		ids = append(ids, db.seedSignal(t, owner.PostID, owner.RecipientID, time.Second))
	}
	ids = append(ids, db.seedSignal(t, other.PostID, other.RecipientID, time.Second))
	sent := &recorder{}
	if _, err := db.worker(sent).RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	counts := map[string]string{}
	for _, m := range sent.messages {
		if m.Event == "activity_like" {
			counts[m.Payload["postId"]] = m.Payload["count"]
		}
	}
	if len(counts) != 2 || counts[owner.PostID] != "3" || counts[other.PostID] != "1" {
		t.Fatalf("expected one toast per article with its count, got %v", counts)
	}
	for _, id := range ids {
		if state := db.signalState(t, id); state != 2 {
			t.Errorf("signal %s state = %d, want 2", id, state)
		}
	}
}

func TestASignalWhoseAuthorDoesNotOwnThePostIsNeverSent(t *testing.T) {
	db := openTestDB(t)
	owner := db.seedNotification(t, seedOptions{ToastsOn: true})
	bystander := db.author(t, false, true)
	// The database refuses the forged row outright (composite foreign key)...
	_, err := db.pool.Exec(context.Background(),
		`INSERT INTO author_activity_signals (id, author_id, post_id) VALUES (gen_random_uuid(), $1, $2)`,
		bystander, owner.PostID)
	if err == nil {
		t.Fatal("a signal for an author who does not own the post must be rejected by the database")
	}
}

func TestGroupSignalsKeepsArrivalOrder(t *testing.T) {
	groups := groupSignals([]Signal{
		{AuthorID: "a", PostID: "p1"}, {AuthorID: "a", PostID: "p2"}, {AuthorID: "a", PostID: "p1"},
	})
	if len(groups) != 2 || groups[0].PostID != "p1" || groups[0].Count != 2 || groups[1].Count != 1 {
		t.Fatalf("unexpected groups %+v", groups)
	}
}

func TestSignalsAreDroppedWhenTheAuthorTurnedToastsOff(t *testing.T) {
	db := openTestDB(t)
	owner := db.seedNotification(t, seedOptions{ToastsOn: false})
	signal := db.seedSignal(t, owner.PostID, owner.RecipientID, time.Second)
	sent := &recorder{}
	if _, err := db.worker(sent).RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, m := range sent.messages {
		if m.Event == "activity_like" {
			t.Fatalf("no toast may be sent for an author who opted out")
		}
	}
	db.ageSignal(t, signal, 2*time.Minute)
	if _, err := db.worker(sent).RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if state := db.signalState(t, signal); state != 3 {
		t.Errorf("an unsent signal should expire, got state %d", state)
	}
}

func TestCleanupRemovesTerminalRowsAfterTheirRetentionPeriods(t *testing.T) {
	db := openTestDB(t)
	oldPublished := db.seedNotification(t, seedOptions{})
	recentPublished := db.seedNotification(t, seedOptions{})
	oldSkipped := db.seedNotification(t, seedOptions{})
	oldFailed := db.seedNotification(t, seedOptions{})
	midFailed := db.seedNotification(t, seedOptions{})
	pending := db.seedNotification(t, seedOptions{})
	db.setTerminal(t, oldPublished.NotificationID, 2, 8*24*time.Hour)
	db.setTerminal(t, recentPublished.NotificationID, 2, 6*24*time.Hour)
	db.setTerminal(t, oldSkipped.NotificationID, 3, 8*24*time.Hour)
	db.setTerminal(t, oldFailed.NotificationID, 4, 31*24*time.Hour)
	db.setTerminal(t, midFailed.NotificationID, 4, 20*24*time.Hour)
	db.ageOutbox(t, pending.NotificationID, 90*24*time.Hour)

	if err := db.store.Cleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	exists := func(id string) bool { return db.outboxExists(t, id) }
	gone := []string{oldPublished.NotificationID, oldSkipped.NotificationID, oldFailed.NotificationID}
	kept := []string{recentPublished.NotificationID, midFailed.NotificationID, pending.NotificationID}
	sort.Strings(gone)
	for _, id := range gone {
		if exists(id) {
			t.Errorf("%s should have been cleaned up", id)
		}
	}
	for _, id := range kept {
		if !exists(id) {
			t.Errorf("%s should have been kept", id)
		}
	}
	if !db.notificationExists(t, oldPublished.NotificationID) {
		t.Errorf("the notification itself is retained independently of its outbox row")
	}
}

func TestTheWorkerRoleCanRunEveryWorkerQueryButCannotReadCommentText(t *testing.T) {
	db := openTestDB(t)
	if db.workerStore == nil {
		t.Skip("set WORKER_TEST_WORKER_URL to a zukx_worker connection to check the role grants")
	}
	seed := db.seedNotification(t, seedOptions{ToastsOn: true})
	db.seedSignal(t, seed.PostID, seed.RecipientID, time.Second)
	sent := &recorder{}
	worker := db.workerFor(db.workerStore, sent)
	if _, err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("the worker role is missing a privilege: %v", err)
	}
	if err := db.workerStore.Cleanup(context.Background()); err != nil {
		t.Fatalf("cleanup under the worker role: %v", err)
	}
	if err := db.workerStore.ReadCommentBody(context.Background(), seed.CommentID); err == nil {
		t.Fatalf("the worker role must not be able to read comments.body")
	}
}
