package outbox

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zukx/notification-worker/internal/broadcast"
)

const defaultTestURL = "postgres://zukx_test:zukx-test-postgres@127.0.0.1:15432/zukx_test"

type seedOptions struct {
	PrivateAuthor  bool
	RemovedComment bool
	ArchivedPost   bool
	NoPublication  bool
	ToastsOn       bool
}

type seeded struct {
	NotificationID string
	RecipientID    string
	PostID         string
	CommentID      string
}

type outboxState struct {
	State       int
	Attempts    int
	LeaseToken  *string
	LeaseActive bool
	NextIn      time.Duration
	LastError   string
	Published   bool
}

type testDB struct {
	pool        *pgxpool.Pool
	store       *Store
	workerStore *Store
}

// openTestDB connects to the migrated test database (the Quarkus tests run Flyway against it)
// and parks any pending rows other suites left behind so each test sees only its own.
func openTestDB(t *testing.T) *testDB {
	t.Helper()
	url := os.Getenv("WORKER_TEST_DATABASE_URL")
	if url == "" {
		url = defaultTestURL
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, url)
	if err == nil {
		err = pool.Ping(ctx)
	}
	if err != nil {
		t.Skipf("PostgreSQL test database unavailable (%v); run the backend tests once to migrate it", err)
	}
	t.Cleanup(pool.Close)
	db := &testDB{pool: pool, store: NewStore(pool)}
	if workerURL := os.Getenv("WORKER_TEST_WORKER_URL"); workerURL != "" {
		workerPool, err := pgxpool.New(context.Background(), workerURL)
		if err != nil {
			t.Fatalf("worker role connection: %v", err)
		}
		t.Cleanup(workerPool.Close)
		db.workerStore = NewStore(workerPool)
	}
	db.exec(t, "UPDATE notification_outbox SET state = 3 WHERE state = 1")
	db.exec(t, "UPDATE author_activity_signals SET state = 3 WHERE state = 1")
	return db
}

func (d *testDB) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := d.pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func (d *testDB) worker(sender broadcast.Broadcaster) *Worker {
	return d.workerFor(d.store, sender)
}

func (d *testDB) workerFor(store *Store, sender broadcast.Broadcaster) *Worker {
	return &Worker{
		Store:  store,
		Sender: sender,
		Policy: Policy{Delays: DefaultDelays, JitterFraction: 0.25, Rand: rand.Float64},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Lease:  time.Minute,
		Batch:  20,
	}
}

func (d *testDB) author(t *testing.T, private bool, toasts bool) string {
	t.Helper()
	id := uuid.NewString()
	visibility := 1
	if private {
		visibility = 2
	}
	d.exec(t,
		`INSERT INTO authors (id, email, google_subject, handle, first_name, setup_step, sample_completed,
		                      visibility_code, live_activity_toasts)
		 VALUES ($1, $2, $3, $4, 'Worker', 5, true, $5, $6)`,
		id, "w-"+id+"@example.test", "w-"+id, "w-"+id[:12], visibility, toasts)
	return id
}

func (d *testDB) seedNotification(t *testing.T, o seedOptions) seeded {
	t.Helper()
	recipient := d.author(t, o.PrivateAuthor, o.ToastsOn)
	actor := d.author(t, false, false)
	post, comment, notification := uuid.NewString(), uuid.NewString(), uuid.NewString()
	lifecycle := 1
	if o.ArchivedPost {
		lifecycle = 2
	}
	slug := "worker-fixture"
	// The slug claim, working draft and publication reference each other with deferred checks,
	// so they go in together. An archived post keeps its draft but has no live publication.
	tx, err := d.pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO posts (id, author_id, slug, lifecycle_state_code, first_published_at)
		  VALUES ($1, $2, $3, $4, now())`, []any{post, recipient, slug, lifecycle}},
		{`INSERT INTO post_slug_claims VALUES ($1, $2, $3)`, []any{recipient, slug, post}},
		{`INSERT INTO working_drafts (post_id, author_id, title, description, blocks)
		  VALUES ($2, $1, 'Worker fixture', 'Description',
		          '[{"id":"654a101d-eaf4-4713-9b6d-7bfb51219c1d","type":"text","text":"x"}]'::jsonb)`,
			[]any{recipient, post}},
	} {
		if _, err := tx.Exec(context.Background(), step.sql, step.args...); err != nil {
			t.Fatal(err)
		}
	}
	if !o.NoPublication && !o.ArchivedPost {
		if _, err := tx.Exec(context.Background(),
			`INSERT INTO publications (post_id, author_id, source_revision, title, description, blocks,
			                           summary, reader_theme_code, wide, content_format_version)
			 VALUES ($1, $2, 1, 'Worker fixture', 'Description',
			         '[{"id":"654a101d-eaf4-4713-9b6d-7bfb51219c1d","type":"text","text":"x"}]'::jsonb,
			         'x', 1, false, 1)`, post, recipient); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	removed := "NULL"
	body := "A comment the worker must never read"
	if o.RemovedComment {
		removed, body = "now()", ""
	}
	d.exec(t, fmt.Sprintf(`INSERT INTO comments (id, post_id, author_id, body, request_fingerprint, removed_at)
	           VALUES ($1, $2, $3, $4, decode(repeat('00', 32), 'hex'), %s)`, removed), comment, post, actor, body)
	d.exec(t, `INSERT INTO notifications (id, recipient_id, actor_id, kind_code, post_id, comment_id)
	           VALUES ($1, $2, $3, 1, $4, $5)`, notification, recipient, actor, post, comment)
	d.exec(t, `INSERT INTO notification_outbox (notification_id) VALUES ($1)`, notification)
	return seeded{NotificationID: notification, RecipientID: recipient, PostID: post, CommentID: comment}
}

// asArticleLike turns a seeded comment notification into "someone liked your article": kind 3
// with no comment, which is how the backend records it.
func (d *testDB) asArticleLike(t *testing.T, s seeded) {
	t.Helper()
	d.exec(t, `UPDATE notifications SET kind_code = 3, comment_id = NULL WHERE id = $1`, s.NotificationID)
}

func (d *testDB) outbox(t *testing.T, id string) outboxState {
	t.Helper()
	var s outboxState
	var seconds float64
	err := d.pool.QueryRow(context.Background(),
		`SELECT state, attempts, lease_token::text, coalesce(lease_expires_at > now(), false),
		        extract(epoch FROM next_attempt_at - now()), coalesce(last_error_code, ''),
		        published_at IS NOT NULL
		   FROM notification_outbox WHERE notification_id = $1`, id).
		Scan(&s.State, &s.Attempts, &s.LeaseToken, &s.LeaseActive, &seconds, &s.LastError, &s.Published)
	if err != nil {
		t.Fatalf("read outbox %s: %v", id, err)
	}
	s.NextIn = time.Duration(seconds * float64(time.Second))
	return s
}

func (d *testDB) makeDue(t *testing.T, id string) {
	t.Helper()
	d.exec(t, `UPDATE notification_outbox SET next_attempt_at = now() - interval '1 second',
	           lease_token = NULL, lease_expires_at = NULL WHERE notification_id = $1`, id)
}

func (d *testDB) delay(t *testing.T, id string, by time.Duration) {
	t.Helper()
	d.exec(t, `UPDATE notification_outbox SET next_attempt_at = now() + make_interval(secs => $2)
	           WHERE notification_id = $1`, id, by.Seconds())
}

func (d *testDB) seedSignal(t *testing.T, post, author string, age time.Duration) string {
	t.Helper()
	id := uuid.NewString()
	d.exec(t, `INSERT INTO author_activity_signals (id, author_id, post_id, created_at)
	           VALUES ($1, $2, $3, now() - make_interval(secs => $4))`, id, author, post, age.Seconds())
	return id
}

func (d *testDB) ageSignal(t *testing.T, id string, age time.Duration) {
	t.Helper()
	d.exec(t, `UPDATE author_activity_signals SET created_at = now() - make_interval(secs => $2)
	           WHERE id = $1`, id, age.Seconds())
}

func (d *testDB) signalState(t *testing.T, id string) int {
	t.Helper()
	var state int
	if err := d.pool.QueryRow(context.Background(),
		`SELECT state FROM author_activity_signals WHERE id = $1`, id).Scan(&state); err != nil {
		t.Fatalf("read signal %s: %v", id, err)
	}
	return state
}

func (d *testDB) setTerminal(t *testing.T, id string, state int, age time.Duration) {
	t.Helper()
	d.exec(t, `UPDATE notification_outbox SET state = $2, lease_token = NULL, lease_expires_at = NULL,
	           created_at = now() - make_interval(secs => $3) WHERE notification_id = $1`, id, state, age.Seconds())
}

func (d *testDB) ageOutbox(t *testing.T, id string, age time.Duration) {
	t.Helper()
	d.exec(t, `UPDATE notification_outbox SET created_at = now() - make_interval(secs => $2)
	           WHERE notification_id = $1`, id, age.Seconds())
}

func (d *testDB) outboxExists(t *testing.T, id string) bool {
	t.Helper()
	var n int
	if err := d.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM notification_outbox WHERE notification_id = $1`, id).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n == 1
}

func (d *testDB) notificationExists(t *testing.T, id string) bool {
	t.Helper()
	var n int
	if err := d.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM notifications WHERE id = $1`, id).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n == 1
}

// ReadCommentBody is a test probe: it tries to read comments.body through the store's role.
func (s *Store) ReadCommentBody(ctx context.Context, commentID string) error {
	var body string
	return s.pool.QueryRow(ctx, `SELECT body FROM comments WHERE id = $1`, commentID).Scan(&body)
}
