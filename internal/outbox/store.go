// Package outbox claims pending notification signals and records how sending went.
package outbox

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// SignalWindow is how long a like signal stays worth sending. Older ones expire unsent.
const SignalWindow = 60 * time.Second

// Store reads and writes the outbox with the least-privilege worker role.
type Store struct{ pool *pgxpool.Pool }

func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Claim is a lease on one outbox row. Results are recorded only while the lease still holds.
type Claim struct {
	NotificationID string
	Attempts       int
	LeaseToken     string
}

// Target is what the worker needs to address and vet a notification.
type Target struct {
	RecipientID string
	Eligible    bool
}

// Signal is a pending author like toast.
type Signal struct {
	ID       string
	AuthorID string
	PostID   string
}

// Claim leases up to limit due rows. The statement commits on its own, so the lease is visible to
// other workers before any network call; SKIP LOCKED keeps concurrent workers from blocking or
// double-claiming, and a lease that expires makes the row claimable again.
func (s *Store) Claim(ctx context.Context, limit int, lease time.Duration) ([]Claim, error) {
	rows, err := s.pool.Query(ctx, `
		WITH due AS (
		  SELECT notification_id FROM notification_outbox
		   WHERE state = 1 AND next_attempt_at <= now()
		     AND (lease_expires_at IS NULL OR lease_expires_at <= now())
		   ORDER BY next_attempt_at, notification_id
		   LIMIT $1 FOR UPDATE SKIP LOCKED)
		UPDATE notification_outbox o
		   SET lease_token = gen_random_uuid(), lease_expires_at = now() + make_interval(secs => $2)
		  FROM due WHERE o.notification_id = due.notification_id
		RETURNING o.notification_id::text, o.attempts, o.lease_token::text`,
		limit, lease.Seconds())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var claims []Claim
	for rows.Next() {
		var c Claim
		if err := rows.Scan(&c.NotificationID, &c.Attempts, &c.LeaseToken); err != nil {
			return nil, err
		}
		claims = append(claims, c)
	}
	return claims, rows.Err()
}

// Target re-checks eligibility immediately before sending, using the same rule as the API:
// a live comment (an article like has none) on a published article by a public author.
func (s *Store) Target(ctx context.Context, notificationID string) (Target, error) {
	var t Target
	err := s.pool.QueryRow(ctx, `
		SELECT n.recipient_id::text,
		       (c.removed_at IS NULL -- also true when the LEFT JOIN finds no comment (article like)
		        AND p.lifecycle_state_code = 1 AND p.slug IS NOT NULL AND p.first_published_at IS NOT NULL
		        AND a.visibility_code = 1
		        AND EXISTS (SELECT 1 FROM publications l WHERE l.post_id = p.id AND l.author_id = p.author_id))
		  FROM notifications n
		  LEFT JOIN comments c ON c.id = n.comment_id
		  JOIN posts p ON p.id = n.post_id
		  JOIN authors a ON a.id = p.author_id
		 WHERE n.id = $1`, notificationID).Scan(&t.RecipientID, &t.Eligible)
	if errors.Is(err, pgx.ErrNoRows) {
		return Target{}, nil
	}
	return t, err
}

const holds = ` WHERE notification_id = $1 AND lease_token = $2::uuid AND state = 1`

func (s *Store) finish(ctx context.Context, c Claim, state int) (bool, error) {
	tag, err := s.pool.Exec(ctx, `UPDATE notification_outbox
		   SET state = $3::smallint,
		       published_at = CASE WHEN $3::smallint = 2 THEN now() ELSE published_at END,
		       lease_token = NULL, lease_expires_at = NULL, last_error_code = NULL`+holds,
		c.NotificationID, c.LeaseToken, state)
	return tag.RowsAffected() == 1, err
}

// MarkPublished records provider acceptance. It reports false when the lease was lost.
func (s *Store) MarkPublished(ctx context.Context, c Claim) (bool, error) { return s.finish(ctx, c, 2) }

// MarkSkipped records that the target became unavailable before sending.
func (s *Store) MarkSkipped(ctx context.Context, c Claim) (bool, error) { return s.finish(ctx, c, 3) }

// Release hands a claimed but untried row back without counting an attempt, so a provider outage
// cannot push rows that were never sent toward "failed". It is conditional on the lease token.
func (s *Store) Release(ctx context.Context, c Claim, after time.Duration) (bool, error) {
	tag, err := s.pool.Exec(ctx, `UPDATE notification_outbox
		   SET lease_token = NULL, lease_expires_at = NULL,
		       next_attempt_at = now() + make_interval(secs => $3)`+holds,
		c.NotificationID, c.LeaseToken, after.Seconds())
	return tag.RowsAffected() == 1, err
}

// MarkRetry counts a failed attempt. Unless final, the row is rescheduled after delay; when final
// it ends as failed.
func (s *Store) MarkRetry(ctx context.Context, c Claim, code string, delay time.Duration, final bool) (bool, error) {
	tag, err := s.pool.Exec(ctx, `UPDATE notification_outbox
		   SET attempts = attempts + 1, state = CASE WHEN $3::boolean THEN 4 ELSE 1 END,
		       next_attempt_at = now() + make_interval(secs => $4), last_error_code = $5,
		       lease_token = NULL, lease_expires_at = NULL`+holds,
		c.NotificationID, c.LeaseToken, final, delay.Seconds(), code)
	return tag.RowsAffected() == 1, err
}

// ExpireSignals gives up on like signals that waited past the window without being sent.
func (s *Store) ExpireSignals(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, `UPDATE author_activity_signals SET state = 3
		 WHERE state = 1 AND created_at <= now() - make_interval(secs => $1)`, SignalWindow.Seconds())
	return err
}

// ClaimSignals takes fresh like signals for authors who still have toasts on and whose article is
// still public. Marking them published at claim time makes delivery at-most-once: a like toast is
// never replayed.
func (s *Store) ClaimSignals(ctx context.Context, limit int) ([]Signal, error) {
	rows, err := s.pool.Query(ctx, `
		WITH due AS (
		  SELECT g.id FROM author_activity_signals g
		    JOIN authors a ON a.id = g.author_id AND a.live_activity_toasts AND a.visibility_code = 1
		    JOIN posts p ON p.id = g.post_id AND p.author_id = g.author_id AND p.lifecycle_state_code = 1
		                AND p.slug IS NOT NULL AND p.first_published_at IS NOT NULL
		   WHERE g.state = 1 AND g.created_at > now() - make_interval(secs => $2)
		     AND EXISTS (SELECT 1 FROM publications l WHERE l.post_id = p.id AND l.author_id = p.author_id)
		   ORDER BY g.created_at, g.id
		   LIMIT $1 FOR UPDATE OF g SKIP LOCKED)
		UPDATE author_activity_signals g SET state = 2 FROM due WHERE g.id = due.id
		RETURNING g.id::text, g.author_id::text, g.post_id::text`, limit, SignalWindow.Seconds())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var signals []Signal
	for rows.Next() {
		var g Signal
		if err := rows.Scan(&g.ID, &g.AuthorID, &g.PostID); err != nil {
			return nil, err
		}
		signals = append(signals, g)
	}
	return signals, rows.Err()
}

// Cleanup deletes finished outbox rows (published or skipped after 7 days, failed after 30) and
// old signal rows (after an hour). The notifications themselves are kept.
func (s *Store) Cleanup(ctx context.Context) error {
	if _, err := s.pool.Exec(ctx, `DELETE FROM notification_outbox
		 WHERE (state IN (2, 3) AND created_at < now() - interval '7 days')
		    OR (state = 4 AND created_at < now() - interval '30 days')`); err != nil {
		return err
	}
	_, err := s.pool.Exec(ctx, `DELETE FROM author_activity_signals
		 WHERE state <> 1 AND created_at < now() - interval '1 hour'`)
	return err
}

// Ping checks the database for the health endpoint.
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }
