package persistence

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// Mirror comment statuses.
const (
	MirrorCommentOwed    = "owed"
	MirrorCommentPosting = "posting"
	MirrorCommentPosted  = "posted"
)

// MirrorComment is one row of mirror_comments: a comment a tracker mirror
// is owed or was given. Key is stable for the comment; Seq orders a
// mirror's comments as the mirror found them.
type MirrorComment struct {
	Key     string
	PlanKey string
	Seq     int64
	Body    string
	Status  string
}

// NewMirrorComment is a comment a pass found, before it has a row.
type NewMirrorComment struct {
	Key     string
	PlanKey string
	Body    string
}

// MirrorBaselined reports whether the mirror's first pass has recorded
// what existed before it.
func (s *Store) MirrorBaselined(ctx context.Context, mirror string) (bool, error) {
	var one int
	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM mirror_baselines WHERE mirror = ?`, mirror).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("load mirror baseline: %w", err)
	}
	return true, nil
}

// AddMirrorComments gives each comment with no row yet a row with the
// mirror's next sequence numbers, in the order given, and returns how many
// it added. A comment that has a row is left as it is. When baseline holds,
// the rows are added as posted and the mirror's baseline is recorded, in
// the same transaction.
func (s *Store) AddMirrorComments(ctx context.Context, mirror string, comments []NewMirrorComment, baseline bool) (int, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("add mirror comments: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck // a rollback after commit is a no-op

	var next int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM mirror_comments WHERE mirror = ?`, mirror).Scan(&next); err != nil {
		return 0, fmt.Errorf("add mirror comments: %w", err)
	}
	status := MirrorCommentOwed
	if baseline {
		status = MirrorCommentPosted
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	added := 0
	for _, c := range comments {
		res, err := tx.ExecContext(ctx, `
			INSERT INTO mirror_comments (mirror, comment_key, plan_key, seq, body, status, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (mirror, comment_key) DO NOTHING`,
			mirror, c.Key, c.PlanKey, next+1, c.Body, status, now)
		if err != nil {
			return 0, fmt.Errorf("add mirror comment %q: %w", c.Key, err)
		}
		if n, _ := res.RowsAffected(); n > 0 {
			next++
			added++
		}
	}
	if baseline {
		if _, err := tx.ExecContext(ctx, `INSERT INTO mirror_baselines (mirror, created_at) VALUES (?, ?)
			ON CONFLICT (mirror) DO NOTHING`, mirror, now); err != nil {
			return 0, fmt.Errorf("record mirror baseline: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("add mirror comments: %w", err)
	}
	return added, nil
}

// MirrorCommentKeys returns the key of every comment the mirror has a row
// for, with its status.
func (s *Store) MirrorCommentKeys(ctx context.Context, mirror string) (map[string]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT comment_key, status FROM mirror_comments WHERE mirror = ?`, mirror)
	if err != nil {
		return nil, fmt.Errorf("load mirror comment keys: %w", err)
	}
	defer rows.Close() //nolint:errcheck // read-only cursor
	out := map[string]string{}
	for rows.Next() {
		var key, status string
		if err := rows.Scan(&key, &status); err != nil {
			return nil, fmt.Errorf("load mirror comment keys: %w", err)
		}
		out[key] = status
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("load mirror comment keys: %w", err)
	}
	return out, nil
}

// UnpostedMirrorComments returns the mirror's comments that are owed or
// being posted, in sequence order.
func (s *Store) UnpostedMirrorComments(ctx context.Context, mirror string) ([]MirrorComment, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT comment_key, plan_key, seq, body, status FROM mirror_comments
		WHERE mirror = ? AND status <> ? ORDER BY seq`, mirror, MirrorCommentPosted)
	if err != nil {
		return nil, fmt.Errorf("load unposted mirror comments: %w", err)
	}
	defer rows.Close() //nolint:errcheck // read-only cursor
	var out []MirrorComment
	for rows.Next() {
		var c MirrorComment
		if err := rows.Scan(&c.Key, &c.PlanKey, &c.Seq, &c.Body, &c.Status); err != nil {
			return nil, fmt.Errorf("load unposted mirror comments: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("load unposted mirror comments: %w", err)
	}
	return out, nil
}

// SetMirrorCommentStatus sets the status of one comment's row.
func (s *Store) SetMirrorCommentStatus(ctx context.Context, mirror, key, status string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE mirror_comments SET status = ?, updated_at = ? WHERE mirror = ? AND comment_key = ?`,
		status, time.Now().UTC().Format(time.RFC3339Nano), mirror, key)
	if err != nil {
		return fmt.Errorf("set mirror comment %q to %s: %w", key, status, err)
	}
	return nil
}

// DeleteMirrorComment removes one comment's row, so that the comment can
// be owed again.
func (s *Store) DeleteMirrorComment(ctx context.Context, mirror, key string) error {
	if _, err := s.db.ExecContext(ctx, `DELETE FROM mirror_comments WHERE mirror = ? AND comment_key = ?`, mirror, key); err != nil {
		return fmt.Errorf("delete mirror comment %q: %w", key, err)
	}
	return nil
}
