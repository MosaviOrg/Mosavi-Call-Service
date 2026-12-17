// Package repo is the data access layer of the call service (entgo):
// one repo struct per table, injected with *infra.CallClient; transactions are explicitly
// BeginTransaction / Commit in the service layer, and write methods carry tx (falling back to the root client when nil).
// Correctness principles (see docs/architecture.md): idempotency and uniqueness rest on unique constraints,
// state advances are only allowed as conditional updates; API / webhook / scan / reconciliation share the same set of primitives.
// The ent schema (internal/ent_call/schema) is the source of truth for the table structure.
package repo

import (
	"database/sql"
	"errors"
	"time"

	"github.com/lib/pq"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

var activeStates = []string{
	string(call.StateCreating), string(call.StateCallerJoining), string(call.StateRinging),
	string(call.StateAnswered), string(call.StateConnected),
	string(call.StateActive), string(call.StateEmptyGrace),
}

var ErrNotFound = errors.New("repo: not found")

func notFound(err error) error {
	if ent_call.IsNotFound(err) {
		return ErrNotFound
	}
	return err
}

// IsUniqueViolation tells a unique constraint conflict; an empty constraint matches any unique conflict.
// A driver error wrapped by ent can be unwrapped with errors.As to *pq.Error (lib/pq, code 23505).
func IsUniqueViolation(err error, constraint string) bool {
	var pqErr *pq.Error
	if !errors.As(err, &pqErr) || pqErr.Code != "23505" {
		return false
	}
	return constraint == "" || pqErr.Constraint == constraint
}

// IsPermanentDataError tells Postgres data-class (22) / integrity-class (23) errors:
// such errors are decided by the **data itself**, and retrying unchanged always gives the same error.
//
// The webhook path uses it to tell "answer 503 so the provider redelivers" from "answer 200 + error alert":
// treating the failed insert of an over-long event_id as a temporary error and answering 503 makes the provider redeliver
// forever an event that can never be inserted; with circuit-breaker style retry registered for the webhook, continuous 503s
// can also trip event delivery for the whole domain. An error judged permanent should be accepted (200) and alerted loudly, instead of
// making the provider retry something that will never get better.
func IsPermanentDataError(err error) bool {
	var pqErr *pq.Error
	if !errors.As(err, &pqErr) {
		return false
	}
	class := pqErr.Code.Class()
	return class == "22" || class == "23"
}

// isConflictNoRows: when ent OnConflict...DoNothing hits an existing row, Postgres
// RETURNING returns zero rows and ent reports sql.ErrNoRows (the basis for detecting duplicates in an ON CONFLICT idempotent insert).
func isConflictNoRows(err error) bool {
	return errors.Is(err, sql.ErrNoRows)
}

func ms(t time.Time) int64 { return t.UnixMilli() }

func deref[T any](p *T) T {
	if p == nil {
		var zero T
		return zero
	}
	return *p
}

func trimPad(s string) string {
	for len(s) > 0 && s[len(s)-1] == ' ' {
		s = s[:len(s)-1]
	}
	return s
}

// Task is a task that has been claimed (Key = room_name / call_id).
type Task struct {
	Key      string
	CallID   string
	Kind     string // Nostr tasks only: parsed from the ":<kind>" suffix of Key; legacy rows without a suffix are ended
	Attempts int
}

// claimTasks claims due tasks with a lease (UPDATE ... FOR UPDATE SKIP LOCKED; among several instances only
// one wins). It goes through the native SQL exit of CallClient.
func claimTasks(ctx *apicontext.ApiContext, db *infra.CallClient, table, keyCol, callIDExpr string,
	now time.Time, lease time.Duration, limit int) ([]Task, error) {
	rows, err := db.QueryContext(ctx, `UPDATE `+table+` SET next_retry_at=$2, attempt_count=attempt_count+1
		WHERE `+keyCol+` IN (
			SELECT `+keyCol+` FROM `+table+`
			WHERE status='PENDING' AND next_retry_at <= $1
			LIMIT $3 FOR UPDATE SKIP LOCKED)
		RETURNING `+keyCol+`, `+callIDExpr+`, attempt_count`,
		ms(now), ms(now.Add(lease)), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Task
	for rows.Next() {
		var t Task
		if err := rows.Scan(&t.Key, &t.CallID, &t.Attempts); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// Backoff is exponential backoff: base * 2^attempts, capped at cap.
func Backoff(base, capD time.Duration, attempts int) time.Duration {
	d := base
	for i := 0; i < attempts && d < capD; i++ {
		d *= 2
	}
	if d > capD {
		return capD
	}
	return d
}
