package repo

import (
	"strings"
	"time"

	"entgo.io/ent/dialect/sql"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call/nostrpublishtask"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// CallNostrPublishTask is the data access of the call_nostr_publish_tasks table (a task table).
type CallNostrPublishTask struct {
	db *infra.CallClient
}

func NewCallNostrPublishTask(db *infra.CallClient) *CallNostrPublishTask {
	return &CallNostrPublishTask{db: db}
}

func (repo *CallNostrPublishTask) BeginTransaction(ctx *apicontext.ApiContext) (*ent_call.Tx, error) {
	return repo.db.BeginTransaction(ctx)
}

func (repo *CallNostrPublishTask) client(tx *ent_call.Tx) *ent_call.NostrPublishTaskClient {
	if tx != nil {
		return tx.NostrPublishTask
	}
	return repo.db.NostrPublishTask
}

// Enqueue enqueues idempotently (in the same transaction as the terminal transition; a conflicting row = already enqueued, silent).
// Enqueue writes a publish task; a key conflict for the same call and kind counts as already enqueued (idempotent).
func (repo *CallNostrPublishTask) Enqueue(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, kind call.RecordKind, next time.Time) error {
	err := repo.client(tx).Create().
		SetID(taskKey(callID, kind)).
		SetCallRef(callID).
		SetKind(string(kind)).
		SetNextRetryAt(ms(next)).
		OnConflict(sql.ConflictColumns(nostrpublishtask.FieldID)).
		DoNothing().
		Exec(ctx)
	if isConflictNoRows(err) {
		return nil
	}
	return err
}

// Claim claims due tasks with a lease (FOR UPDATE SKIP LOCKED).
func (repo *CallNostrPublishTask) Claim(ctx *apicontext.ApiContext, now time.Time, lease time.Duration, limit int) ([]Task, error) {
	// The call_id column holds the task key; the real call id is in call_ref, and for legacy rows where it is empty the column value itself is used.
	tasks, err := claimTasks(ctx, repo.db, "call_nostr_publish_tasks", "call_id", "COALESCE(call_ref, call_id)", now, lease, limit)
	for i := range tasks {
		tasks[i].Kind = kindOf(tasks[i].Key)
	}
	return tasks, err
}

func taskKey(callID string, kind call.RecordKind) string { return callID + ":" + string(kind) }

// kindOf parses the kind from the task key; legacy rows from before the rename have no suffix and are always ended.
func kindOf(key string) string {
	if i := strings.LastIndex(key, ":"); i >= 0 {
		return key[i+1:]
	}
	return string(call.RecordEnded)
}

// Done: whether the record of this kind for this call has been published.
func (repo *CallNostrPublishTask) Done(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, kind call.RecordKind) (bool, error) {
	return repo.client(tx).Query().
		Where(nostrpublishtask.ID(taskKey(callID, kind)), nostrpublishtask.StatusEQ("DONE")).Exist(ctx)
}

// Complete / Fail locate by the **task key** (Task.Key), not by call_id.
func (repo *CallNostrPublishTask) Complete(ctx *apicontext.ApiContext, tx *ent_call.Tx, key string) error {
	_, err := repo.client(tx).Update().Where(nostrpublishtask.ID(key)).
		SetStatus("DONE").SetDoneAt(time.Now()).Save(ctx)
	return err
}

func (repo *CallNostrPublishTask) Fail(ctx *apicontext.ApiContext, key string, next time.Time, lastErr string) error {
	_, err := repo.db.NostrPublishTask.Update().Where(nostrpublishtask.ID(key)).
		SetNextRetryAt(ms(next)).SetLastError(lastErr).Save(ctx)
	return err
}
