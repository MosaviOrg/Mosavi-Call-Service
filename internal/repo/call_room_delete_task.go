package repo

import (
	"time"

	"entgo.io/ent/dialect/sql"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call/roomdeletetask"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// CallRoomDeleteTask is the data access of the call_room_delete_tasks table (a task table):
// the terminal transaction only writes the task atomically; the worker claims it with a next_retry_at lease and retries with exponential backoff.
type CallRoomDeleteTask struct {
	db *infra.CallClient
}

func NewCallRoomDeleteTask(db *infra.CallClient) *CallRoomDeleteTask {
	return &CallRoomDeleteTask{db: db}
}

func (repo *CallRoomDeleteTask) BeginTransaction(ctx *apicontext.ApiContext) (*ent_call.Tx, error) {
	return repo.db.BeginTransaction(ctx)
}

func (repo *CallRoomDeleteTask) client(tx *ent_call.Tx) *ent_call.RoomDeleteTaskClient {
	if tx != nil {
		return tx.RoomDeleteTask
	}
	return repo.db.RoomDeleteTask
}

// Enqueue enqueues idempotently (in the same transaction as the terminal transition; a conflicting row = already enqueued, silent).
func (repo *CallRoomDeleteTask) Enqueue(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID, roomName string, next time.Time) error {
	err := repo.client(tx).Create().
		SetID(roomName).
		SetCallID(callID).
		SetNextRetryAt(ms(next)).
		OnConflict(sql.ConflictColumns(roomdeletetask.FieldID)).
		DoNothing().
		Exec(ctx)
	if isConflictNoRows(err) {
		return nil
	}
	return err
}

// Claim claims due tasks with a lease (FOR UPDATE SKIP LOCKED).
func (repo *CallRoomDeleteTask) Claim(ctx *apicontext.ApiContext, now time.Time, lease time.Duration, limit int) ([]Task, error) {
	return claimTasks(ctx, repo.db, "call_room_delete_tasks", "room_name", "call_id", now, lease, limit)
}

func (repo *CallRoomDeleteTask) Complete(ctx *apicontext.ApiContext, roomName string) error {
	_, err := repo.db.RoomDeleteTask.Update().Where(roomdeletetask.ID(roomName)).
		SetStatus("DONE").SetDoneAt(time.Now()).Save(ctx)
	return err
}

func (repo *CallRoomDeleteTask) Fail(ctx *apicontext.ApiContext, roomName string, next time.Time, lastErr string) error {
	_, err := repo.db.RoomDeleteTask.Update().Where(roomdeletetask.ID(roomName)).
		SetNextRetryAt(ms(next)).SetLastError(lastErr).Save(ctx)
	return err
}
