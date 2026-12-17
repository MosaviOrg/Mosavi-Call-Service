package repo

import (
	"entgo.io/ent/dialect/sql"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call/webhookevent"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// CallWebhookEvent is the data access of the call_webhook_events table (exactly-once effect of webhooks).
type CallWebhookEvent struct {
	db *infra.CallClient
}

func NewCallWebhookEvent(db *infra.CallClient) *CallWebhookEvent {
	return &CallWebhookEvent{db: db}
}

func (repo *CallWebhookEvent) BeginTransaction(ctx *apicontext.ApiContext) (*ent_call.Tx, error) {
	return repo.db.BeginTransaction(ctx)
}

func (repo *CallWebhookEvent) client(tx *ent_call.Tx) *ent_call.WebhookEventClient {
	if tx != nil {
		return tx.WebhookEvent
	}
	return repo.db.WebhookEvent
}

// Insert deduplicates by the provider event id; false = duplicate event (exactly-once effect).
func (repo *CallWebhookEvent) Insert(ctx *apicontext.ApiContext, tx *ent_call.Tx, eventID string) (bool, error) {
	err := repo.client(tx).Create().
		SetID(eventID).
		OnConflict(sql.ConflictColumns(webhookevent.FieldID)).
		DoNothing().
		Exec(ctx)
	if isConflictNoRows(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}
