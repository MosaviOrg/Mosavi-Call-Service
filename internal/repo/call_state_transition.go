package repo

import (
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call/callstatetransition"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// CallStateTransition is the data access of the call_state_transitions table (closed-loop record of state transitions).
type CallStateTransition struct {
	db *infra.CallClient
}

func NewCallStateTransition(db *infra.CallClient) *CallStateTransition {
	return &CallStateTransition{db: db}
}

func (repo *CallStateTransition) BeginTransaction(ctx *apicontext.ApiContext) (*ent_call.Tx, error) {
	return repo.db.BeginTransaction(ctx)
}

func (repo *CallStateTransition) client(tx *ent_call.Tx) *ent_call.CallStateTransitionClient {
	if tx != nil {
		return tx.CallStateTransition
	}
	return repo.db.CallStateTransition
}

// Insert is written in the same transaction as the state update (UNIQUE(call_id, state_version_after)).
// When the version is incremented but the state does not change, from=to (e.g. re-fetch after answering, invitation changes), so a complete audit is kept.
func (repo *CallStateTransition) Insert(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, versionAfter int64,
	from, to call.State, reason string, source call.TransitionSource,
	actorPubkey, actorDeviceID, sourceID string, now time.Time) error {
	create := repo.client(tx).Create().
		SetCallID(callID).
		SetStateVersionAfter(versionAfter).
		SetToState(string(to)).
		SetTransitionSource(string(source)).
		SetOccurredAt(ms(now))
	if from != "" {
		create.SetFromState(string(from))
	}
	if reason != "" {
		create.SetReason(reason)
	}
	if actorPubkey != "" {
		create.SetActorUserPubkey(actorPubkey)
	}
	if actorDeviceID != "" {
		create.SetActorDeviceID(actorDeviceID)
	}
	if sourceID != "" {
		create.SetSourceID(sourceID)
	}
	_, err := create.Save(ctx)
	return err
}

// Timing returns the interval in milliseconds of this transition relative to the **previous transition** and to the **call creation** (version 1); an item that cannot be found is -1.
// Called in the same transaction as Insert (point lookup by uk_transitions_call_version, <= 2 rows), used only for timing logs.
func (repo *CallStateTransition) Timing(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, versionAfter int64,
	now time.Time) (sincePrevMS, sinceCreateMS int64, err error) {
	sincePrevMS, sinceCreateMS = -1, -1
	if versionAfter <= 1 {
		return sincePrevMS, sinceCreateMS, nil
	}
	rows, err := repo.client(tx).Query().
		Where(callstatetransition.CallID(callID), callstatetransition.StateVersionAfterIn(1, versionAfter-1)).
		All(ctx)
	if err != nil {
		return sincePrevMS, sinceCreateMS, err
	}
	for _, r := range rows {
		if r.StateVersionAfter == versionAfter-1 {
			sincePrevMS = ms(now) - r.OccurredAt
		}
		if r.StateVersionAfter == 1 {
			sinceCreateMS = ms(now) - r.OccurredAt
		}
	}
	return sincePrevMS, sinceCreateMS, nil
}
