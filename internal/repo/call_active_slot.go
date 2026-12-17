package repo

import (
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call/callactiveslot"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// CallActiveSlot is the data access of the call_active_slots table (the single arbiter of 1v1 busy:
// user_pubkey is the primary key and a unique conflict means busy).
type CallActiveSlot struct {
	db *infra.CallClient
}

func NewCallActiveSlot(db *infra.CallClient) *CallActiveSlot {
	return &CallActiveSlot{db: db}
}

func (repo *CallActiveSlot) BeginTransaction(ctx *apicontext.ApiContext) (*ent_call.Tx, error) {
	return repo.db.BeginTransaction(ctx)
}

func (repo *CallActiveSlot) client(tx *ent_call.Tx) *ent_call.CallActiveSlotClient {
	if tx != nil {
		return tx.CallActiveSlot
	}
	return repo.db.CallActiveSlot
}

// Insert inserts the slots of both 1v1 parties in order; the caller must sort them by user_pubkey in lexicographic order first
// (a fixed locking order prevents deadlock on mutual dialling; the winner is still whoever commits first).
func (repo *CallActiveSlot) Insert(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, sortedUsers []string) error {
	for _, u := range sortedUsers {
		if _, err := repo.client(tx).Create().SetID(u).SetCallID(callID).Save(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (repo *CallActiveSlot) DeleteByCall(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string) error {
	_, err := repo.client(tx).Delete().Where(callactiveslot.CallIDEQ(callID)).Exec(ctx)
	return err
}

// CallIDOfUser returns the ID of the call occupying a user's slot (entry for the busy decision and for the self-collision reuse decision).
func (repo *CallActiveSlot) CallIDOfUser(ctx *apicontext.ApiContext, tx *ent_call.Tx, userPubkey string) (string, error) {
	slot, err := repo.client(tx).Get(ctx, userPubkey)
	if err != nil {
		return "", notFound(err)
	}
	return slot.CallID, nil
}
