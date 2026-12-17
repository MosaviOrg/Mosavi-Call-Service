package repo

import (
	"time"

	"entgo.io/ent/dialect/sql"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call/callinvite"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// CallInvite is the data access of the call_invites table (explicit group invitations).
type CallInvite struct {
	db *infra.CallClient
}

func NewCallInvite(db *infra.CallClient) *CallInvite {
	return &CallInvite{db: db}
}

func (repo *CallInvite) BeginTransaction(ctx *apicontext.ApiContext) (*ent_call.Tx, error) {
	return repo.db.BeginTransaction(ctx)
}

func (repo *CallInvite) client(tx *ent_call.Tx) *ent_call.CallInviteClient {
	if tx != nil {
		return tx.CallInvite
	}
	return repo.db.CallInvite
}

// Upsert writes an invitation (an existing one is not overwritten; the caller judges validity first). Returns whether it was newly written.
// ON CONFLICT DO NOTHING is expressed through the ent sql/upsert feature; on a conflicting row ent reports sql.ErrNoRows.
// inv.InvitedAt is written to created_at (the time of this invitation round) and is the same value as the invitedAt the caller sends down.
func (repo *CallInvite) Upsert(ctx *apicontext.ApiContext, tx *ent_call.Tx, inv call.Invite) (bool, error) {
	err := repo.client(tx).Create().
		SetCallID(inv.CallID).
		SetInviteePubkey(inv.InviteePubkey).
		SetInviterPubkey(inv.InviterPubkey).
		SetInviterName(inv.InviterName).
		SetInviteDeadlineAt(inv.DeadlineAt).
		SetCreatedAt(time.UnixMilli(inv.InvitedAt)).
		OnConflict(sql.ConflictColumns(callinvite.FieldCallID, callinvite.FieldInviteePubkey)).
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

// Refresh makes an expired old invitation row valid again (re-invitation), and the time of this invitation round (created_at) is refreshed to nowMS.
func (repo *CallInvite) Refresh(ctx *apicontext.ApiContext, tx *ent_call.Tx, inv call.Invite, nowMS int64) (bool, error) {
	n, err := repo.client(tx).Update().Where(
		callinvite.CallIDEQ(inv.CallID),
		callinvite.InviteePubkeyEQ(inv.InviteePubkey),
		callinvite.InviteDeadlineAtLTE(nowMS),
	).
		SetInviterPubkey(inv.InviterPubkey).
		SetInviterName(inv.InviterName).
		SetInviteDeadlineAt(inv.DeadlineAt).
		ClearAcceptedAt(). // a row that was invited again after 20s without joining the room after accepting: back to the ringing state, it must not stay joining
		SetCreatedAt(time.UnixMilli(nowMS)).
		Save(ctx)
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

func (repo *CallInvite) Get(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID, invitee string) (*call.Invite, error) {
	e, err := repo.client(tx).Query().Where(
		callinvite.CallIDEQ(callID), callinvite.InviteePubkeyEQ(invitee)).Only(ctx)
	if err != nil {
		return nil, notFound(err)
	}
	return inviteFromEnt(e), nil
}

func inviteFromEnt(e *ent_call.CallInvite) *call.Invite {
	return &call.Invite{
		CallID:        e.CallID,
		InviteePubkey: trimPad(e.InviteePubkey),
		InviterPubkey: trimPad(e.InviterPubkey),
		InviterName:   e.InviterName,
		DeadlineAt:    e.InviteDeadlineAt,
		AcceptedAt:    e.AcceptedAt,
		InvitedAt:     e.CreatedAt.UnixMilli(),
	}
}

// Accept marks the invitation row as accepted: accepted_at = nowMS, and the deadline is reset to ddlMS for joining the room after accepting.
// When the row does not exist (joining actively from the banner) a row is added with the inviter set to the person themselves, because the time between accepting and joining the room
// must also count as busy + a valid invitation. Returns whether the invitation was **still ringing** before accepting: the row exists, was not accepted (accepted_at is empty) and has not expired.
// Rows that were already accepted (/accept retries, answering again on another device before joining the room) or that expired but were not cleaned up are updated as usual, but false is returned:
// the caller uses this to decide whether to push a cancel to the person's other devices, because pushing VoIP to a device that already stopped ringing makes iOS bring the incoming-call UI up again.
func (repo *CallInvite) Accept(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID, invitee string, nowMS, ddlMS int64) (bool, error) {
	n, err := repo.client(tx).Update().Where(
		callinvite.CallIDEQ(callID), callinvite.InviteePubkeyEQ(invitee),
		callinvite.AcceptedAtIsNil(), callinvite.InviteDeadlineAtGT(nowMS)).
		SetAcceptedAt(nowMS).SetInviteDeadlineAt(ddlMS).Save(ctx)
	if err != nil {
		return false, err
	}
	if n == 1 {
		return true, nil
	}
	n, err = repo.client(tx).Update().Where(
		callinvite.CallIDEQ(callID), callinvite.InviteePubkeyEQ(invitee)).
		SetAcceptedAt(nowMS).SetInviteDeadlineAt(ddlMS).Save(ctx)
	if err != nil {
		return false, err
	}
	if n == 1 {
		return false, nil
	}
	err = repo.client(tx).Create().
		SetCallID(callID).SetInviteePubkey(invitee).SetInviterPubkey(invitee).
		SetInviteDeadlineAt(ddlMS).SetAcceptedAt(nowMS).
		OnConflict(sql.ConflictColumns(callinvite.FieldCallID, callinvite.FieldInviteePubkey)).
		Update(func(u *ent_call.CallInviteUpsert) { u.SetAcceptedAt(nowMS); u.SetInviteDeadlineAt(ddlMS) }).
		Exec(ctx)
	return false, err
}

// Delete removes an invitation (accept / decline / leaving the group = physical row deletion). Returns whether a row was deleted.
func (repo *CallInvite) Delete(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID, invitee string) (bool, error) {
	n, err := repo.client(tx).Delete().Where(
		callinvite.CallIDEQ(callID), callinvite.InviteePubkeyEQ(invitee)).Exec(ctx)
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// ListValid returns unexpired invitations (the source of the ringing snapshot; whether the member is in the room is filtered by the caller).
func (repo *CallInvite) ListValid(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, now time.Time) ([]call.Invite, error) {
	es, err := repo.client(tx).Query().Where(
		callinvite.CallIDEQ(callID), callinvite.InviteDeadlineAtGT(ms(now))).All(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]call.Invite, 0, len(es))
	for _, e := range es {
		out = append(out, *inviteFromEnt(e))
	}
	return out, nil
}

// OfUser returns the user's invitation in a call (the source of inviteDeadlineAt in the active snapshot).
func (repo *CallInvite) OfUser(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID, user string) (*call.Invite, error) {
	return repo.Get(ctx, tx, callID, user)
}

// RefreshAll resets the deadline of all invitations of the call to a new value (the group activation time).
func (repo *CallInvite) RefreshAll(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, ddl time.Time) error {
	_, err := repo.client(tx).Update().Where(callinvite.CallIDEQ(callID)).
		SetInviteDeadlineAt(ms(ddl)).Save(ctx)
	return err
}

// ListCallsWithExpired returns the ids of calls that have **expired** invitations (de-duplicated).
// Only the call dimension is taken: which rows exactly is decided by DeleteExpired, which deletes them inside the transaction with the same time condition,
// so an item that was renewed by a legitimate re-invitation between the two queries is not still treated as expired.
func (repo *CallInvite) ListCallsWithExpired(ctx *apicontext.ApiContext, now time.Time, limit int) ([]string, error) {
	var rows []struct {
		CallID string `json:"call_id"`
	}
	err := repo.client(nil).Query().
		Where(callinvite.InviteDeadlineAtLTE(ms(now))).
		Limit(limit).
		GroupBy(callinvite.FieldCallID).
		Scan(ctx, &rows)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, r.CallID)
	}
	return out, nil
}

// DeleteExpired deletes all expired invitations of the call and returns the number of deleted rows.
//
// ⚠️ The condition `invite_deadline_at <= now` must not be dropped: after an invitation expires it is **allowed** to be invited again
// (InviteRepo.Refresh exists for exactly this and revives only expired rows). If a legitimate re-invitation happens between the scan finding
// the expiry and the cleanup, an unconditional delete would erase the new invitation that has just taken effect, and on the user's side
// the ringing would stop silently after a few seconds with no event to explain it. With the condition, a renewed row does not match.
func (repo *CallInvite) DeleteExpired(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, now time.Time) (int, error) {
	return repo.client(tx).Delete().Where(
		callinvite.CallIDEQ(callID),
		callinvite.InviteDeadlineAtLTE(ms(now)),
	).Exec(ctx)
}

// ExpiredRinging returns invitees whose invitation expired and who never accepted (ring timeout -> missed-call notice). It must be called with DeleteExpired
// in the same transaction and with the same now, so that both see the same batch of rows.
func (repo *CallInvite) ExpiredRinging(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, now time.Time) ([]string, error) {
	es, err := repo.client(tx).Query().Where(
		callinvite.CallIDEQ(callID),
		callinvite.InviteDeadlineAtLTE(ms(now)),
		callinvite.Or(callinvite.AcceptedAtIsNil(), callinvite.AcceptedAtEQ(0)),
	).All(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(es))
	for _, e := range es {
		out = append(out, inviteFromEnt(e).InviteePubkey)
	}
	return out, nil
}
