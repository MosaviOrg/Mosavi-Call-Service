package repo

import (
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call"
	entcall "github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call/callinvite"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call/callsession"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// CallSession is the data access of the call_sessions table.
// Session convergence rules (the sessions of one user converge per participant):
// 1. left arrives first -> insert a LEFT tombstone, and a late joined for the same session is only deduplicated and does not revive it;
// 2. an old and a new JOINED of the same user conflict -> compare by (joined_at, session_id) and set the older one to SUPERSEDED;
// 3. left closes only the session it carries and does not delete a newer session of that user.
type CallSession struct {
	db *infra.CallClient
}

func NewCallSession(db *infra.CallClient) *CallSession {
	return &CallSession{db: db}
}

func (repo *CallSession) BeginTransaction(ctx *apicontext.ApiContext) (*ent_call.Tx, error) {
	return repo.db.BeginTransaction(ctx)
}

func (repo *CallSession) client(tx *ent_call.Tx) *ent_call.CallSessionClient {
	if tx != nil {
		return tx.CallSession
	}
	return repo.db.CallSession
}

type JoinOutcome struct {
	BecameJoined   bool   // this fact left the user JOINED (including replacing an old connection)
	SupersededOld  string // id of the old session set to SUPERSEDED (empty = none)
	AlreadyPresent bool   // the user already had a JOINED session before (this one is a replacement or a duplicate)
}

// ApplyJoined applies a participant.joined fact.
func (repo *CallSession) ApplyJoined(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID, userID, sessionID string, joinedAt time.Time) (JoinOutcome, error) {
	var out JoinOutcome
	c := repo.client(tx)

	// A row already exists for the same session: a late joined for LEFT/SUPERSEDED is only deduplicated, and for JOINED it is a duplicate delivery.
	existing, err := c.Query().Where(
		callsession.CallIDEQ(callID), callsession.SessionIDEQ(sessionID)).Only(ctx)
	if err == nil {
		out.BecameJoined = existing.SessionState == string(call.SessionJoined)
		out.AlreadyPresent = out.BecameJoined
		return out, nil
	}
	if !ent_call.IsNotFound(err) {
		return out, err
	}

	// The user already has a JOINED session -> decide old vs new by (joined_at, session_id).
	old, err := c.Query().Where(
		callsession.CallIDEQ(callID),
		callsession.UserPubkeyEQ(userID),
		callsession.SessionStateEQ(string(call.SessionJoined))).Only(ctx)
	switch {
	case ent_call.IsNotFound(err):
		_, err = c.Create().
			SetCallID(callID).SetUserPubkey(userID).SetSessionID(sessionID).
			SetSessionState(string(call.SessionJoined)).SetJoinedAt(joinedAt.UnixMilli()).
			Save(ctx)
		out.BecameJoined = err == nil
		return out, err
	case err != nil:
		return out, err
	}

	out.AlreadyPresent = true
	oldJoined := int64(0)
	if old.JoinedAt != nil {
		oldJoined = *old.JoinedAt
	}
	newer := joinedAt.UnixMilli() > oldJoined ||
		(joinedAt.UnixMilli() == oldJoined && sessionID > old.SessionID)
	if !newer {
		// A late old connection: stored as SUPERSEDED and does not affect the existing JOINED.
		_, err = c.Create().
			SetCallID(callID).SetUserPubkey(userID).SetSessionID(sessionID).
			SetSessionState(string(call.SessionSuperseded)).SetJoinedAt(joinedAt.UnixMilli()).
			Save(ctx)
		return out, err
	}
	// A new connection replaces the old one (the server does not eject the old connection: the old connection leaves through a cooperative client leave, see stream.Eject).
	if _, err = c.UpdateOne(old).SetSessionState(string(call.SessionSuperseded)).Save(ctx); err != nil {
		return out, err
	}
	if _, err = c.Create().
		SetCallID(callID).SetUserPubkey(userID).SetSessionID(sessionID).
		SetSessionState(string(call.SessionJoined)).SetJoinedAt(joinedAt.UnixMilli()).
		Save(ctx); err != nil {
		return out, err
	}
	out.BecameJoined = true
	out.SupersededOld = old.SessionID
	return out, nil
}

type LeftOutcome struct {
	UserID         string // the user this session belongs to (for a tombstone, the user carried by the fact)
	ClosedJoined   bool   // this fact closed a JOINED row into LEFT
	HasNewerJoined bool   // the user still has another JOINED session (replacement scenario, must not advance the state)
}

// ApplyLeft applies a participant.left fact; when the session does not exist a LEFT tombstone is inserted.
func (repo *CallSession) ApplyLeft(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID, userID, sessionID string, leftAt time.Time) (LeftOutcome, error) {
	out := LeftOutcome{UserID: userID}
	c := repo.client(tx)

	existing, err := c.Query().Where(
		callsession.CallIDEQ(callID), callsession.SessionIDEQ(sessionID)).Only(ctx)
	switch {
	case ent_call.IsNotFound(err):
		// left arrives first: insert a tombstone, and a late joined for the same session can only be deduplicated.
		if userID == "" {
			return out, nil // an orphan left without ownership information, ignored
		}
		if _, err := c.Create().
			SetCallID(callID).SetUserPubkey(userID).SetSessionID(sessionID).
			SetSessionState(string(call.SessionLeft)).SetLeftAt(leftAt.UnixMilli()).
			Save(ctx); err != nil {
			return out, err
		}
	case err != nil:
		return out, err
	default:
		out.UserID = trimPad(existing.UserPubkey)
		if existing.SessionState == string(call.SessionJoined) {
			if _, err := c.UpdateOne(existing).
				SetSessionState(string(call.SessionLeft)).SetLeftAt(leftAt.UnixMilli()).
				Save(ctx); err != nil {
				return out, err
			}
			out.ClosedJoined = true
		} else if existing.LeftAt == nil {
			// SUPERSEDED/LEFT: only left_at is filled in, the state machine is not affected.
			if _, err := c.UpdateOne(existing).SetLeftAt(leftAt.UnixMilli()).Save(ctx); err != nil {
				return out, err
			}
		}
	}

	newer, err := c.Query().Where(
		callsession.CallIDEQ(callID),
		callsession.UserPubkeyEQ(out.UserID),
		callsession.SessionStateEQ(string(call.SessionJoined))).Exist(ctx)
	out.HasNewerJoined = newer
	return out, err
}

// JoinedUsers returns the set of users in the room (number of people in the room = number of distinct user_pubkey with JOINED).
func (repo *CallSession) JoinedUsers(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string) (map[string]int64, error) {
	es, err := repo.client(tx).Query().Where(
		callsession.CallIDEQ(callID),
		callsession.SessionStateEQ(string(call.SessionJoined))).All(ctx)
	if err != nil {
		return nil, err
	}
	out := map[string]int64{}
	for _, e := range es {
		user := trimPad(e.UserPubkey)
		at := int64(0)
		if e.JoinedAt != nil {
			at = *e.JoinedAt
		}
		if at > out[user] {
			out[user] = at
		}
	}
	return out, nil
}

// SessionIDsOf returns all session ids known for the call (including LEFT/SUPERSEDED).
// Used by reconciliation to check which call a snapshot participant belongs to: the provider does not truncate session ids, so a match shows that the participant
// belongs to this call (even if its identity field was truncated beyond recognition).
func (repo *CallSession) SessionIDsOf(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string) (map[string]bool, error) {
	es, err := repo.client(tx).Query().Where(callsession.CallIDEQ(callID)).All(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[string]bool, len(es))
	for _, e := range es {
		out[e.SessionID] = true
	}
	return out, nil
}

// SessionSpan is the in-room interval of one session (used to compute the real call duration).
type SessionSpan struct {
	User     string
	JoinedAt int64 // 0 = no join time (a tombstone where left arrived first)
	LeftAt   int64 // 0 = never recorded as leaving the room (still in the room when the call ended, or the leave fact never arrived)
}

// SessionsOf returns all session intervals of the call, including LEFT/SUPERSEDED:
// the duration is computed from the overlap of "having been in the room together" and does not depend on whether they are in the room now.
func (repo *CallSession) SessionsOf(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string) ([]SessionSpan, error) {
	es, err := repo.client(tx).Query().Where(callsession.CallIDEQ(callID)).All(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]SessionSpan, 0, len(es))
	for _, e := range es {
		span := SessionSpan{User: trimPad(e.UserPubkey)}
		if e.JoinedAt != nil {
			span.JoinedAt = *e.JoinedAt
		}
		if e.LeftAt != nil {
			span.LeftAt = *e.LeftAt
		}
		out = append(out, span)
	}
	return out, nil
}

// BusyElsewhere returns, among users, the users who are "busy" -> the callID occupying them (excluding callID itself).
// Unified busy criteria; the user is busy if any one holds:
//
//	(1) has a JOINED session in any non-terminal call (the join facts of 1v1 and group both live in call_sessions);
//	(2) is the caller or callee of a non-terminal 1v1 call (from CREATING on);
//	(3) holds a valid group invitation (ringing, or accepted but not yet in the room; the row stays after the terminal state until the scan cleans it, so the call state must be checked again);
//	(4) is the initiator of a group call that is still CREATING.
//
// Only persisted facts are used, with no real-time probing; when one person matches several calls the one matched first is kept.
func (repo *CallSession) BusyElsewhere(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, users []string, now time.Time) (map[string]string, error) {
	busy := map[string]string{}
	if len(users) == 0 {
		return busy, nil
	}
	callClient := repo.db.Call
	inviteClient := repo.db.CallInvite
	if tx != nil {
		callClient, inviteClient = tx.Call, tx.CallInvite
	}
	activeIDs := func(ids []string) (map[string]bool, error) {
		out := map[string]bool{}
		if len(ids) == 0 {
			return out, nil
		}
		active, err := callClient.Query().Where(
			entcall.IDIn(ids...), entcall.StateIn(activeStates...)).IDs(ctx)
		for _, id := range active {
			out[id] = true
		}
		return out, err
	}
	mark := func(usersOf map[string][]string) error {
		ids := make([]string, 0, len(usersOf))
		for cid := range usersOf {
			ids = append(ids, cid)
		}
		active, err := activeIDs(ids)
		if err != nil {
			return err
		}
		for cid, us := range usersOf {
			if !active[cid] {
				continue
			}
			for _, u := range us {
				if _, done := busy[u]; !done {
					busy[u] = cid
				}
			}
		}
		return nil
	}

	// ① JOINED session
	ses, err := repo.client(tx).Query().Where(
		callsession.UserPubkeyIn(users...),
		callsession.SessionStateEQ(string(call.SessionJoined)),
		callsession.CallIDNEQ(callID)).All(ctx)
	if err != nil {
		return nil, err
	}
	usersOf := map[string][]string{}
	for _, e := range ses {
		usersOf[e.CallID] = append(usersOf[e.CallID], trimPad(e.UserPubkey))
	}
	if err := mark(usersOf); err != nil {
		return nil, err
	}

	// (2) 1v1 caller / callee and (4) group initiator while CREATING (one query)
	cs, err := callClient.Query().Where(
		entcall.IDNEQ(callID),
		entcall.StateIn(activeStates...),
		entcall.Or(
			entcall.And(entcall.CallTypeEQ(string(call.CallTypeOneToOne)),
				entcall.Or(entcall.CallerPubkeyIn(users...), entcall.CalleePubkeyIn(users...))),
			entcall.And(entcall.CallTypeEQ(string(call.CallTypeGroup)),
				entcall.StateEQ(string(call.StateCreating)), entcall.CallerPubkeyIn(users...)),
		)).All(ctx)
	if err != nil {
		return nil, err
	}
	want := map[string]bool{}
	for _, u := range users {
		want[u] = true
	}
	for _, e := range cs {
		callee := ""
		if e.CalleePubkey != nil {
			callee = *e.CalleePubkey
		}
		for _, u := range []string{trimPad(e.CallerPubkey), trimPad(callee)} {
			if _, done := busy[u]; want[u] && !done {
				busy[u] = e.ID
			}
		}
	}

	// (3) valid group invitations
	invs, err := inviteClient.Query().Where(
		callinvite.InviteePubkeyIn(users...),
		callinvite.InviteDeadlineAtGT(now.UnixMilli()),
		callinvite.CallIDNEQ(callID)).All(ctx)
	if err != nil {
		return nil, err
	}
	usersOf = map[string][]string{}
	for _, e := range invs {
		usersOf[e.CallID] = append(usersOf[e.CallID], trimPad(e.InviteePubkey))
	}
	if err := mark(usersOf); err != nil {
		return nil, err
	}
	return busy, nil
}

// JoinedSessionOf returns the session id the user is currently JOINED with (empty if none).
func (repo *CallSession) JoinedSessionOf(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID, userID string) (string, error) {
	e, err := repo.client(tx).Query().Where(
		callsession.CallIDEQ(callID),
		callsession.UserPubkeyEQ(userID),
		callsession.SessionStateEQ(string(call.SessionJoined))).Only(ctx)
	if ent_call.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return e.SessionID, nil
}
