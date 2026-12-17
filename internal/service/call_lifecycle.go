package service

import (
	"errors"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/repo"
)

// AcceptCall is the **only entry point** for getting credentials to join the room, shared by 1v1 and group (API-002).
//
// The server dispatches by the chatType of the call itself and the client sends no type: the difference between the two sides is only in the server arbitration
// (1v1 contends, group does not), and the client action is exactly the same: get credentials and join the room.
//
// 1v1 arbitration order: permission -> terminal state -> RINGING CAS -> ANSWERED resend from this device / already answered on another device -> everything else cannot be accepted.
func (s *Service) AcceptCall(ctx *apicontext.ApiContext, actor Actor, callID string) (*Result, *xerror.BizError) {
	now := s.now()
	joinDDL := now.Add(s.timers.Join)
	var p pending

	tx, err := s.CallRepo.BeginTransaction(ctx)
	if err != nil {
		return nil, internalErr(err)
	}
	defer func() { _ = tx.Rollback() }()

	c, err := s.CallRepo.Lock(ctx, tx, callID)
	if err != nil {
		if errors.Is(err, repo.ErrNotFound) {
			return nil, xerror.Errf(xerror.CodeCallStateInvalid, "call not found")
		}
		return nil, internalErr(err)
	}

	if c.CallType == call.CallTypeGroup {
		r, be := s.acceptGroup(ctx, tx, actor, c, now, &p)
		if be != nil {
			return nil, be
		}
		if err := tx.Commit(); err != nil {
			return nil, internalErr(err)
		}
		s.flush(ctx, &p)
		return r, nil
	}

	if c.CalleePubkey != actor.Pubkey {
		return nil, xerror.Errf(xerror.CodeCallStateInvalid, "not the callee").WithCall(c)
	}

	switch {
	case c.State.Terminal():
		return nil, xerror.Errf(xerror.CodeCallStateInvalid, "call already ended").WithCall(c)

	case c.State == call.StateRinging:
		ver, ok, err := s.CallRepo.AcceptCAS(ctx, tx, callID, actor.DeviceID, joinDDL, now)
		if err != nil {
			return nil, internalErr(err)
		}
		if !ok {
			return nil, internalErr(errConcurrent)
		}
		if err := s.insertTransition(ctx, tx, callID, ver, call.StateRinging, call.StateAnswered,
			"accept", call.SourceAPI, actor.Pubkey, actor.DeviceID, "", now); err != nil {
			return nil, internalErr(err)
		}
		c.State, c.StateVersion, c.JoinDeadlineAt = call.StateAnswered, ver, joinDDL.UnixMilli()
		// Stop ringing: the callee's other devices only. state = ANSWERED in the payload means "answered on another device, the call is still going on",
		// from which the client stops ringing and **must not record a missed call**.
		p.add([]string{c.CalleePubkey}, actor.DeviceID, evEnd(c, call.StateAnswered, c.StateVersion, now.UnixMilli(), snapView{}))
		// The callee's other devices are still ringing -> cancel push (excluding the accepting device, which is in the call)
		addRingCancel(&p, []string{c.CalleePubkey}, actor.DeviceID, c, call.StateAnswered, c.StateVersion, now.UnixMilli(), snapView{})

	case c.State == call.StateAnswered && c.AcceptedDeviceID == actor.DeviceID &&
		c.JoinDeadlineAt > now.UnixMilli():
		// This is a **resend after a lost response**, not a crash recovery channel. The window is tightened to the join deadline: a resend can only
		// happen while the process is alive, and the entry on the cold-start side is already blocked by "the active snapshot does not return ANSWERED".
		// A crash after accepting is always handled as the call being over, with no re-entry.
		ver, ok, err := s.CallRepo.ReissueJoinWindow(ctx, tx, callID, actor.DeviceID, joinDDL, now)
		if err != nil {
			return nil, internalErr(err)
		}
		if !ok {
			return nil, internalErr(errConcurrent)
		}
		if err := s.insertTransition(ctx, tx, callID, ver, c.State, c.State,
			"reissue_join", call.SourceAPI, actor.Pubkey, actor.DeviceID, "", now); err != nil {
			return nil, internalErr(err)
		}
		c.StateVersion, c.JoinDeadlineAt = ver, joinDDL.UnixMilli()

	case c.State == call.StateAnswered && c.AcceptedDeviceID == actor.DeviceID:
		// This device accepted, but the join deadline has passed: handled as "a crash after accepting", no re-entry.
		return nil, xerror.Errf(xerror.CodeCallStateInvalid, "join deadline passed").WithCall(c)

	case c.State == call.StateAnswered:
		return nil, xerror.Errf(xerror.CodeCallAlreadyAnswered, "answered on another device").WithCall(c)

	default: // CONNECTED and the creation-phase states
		return nil, xerror.Errf(xerror.CodeCallStateInvalid, "call not acceptable").WithCall(c)
	}

	cred, err := s.provider.IssueCredential(ctx, mediaprovider.RoomRef{Name: callID, URL: c.RoomURL},
		actor.Pubkey, s.credentialTTL(c.RoomExpAt))
	if err != nil {
		return nil, internalErr(err)
	}
	data := credentialData(c, cred, c.StateVersion)
	data["joinDeadlineAt"] = s.clientDeadline(c.JoinDeadlineAt)
	r, err := newResult(data)
	if err != nil {
		return nil, internalErr(err)
	}
	if err := tx.Commit(); err != nil {
		return nil, internalErr(err)
	}
	s.flush(ctx, &p)
	return r, nil
}

// termination describes one terminal transition and its event surface.
type termination struct {
	to      call.State
	reason  call.EndReason
	endedAt int64 // media end time (ms), 0 = not yet arrived
	source  call.TransitionSource
	actorPk string
	actorDv string
	srcID   string
	// When note is non-empty it replaces reason in the reason column of the transition audit (end_reason is still reason):
	// used to tell different triggers of the same terminal reason apart, e.g. a redial from the same device cancelling the old call (caller_redial).
	note string
}

// terminate executes the fixed action sequence of a terminal state inside a transaction that already holds the row lock:
// conditional transition -> transition record -> release slots -> room deletion task -> write the Nostr task inside the publish window.
func (s *Service) terminate(ctx *apicontext.ApiContext, tx *ent_call.Tx, c *call.Call, t termination, now time.Time) (int64, bool, error) {
	if t.endedAt == 0 {
		// The terminal moment is the business end time, and ended_at must be persisted in the same transaction as the terminal state. Without it, paths such as /end
		// carried no endedAt and waited for meeting.ended to backfill it, while the Nostr task is enqueued in the same transaction and the
		// worker (2s tick) almost always beats the backfill (the webhook comes only about 2s after the room is deleted), reads EndedAt=0,
		// and the call duration gate judges 0, so the published records of connected 1v1 calls
		// would carry a duration of 0.
		t.endedAt = now.UnixMilli()
	}
	ver, ok, err := s.CallRepo.Terminate(ctx, tx, c, t.to, t.reason, t.endedAt, now)
	if err != nil || !ok {
		return 0, ok, err
	}
	auditReason := string(t.reason)
	if t.note != "" {
		auditReason = t.note
	}
	if err := s.insertTransition(ctx, tx, c.CallID, ver, c.State, t.to, auditReason,
		t.source, t.actorPk, t.actorDv, t.srcID, now); err != nil {
		return 0, false, err
	}
	if c.CallType == call.CallTypeOneToOne {
		if err := s.SlotRepo.DeleteByCall(ctx, tx, c.CallID); err != nil {
			return 0, false, err
		}
	}
	if c.RoomURL != "" {
		if err := s.RoomDeleteRepo.Enqueue(ctx, tx, c.CallID, c.CallID, now); err != nil {
			return 0, false, err
		}
	}
	if call.ReachedPublishWindow(c.State) {
		if err := s.NostrTaskRepo.Enqueue(ctx, tx, c.CallID, call.RecordEnded, now); err != nil {
			return 0, false, err
		}
	}
	// The in-memory record is cleared before the transaction commits: if it rolls back, the only cost is 3 extra hint quotas for that call.
	s.forgetHint(c.CallID)
	return ver, true, nil
}

// insertTransition writes a transition audit row (in the same transaction as the state update) and logs one timing line [Timing] transition:
// sincePrevMs = time since the previous transition, sinceCreateMs = time since the call was created. Filtering by from->to gives the latency of each stage:
// CREATING->CALLER_JOINING (room creation), CALLER_JOINING->RINGING (caller joins the room), RINGING->ANSWERED (accept),
// ANSWERED->CONNECTED (callee joins the room), and source tells which channel advanced it: webhook / hint (presence) / deadline.
// The log is written before the commit: in the rare case of a failed commit a line without a matching record remains (the transition table is authoritative).
func (s *Service) insertTransition(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, versionAfter int64,
	from, to call.State, reason string, source call.TransitionSource,
	actorPubkey, actorDeviceID, sourceID string, now time.Time) error {
	if err := s.TransitionRepo.Insert(ctx, tx, callID, versionAfter, from, to, reason, source,
		actorPubkey, actorDeviceID, sourceID, now); err != nil {
		return err
	}
	sincePrev, sinceCreate, err := s.TransitionRepo.Timing(ctx, tx, callID, versionAfter, now)
	if err != nil {
		return nil // affects logs only, not the transition
	}
	log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
		WithFields(log.String("callId", callID)).
		Infof("[Timing] transition staged (in the transaction, not yet committed) from=%s to=%s reason=%s source=%s version=%d sincePrevMs=%d sinceCreateMs=%d",
			from, to, reason, source, versionAfter, sincePrev, sinceCreate)
	return nil
}

// EndCall: the unified termination endpoint (API-003).
// The client sends neither action nor reason, and the server decides by state + role + device.
//
// The response data is always the empty object {}: the terminal state, endReason and endedAt are persisted on the server only, and the client converges its local UI through the
// downlink event call.end. endedAt holds only after the provider's session-ended event,
// so this response cannot give a final value, and it is better to give none than a value that will change.
func (s *Service) EndCall(ctx *apicontext.ApiContext, actor Actor, callID string) (*Result, *xerror.BizError) {
	now := s.now()
	var p pending

	tx, err := s.CallRepo.BeginTransaction(ctx)
	if err != nil {
		return nil, internalErr(err)
	}
	defer func() { _ = tx.Rollback() }()

	c, err := s.CallRepo.Lock(ctx, tx, callID)
	if err != nil {
		if errors.Is(err, repo.ErrNotFound) {
			return nil, xerror.Errf(xerror.CodeCallStateInvalid, "call not found")
		}
		return nil, internalErr(err)
	}

	if c.CallType == call.CallTypeGroup {
		if be := s.endGroup(ctx, tx, actor, c, now, &p); be != nil {
			return nil, be
		}
		if err := tx.Commit(); err != nil {
			return nil, internalErr(err)
		}
		s.flush(ctx, &p)
		return emptyResult()
	}

	if actor.Pubkey != c.CallerPubkey && actor.Pubkey != c.CalleePubkey {
		return nil, xerror.Errf(xerror.CodeCallStateInvalid, "not a participant").WithCall(c)
	}
	isCaller := actor.Pubkey == c.CallerPubkey

	var t termination
	switch {
	case c.State.Terminal():
		return nil, xerror.Errf(xerror.CodeCallStateInvalid, "call already ended").WithCall(c)

	case c.State == call.StateRinging && !isCaller:
		t = termination{to: call.StateRejected, reason: call.ReasonReject}

	case (c.State == call.StateCreating || c.State == call.StateCallerJoining || c.State == call.StateRinging) && isCaller:
		t = termination{to: call.StateCanceled, reason: call.ReasonCancel}

	case c.State == call.StateAnswered || c.State == call.StateConnected:
		// The callee can end only from the accepting device (boundary).
		if !isCaller && actor.DeviceID != c.AcceptedDeviceID {
			return nil, xerror.Errf(xerror.CodeCallStateInvalid, "only accepted device may end").WithCall(c)
		}
		// hangup / network decision: the initiator session has already left the room -> network.
		reason := call.ReasonHangup
		joinedSess, err := s.SessionRepo.JoinedSessionOf(ctx, tx, callID, actor.Pubkey)
		if err != nil {
			return nil, internalErr(err)
		}
		if c.State == call.StateConnected && joinedSess == "" {
			reason = call.ReasonNetwork
		}
		t = termination{to: call.StateEnded, reason: reason}

	default:
		return nil, xerror.Errf(xerror.CodeCallStateInvalid, "call not endable").WithCall(c)
	}

	t.source, t.actorPk, t.actorDv = call.SourceAPI, actor.Pubkey, actor.DeviceID
	ver, ok, err := s.terminate(ctx, tx, c, t, now)
	if err != nil {
		return nil, internalErr(err)
	}
	if !ok {
		return nil, xerror.Errf(xerror.CodeCallStateInvalid, "concurrent state change").WithCall(c)
	}

	// End event: all devices of both parties (devices in the room end immediately through the SDK, and the event is self-contained and idempotent, deduplicated by version).
	addDMEnd(&p, c, t.to, ver, now.UnixMilli(), t.actorDv)

	if err := tx.Commit(); err != nil {
		return nil, internalErr(err)
	}
	s.flush(ctx, &p)
	return emptyResult()
}

// emptyResult is the response body of /end and /invite: always {}.
func emptyResult() (*Result, *xerror.BizError) {
	return newResultOrInternal(map[string]any{})
}

// endGroup decides /end of a group call. The client does not distinguish actions and calls this one endpoint:
//
//	initiator during CREATING -> the whole call ends (cancel the room creation: nobody has joined yet, the call has never started, no Nostr)
//	member in the room (including the initiator) -> only the person leaves the room (the group call state does not change); the actual leave is
//	                      confirmed by the participant.left that follows, and the call finally converges through the empty-room grace period
//	initiator, and the first invitee has not joined the room yet -> the whole call ENDED(caller_left) (see endIfCallerLeftBeforeFirstInvitee)
//	invited member not in the room -> only the person's own invitation is cleared (decline), the group call state does not change
//
// A group call is a meeting room bound to the group_id and has **no initiator privilege** (the existing behaviour
// also looks only at headcount). "initiator hangs up -> the whole call ends" is deliberately not implemented:
// it would make the room deletion task kick everyone else out of the room as soon as
// the initiator hangs up.
//
// The caller holds the row lock and is responsible for committing.
func (s *Service) endGroup(ctx *apicontext.ApiContext, tx *ent_call.Tx, actor Actor,
	c *call.Call, now time.Time, p *pending) *xerror.BizError {
	if c.State.Terminal() {
		return xerror.Errf(xerror.CodeCallStateInvalid, "call already ended").WithCall(c)
	}

	// Only the initiator during CREATING (nobody in the room yet) can end the whole call: that is "cancelling the room creation", not hanging up.
	// After activation the initiator is treated like any other member in the room and takes the branches below.
	if actor.Pubkey == c.CallerPubkey && c.State == call.StateCreating {
		t := termination{
			to: call.StateEnded, reason: call.ReasonHangup,
			source: call.SourceAPI, actorPk: actor.Pubkey, actorDv: actor.DeviceID,
		}
		ver, ok, err := s.terminate(ctx, tx, c, t, now)
		if err != nil {
			return internalErr(err)
		}
		if !ok {
			return xerror.Errf(xerror.CodeCallStateInvalid, "concurrent state change").WithCall(c)
		}
		members, err := s.conv.GroupMembers(ctx, c.GroupID)
		if err != nil {
			members = nil // when the member table cannot be obtained notifications simply cannot be sent, and the terminal state is not blocked
		}
		p.add(members, "", evEnd(c, call.StateEnded, ver, now.UnixMilli(), snapView{}))
		return nil
	}

	joinedSess, err := s.SessionRepo.JoinedSessionOf(ctx, tx, c.CallID, actor.Pubkey)
	if err != nil {
		return internalErr(err)
	}
	if joinedSess != "" {
		// A member in the room leaves: the server does not change the group call state; the real leave fact is confirmed by participant.left,
		// and after the last person leaves it converges through the empty-room grace period. This endpoint only lets the server "know the intent immediately",
		// and in a dropped-connection scenario without this step the webhook is still the fallback. The only exception: the initiator leaves before the first invitee joins the room,
		// and the whole call ends on the spot without waiting for the webhook, so the ringing of the invitees stops at once.
		if err := s.endIfCallerLeftBeforeFirstInvitee(ctx, tx, c, actor.Pubkey,
			call.SourceAPI, actor.Pubkey, actor.DeviceID, "", now, p); err != nil {
			return internalErr(err)
		}
		return nil
	}

	inv, err := s.InviteRepo.Get(ctx, tx, c.CallID, actor.Pubkey)
	if err != nil || !inv.ValidAt(now) {
		return xerror.Errf(xerror.CodeCallStateInvalid, "no valid invite").WithCall(c)
	}
	if _, err := s.InviteRepo.Delete(ctx, tx, c.CallID, actor.Pubkey); err != nil {
		return internalErr(err)
	}
	ver, ok, err := s.CallRepo.BumpVersion(ctx, tx, c.CallID)
	if err != nil {
		return internalErr(err)
	}
	if !ok {
		return internalErr(errConcurrent)
	}
	if err := s.insertTransition(ctx, tx, c.CallID, ver, c.State, c.State,
		"invite_declined", call.SourceAPI, actor.Pubkey, actor.DeviceID, "", now); err != nil {
		return internalErr(err)
	}
	// Stop ringing: state is still ACTIVE, from which the client knows "the call is still going, the person is merely no longer an invitee",
	// and keeps the banner.
	members, err := s.groupMembers(ctx, tx, c, now.UnixMilli())
	if err != nil {
		return internalErr(err)
	}
	v := snapView{members: members}
	p.add([]string{actor.Pubkey}, "", evEnd(c, c.State, ver, now.UnixMilli(), v))
	// Still ringing (not accepted) when declining -> cancel push to the person's other devices (excluding the declining device, whose local incoming call has ended),
	// with a payload identical to the call.end of the same version above
	if inv.AcceptedAt == 0 {
		addRingCancel(p, []string{actor.Pubkey}, actor.DeviceID, c, c.State, ver, now.UnixMilli(), v)
	}
	// A decline may withdraw the last valid invitation: when the initiator is left alone in the room it enters the grace period as an empty room.
	if err := s.enterEmptyGraceIfDue(ctx, tx, c, call.SourceAPI, actor.Pubkey, actor.DeviceID, "", now); err != nil {
		return internalErr(err)
	}
	// A decline removes the person from members[] -> refresh the banner of the whole group. It is refreshed even when entering the grace period: the banner is still shown on the conversation page,
	// so the list must be accurate (otherwise an ACTIVE guard would swallow it here and the whole group would see a wrong list for up to 60s).
	if err := s.refreshGroupBanner(ctx, tx, c, "members_changed", call.SourceAPI, actor.Pubkey, actor.DeviceID, "", now, p); err != nil {
		return internalErr(err)
	}
	return nil
}
