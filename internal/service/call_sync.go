package service

import (
	"errors"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/logmask"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/repo"
)

// JoinedHint: the trigger for early verification after the joined callback of the client SDK (API-006).
// A hint is not a fact and does not change state: it is only a signal that "it is worth verifying now"; state transitions are still driven only by verified
// room facts and converge on the same conditional update as the webhook / the final judgement on deadline.
//
// The verification timing follows the configuration (Service.hintVerifyDelay):
//   - 0 (media.HintVerifyDelayMs negative): query the snapshot synchronously, and the response already carries the advanced state.
//   - >0 (the Stream default): not queried inside the request. The Stream joined webhook usually arrives about 0.3s after the client joined callback,
//     while its snapshot needs two outbound calls, GetCall + QueryCallParticipants; doing it synchronously is mostly wasted
//     and adds those two round trips to the hint response. Verification is therefore delayed: if on expiry the call is still in a state that can advance
//     (the webhook did not arrive / was lost) the snapshot is queried and the step made up; if it has already advanced, no outbound call is made. The response returns the current state.
func (s *Service) JoinedHint(ctx *apicontext.ApiContext, actor Actor, callID string) (*Result, *xerror.BizError) {
	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
		WithFields(log.String("callId", callID))
	c, err := s.CallRepo.Get(ctx, nil, callID)
	if err != nil {
		if !errors.Is(err, repo.ErrNotFound) {
			// Answered like a missing call (unchanged); the read failure itself is logged here.
			logger.Warnf("[Call] hint: reading the call failed, answered as not found: %s", log.SafeErr(err))
		}
		return nil, xerror.Errf(xerror.CodeCallStateInvalid, "call not found")
	}

	applicable := hintApplicable(c, actor)
	switch {
	case !applicable:
		logger.Debugf("[Call] hint skipped (not applicable) state=%s", c.State)
	case !s.hintAllowed(callID):
		logger.Debugf("[Call] hint skipped (in flight / quota) state=%s", c.State)
	case s.hintVerifyDelay > 0:
		logger.Debugf("[Call] hint deferred verifyInMs=%d state=%s", s.hintVerifyDelay.Milliseconds(), c.State)
		bg := ctx.Detach()
		time.AfterFunc(s.hintVerifyDelay, func() {
			log.Protect(logger, "[Call] deferred hint verify", func() { s.deferredHintVerify(bg, actor, callID) })
		})
	default:
		s.verifyHint(ctx, c, "sync")
		s.hintDone(callID)
	}

	cur, err := s.CallRepo.Get(ctx, nil, callID)
	if err != nil {
		return nil, internalErr(err)
	}
	return newResultOrInternal(map[string]any{
		"state":        cur.State,
		"stateVersion": cur.StateVersion,
	})
}

// hintApplicable: a hint is meaningful only in the two states that "wait for the first person to join the room".
func hintApplicable(c *call.Call, actor Actor) bool {
	return (c.CallType == call.CallTypeOneToOne && c.State == call.StateCallerJoining && c.CallerPubkey == actor.Pubkey) ||
		(c.CallType == call.CallTypeGroup && c.State == call.StateCreating && c.RoomURL != "")
}

// deferredHintVerify: the expiry callback of the delayed verification. It reads the database first: if the webhook has already advanced the call, no outbound call is made.
func (s *Service) deferredHintVerify(ctx *apicontext.ApiContext, actor Actor, callID string) {
	defer s.hintDone(callID)
	c, err := s.CallRepo.Get(ctx, nil, callID)
	if err != nil {
		if !errors.Is(err, repo.ErrNotFound) {
			log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).WithFields(log.String("callId", callID)).
				Warnf("[Call] hint deferred verify: reading the call failed, verify skipped: %s", log.SafeErr(err))
		}
		return
	}
	if !hintApplicable(c, actor) {
		log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
			WithFields(log.String("callId", callID)).
			Debugf("[Call] hint deferred verify skipped, already advanced state=%s", c.State)
		return
	}
	s.verifyHint(ctx, c, "deferred")
}

// verifyHint queries the snapshot once and makes up the positive step from the result; a failure degrades silently (back to the webhook and deadline paths,
// a hint is purely an acceleration). Every result leaves one log line (mode / duration / state before and after the advance), used to measure the real benefit of hints.
func (s *Service) verifyHint(ctx *apicontext.ApiContext, c *call.Call, mode string) {
	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
		WithFields(log.String("callId", c.CallID))
	start := time.Now()
	snap, err := s.provider.Snapshot(ctx, mediaprovider.RoomRef{Name: c.CallID})
	snapMs := time.Since(start).Milliseconds()
	if err != nil {
		logger.Infof("[Call] hint verify mode=%s snapshot failed (webhook and deadline paths remain) snapMs=%d: %s", mode, snapMs, log.SafeErr(err))
		return
	}
	// Verification passed -> exactly the same conditional transition as the final judgement on deadline.
	s.promoteOnPresence(ctx, c, snap)
	after := c.State
	if cur, err := s.CallRepo.Get(ctx, nil, c.CallID); err == nil {
		after = cur.State
	}
	logger.Infof("[Call] hint verify mode=%s roomExists=%t inRoom=%d from=%s to=%s snapMs=%d totalMs=%d",
		mode, snap.RoomExists, len(snap.Participants), c.State, after, snapMs, time.Since(start).Milliseconds())
}

func newResultOrInternal(data map[string]any) (*Result, *xerror.BizError) {
	r, err := newResult(data)
	if err != nil {
		return nil, internalErr(err)
	}
	return r, nil
}

// hintQuota is the number of hints used for one call and the time of first use (for the TTL sweep).
type hintQuota struct {
	n     int
	first time.Time
}

// hintQuotaTTL: a hint is meaningful only in CALLER_JOINING / group CREATING (seconds), so a rate-limit record older than it
// is certainly useless. On a terminal state this instance deletes it actively (forgetHint), and the TTL is the fallback for "the terminal state happened on another instance":
// with several instances a hint and the final judgement do not necessarily land on the same instance, and deleting only on terminal state would let this table grow monotonically.
const hintQuotaTTL = 10 * time.Minute

// hintAllowed: single-flight + a rate limit of 3 per call. It also sweeps expired rate-limit records along the way.
func (s *Service) hintAllowed(callID string) bool {
	now := time.Now()
	s.hintMu.Lock()
	defer s.hintMu.Unlock()
	for id, q := range s.hintCount {
		if now.Sub(q.first) > hintQuotaTTL && !s.hintFlight[id] {
			delete(s.hintCount, id)
		}
	}
	q := s.hintCount[callID]
	if s.hintFlight[callID] || q.n >= 3 {
		return false
	}
	if q.n == 0 {
		q.first = now
	}
	q.n++
	s.hintFlight[callID] = true
	s.hintCount[callID] = q
	return true
}

// forgetHint: after the call reaches a terminal state its hint rate-limit record is no longer useful (called by terminate).
func (s *Service) forgetHint(callID string) {
	s.hintMu.Lock()
	defer s.hintMu.Unlock()
	if !s.hintFlight[callID] {
		delete(s.hintCount, callID)
	}
}

func (s *Service) hintDone(callID string) {
	s.hintMu.Lock()
	defer s.hintMu.Unlock()
	delete(s.hintFlight, callID)
}

// promoteOnPresence makes up the positive step with a fresh snapshot (shared by hint and the final judgement on deadline):
// 1v1 caller in the room -> RINGING + incoming call; group first legitimate member in the room -> ACTIVE + initial notifications.
func (s *Service) promoteOnPresence(ctx *apicontext.ApiContext, c *call.Call, snap mediaprovider.Presence) {
	if !snap.RoomExists {
		return // a room that does not exist belongs to the final judgement and is left to the deadline / reconciliation path
	}
	// Member validation is an external call and is done outside the transaction.
	var seen []seenInRoom
	if c.CallType == call.CallTypeGroup {
		seen = s.legitSessions(ctx, c.GroupID, snap)
	}
	legitMember := len(seen) > 0
	now := s.now()
	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
		WithFields(log.String("callId", c.CallID))

	var p pending

	tx, err := s.CallRepo.BeginTransaction(ctx)
	if err != nil {
		logger.Warnf("[Call] promoteOnPresence failed step=begin: %s", log.SafeErr(err))
		return
	}
	defer func() { _ = tx.Rollback() }()

	locked, err := s.CallRepo.Lock(ctx, tx, c.CallID)
	if err != nil {
		logger.Warnf("[Call] promoteOnPresence failed step=lock: %s", log.SafeErr(err))
		return
	}
	switch {
	case locked.CallType == call.CallTypeOneToOne && locked.State == call.StateCallerJoining:
		if !snap.Has(locked.CallerPubkey) {
			return
		}
		ringDDL := now.Add(s.timers.Ring)
		ver, ok, err := s.CallRepo.PromoteToRinging(ctx, tx, c.CallID, ringDDL, now)
		if err != nil {
			logger.Warnf("[Call] promoteOnPresence failed step=promote: %s", log.SafeErr(err))
			return
		}
		if !ok {
			return
		}
		if err := s.insertTransition(ctx, tx, c.CallID, ver, call.StateCallerJoining, call.StateRinging,
			"caller_in_room", call.SourcePresence, "", "", "", now); err != nil {
			logger.Warnf("[Call] promoteOnPresence failed step=transition: %s", log.SafeErr(err))
			return
		}
		locked.State, locked.StateVersion = call.StateRinging, ver
		locked.RingDeadlineAt = ringDDL.UnixMilli()
		p.add([]string{locked.CalleePubkey}, "", evIncoming(locked, call.StateRinging, ver, now.UnixMilli(), snapView{}))

	case locked.CallType == call.CallTypeGroup && locked.State == call.StateCreating:
		if !legitMember {
			return
		}
		// First record the people in the room in the snapshot as sessions, then activate: only then does the members[] of the activation frame contain the caller.
		if err := s.recordSnapshotJoined(ctx, tx, c.CallID, seen, now); err != nil {
			logger.Warnf("[Call] promoteOnPresence failed step=record_joined: %s", log.SafeErr(err))
			return
		}
		if err := s.activateGroup(ctx, tx, locked, call.SourcePresence, &p); err != nil {
			logger.Warnf("[Call] promoteOnPresence failed step=activate: %s", log.SafeErr(err))
			return
		}

	default:
		return
	}

	if err := tx.Commit(); err != nil {
		logger.Warnf("[Call] promoteOnPresence failed step=commit: %s", log.SafeErr(err))
		return
	}
	s.flush(ctx, &p)
}

// groupRoomEmpty decides whether a group call meets the empty-room definition:
// **in the room <= 1 person and no valid invitation**. When the last person is alone and nobody is being invited in, this room
// in fact cannot expect new participants and is treated the same as an empty room with zero people, without waiting for the last person to leave as well.
func (s *Service) groupRoomEmpty(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, now time.Time) (bool, error) {
	joined, err := s.SessionRepo.JoinedUsers(ctx, tx, callID)
	if err != nil {
		return false, err
	}
	if len(joined) > 1 {
		return false, nil
	}
	invs, err := s.InviteRepo.ListValid(ctx, tx, callID, now)
	if err != nil {
		return false, err
	}
	return len(invs) == 0, nil
}

// othersJoined reports whether the in-room set contains anyone other than the initiator.
func othersJoined(joined map[string]int64, caller string) bool {
	for u := range joined {
		if u != caller {
			return true
		}
	}
	return false
}

// enterEmptyGraceIfDue: ACTIVE and meeting the empty-room definition -> EMPTY_GRACE (60s grace period).
// Someone joining the room within the grace period (applyJoined -> activateGroup) or a new invitation being sent (InviteCallMembers)
// brings it back to ACTIVE; if it is still empty when the period ends, expireGrace makes the final judgement. "Entering the grace period" does not send an event by itself,
// but the banner refresh caused by a list change happens as usual (the banner is kept during the grace period).
func (s *Service) enterEmptyGraceIfDue(ctx *apicontext.ApiContext, tx *ent_call.Tx, c *call.Call,
	src call.TransitionSource, actorPk, actorDv, srcID string, now time.Time) error {
	if c.CallType != call.CallTypeGroup || c.State != call.StateActive {
		return nil
	}
	empty, err := s.groupRoomEmpty(ctx, tx, c.CallID, now)
	if err != nil || !empty {
		return err
	}
	graceDDL := now.Add(s.timers.Grace)
	ver, ok, err := s.CallRepo.GroupToEmptyGrace(ctx, tx, c.CallID, graceDDL, now)
	if err != nil || !ok {
		return err
	}
	if err := s.insertTransition(ctx, tx, c.CallID, ver, call.StateActive, call.StateEmptyGrace,
		"room_empty", src, actorPk, actorDv, srcID, now); err != nil {
		return err
	}
	c.State, c.StateVersion, c.GraceDeadlineAt = call.StateEmptyGrace, ver, graceDDL.UnixMilli()
	return nil
}

// endIfEmptyInGrace: already in EMPTY_GRACE, and the number of people in the room drops to zero with no valid invitation -> immediately ENDED (empty_timeout),
// without using up the grace period. Under the empty-room definition, 0 people and 0 invitations leave nothing to wait for.
//
// The criterion looks only at headcount and invitations and **does not distinguish /end from a dropped connection**: a network switch of the lone member likewise produces participant.left
// and likewise ends it immediately; this trade-off is accepted.
//
// This branch is needed because ACTIVE -> EMPTY_GRACE alone does nothing when the count drops to zero again while already in the grace period:
// without it a room with 0 people and 0 invitations
// would hang in EMPTY_GRACE and keep being broadcast
// until the grace period runs out.
func (s *Service) endIfEmptyInGrace(ctx *apicontext.ApiContext, tx *ent_call.Tx, c *call.Call,
	src call.TransitionSource, srcID string, now time.Time, p *pending) error {
	if c.CallType != call.CallTypeGroup || c.State != call.StateEmptyGrace {
		return nil
	}
	joined, err := s.SessionRepo.JoinedUsers(ctx, tx, c.CallID)
	if err != nil || len(joined) > 0 {
		return err
	}
	invs, err := s.InviteRepo.ListValid(ctx, tx, c.CallID, now)
	if err != nil || len(invs) > 0 {
		return err
	}
	t := termination{to: call.StateEnded, reason: call.ReasonEmptyTimeout, source: src, srcID: srcID}
	ver, ok, err := s.terminate(ctx, tx, c, t, now)
	if err != nil || !ok {
		return err
	}
	members, err := s.conv.GroupMembers(ctx, c.GroupID)
	if err != nil {
		members = nil // when the roster cannot be obtained notifications simply cannot be sent, and the terminal state is not blocked (same basis as expireGrace)
	}
	p.add(members, "", evEnd(c, call.StateEnded, ver, now.UnixMilli(), snapView{}))
	c.State, c.StateVersion, c.EndReason = call.StateEnded, ver, call.ReasonEmptyTimeout
	return nil
}

// endIfCallerLeftBeforeFirstInvitee: after a group call is activated and **before the first invitee joins the room** the initiator leaves ->
// the whole call ENDED (caller_left). Without it, once the initiator leaves in this window the room is empty,
// invitees keep ringing into an empty room and the banner list contains only the ringing people themselves; whoever accepts enters an empty room alone and waits for the 60s grace period to end it.
//
// This is not the "initiator privilege" (that would be: the initiator hanging up at any time after activation -> the whole call ends):
// the criterion is that **nobody other than the initiator has ever been in the room** (no other user in call_sessions has an interval with a join time),
// and once any invitee has been in the room, the initiator leaving afterwards is no different from an ordinary member and goes through the empty-room grace period.
// Shared by the two entries /end and participant.left, and whichever arrives first ends it; the other arriving after the terminal state naturally does nothing.
// Only ACTIVE is handled: when already in the grace period (which necessarily has no valid invitation) and the initiator leaves again, endIfEmptyInGrace ends it with empty_timeout
// immediately; the effect visible to users is the same, and the reason of that path is not taken over here.
func (s *Service) endIfCallerLeftBeforeFirstInvitee(ctx *apicontext.ApiContext, tx *ent_call.Tx, c *call.Call,
	leaver string, src call.TransitionSource, actorPk, actorDv, srcID string, now time.Time, p *pending) error {
	if c.CallType != call.CallTypeGroup || c.State != call.StateActive || leaver != c.CallerPubkey {
		return nil
	}
	spans, err := s.SessionRepo.SessionsOf(ctx, tx, c.CallID)
	if err != nil {
		return err
	}
	for _, sp := range spans {
		if sp.User != c.CallerPubkey && sp.JoinedAt != 0 {
			return nil // the first invitee has already been in the room, and from now on the initiator is no different from an ordinary member
		}
	}
	t := termination{to: call.StateEnded, reason: call.ReasonCallerLeft, source: src,
		actorPk: actorPk, actorDv: actorDv, srcID: srcID}
	ver, ok, err := s.terminate(ctx, tx, c, t, now)
	if err != nil || !ok {
		return err
	}
	members, err := s.conv.GroupMembers(ctx, c.GroupID)
	if err != nil {
		members = nil // when the roster cannot be obtained notifications simply cannot be sent, and the terminal state is not blocked (same basis as endIfEmptyInGrace)
	}
	// EV-002 (ENDED) to the whole group: ringing invitees stop ringing and the banner is removed; invitees who are ringing get an additional missed-call notice.
	p.add(members, "", evEnd(c, call.StateEnded, ver, now.UnixMilli(), snapView{}))
	s.addGroupMissed(ctx, tx, p, c, call.StateEnded, ver, now)
	c.State, c.StateVersion, c.EndReason = call.StateEnded, ver, call.ReasonCallerLeft
	return nil
}

// legitMembers returns the **full** identities of all legitimate group members in the snapshot (member validation is an external call
// executed outside the transaction). The identity fields of a snapshot may be truncated by the provider (see IdentityMatches), and with them
// IsGroupMember would never find anything: the group roster is fetched and attribution is done by prefix, returning the canonical values of the roster.
func (s *Service) legitMembers(ctx *apicontext.ApiContext, groupID string, snap mediaprovider.Presence) []string {
	if len(snap.Participants) == 0 {
		return nil
	}
	members, err := s.conv.GroupMembers(ctx, groupID)
	if err != nil {
		return nil
	}
	seen := map[string]bool{}
	var out []string
	for _, part := range snap.Participants {
		for _, m := range members {
			if mediaprovider.IdentityMatches(part.UserID, m) && !seen[m] {
				seen[m] = true
				out = append(out, m)
			}
		}
	}
	return out
}

// firstLegitMember returns the full identity of any legitimate group member in the snapshot (empty = none).
// seenInRoom is a legitimate member confirmed to be in the room in a fresh snapshot (the canonical pubkey + the session given by the snapshot).
type seenInRoom struct {
	User    string
	Session string
	At      time.Time
}

// legitSessions returns all legitimate group members in the snapshot with their sessions (member validation is an external call, done outside the transaction).
func (s *Service) legitSessions(ctx *apicontext.ApiContext, groupID string, snap mediaprovider.Presence) []seenInRoom {
	if len(snap.Participants) == 0 {
		return nil
	}
	members, err := s.conv.GroupMembers(ctx, groupID)
	if err != nil {
		return nil
	}
	seen := map[string]bool{}
	var out []seenInRoom
	for _, part := range snap.Participants {
		for _, m := range members {
			if mediaprovider.IdentityMatches(part.UserID, m) && !seen[m] {
				seen[m] = true
				at := part.JoinedAt
				if at.IsZero() {
					at = snap.TakenAt
				}
				out = append(out, seenInRoom{User: m, Session: string(part.Session), At: at})
			}
		}
	}
	return out
}

// recordSnapshotJoined synthesizes JOINED sessions for the members confirmed in the room in the snapshot (inside the transaction).
//
// The two paths of "early activation from a snapshot", hint / deadline, only changed the state and did not record sessions, because sessions are written only by the
// webhook. So the members[] sent on the activation frame did not contain the caller, and after about 400ms when the webhook arrived another
// banner was added, so a client redrawing from the full list would flicker: the caller first on the main screen -> v3 turns them into an invitee -> v4 puts the caller back but
// in the list below. This is symmetric with reconciliation synthesizing left: a snapshot is fresh
// evidence of presence in the room and simply gets recorded. The webhook that arrives later carries the same session id, and ApplyJoined treats it as a duplicate delivery.
func (s *Service) recordSnapshotJoined(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, seen []seenInRoom, now time.Time) error {
	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).WithFields(log.String("callId", callID))
	for _, m := range seen {
		if m.Session == "" {
			continue
		}
		at := m.At
		if at.IsZero() {
			at = now
		}
		out, err := s.SessionRepo.ApplyJoined(ctx, tx, callID, m.User, m.Session, at)
		if err != nil {
			return err
		}
		if out.BecameJoined && !out.AlreadyPresent {
			// A synthesis must leave a trace (same reason as reconciliation synthesizing left): it has no HTTP access log of a webhook.
			logger.Infof("[Call] synthesize joined from presence user=%s session=%.12s", logmask.Pubkey(m.User), m.Session)
		}
	}
	return nil
}

func (s *Service) firstLegitMember(ctx *apicontext.ApiContext, groupID string, snap mediaprovider.Presence) string {
	if l := s.legitMembers(ctx, groupID, snap); len(l) > 0 {
		return l[0]
	}
	return ""
}

// activateGroup: CREATING/EMPTY_GRACE -> ACTIVE. The initial invitations and banner are sent only when activating from CREATING;
// a return within the grace period does not resend them. The caller holds the row lock and is responsible for committing.
func (s *Service) activateGroup(ctx *apicontext.ApiContext, tx *ent_call.Tx, c *call.Call, src call.TransitionSource, p *pending) error {
	nowT := s.now()
	fromCreating := c.State == call.StateCreating
	ver, ok, err := s.CallRepo.GroupActivate(ctx, tx, c.CallID, nowT)
	if err != nil || !ok {
		return err
	}
	if err := s.insertTransition(ctx, tx, c.CallID, ver, c.State, call.StateActive,
		"first_member_in_room", src, "", "", "", nowT); err != nil {
		return err
	}
	c.State, c.StateVersion = call.StateActive, ver

	if !fromCreating {
		return nil
	}
	// Group record created: enqueued on the first activation so that the entry appears on the group conversation page immediately;
	// the publish window starts from ACTIVE, so it is placed here and not at call creation: a call that dies during CREATING leaves no trace.
	// Reviving from the grace period (fromCreating=false) does not resend it.
	if err := s.NostrTaskRepo.Enqueue(ctx, tx, c.CallID, call.RecordCreated, nowT); err != nil {
		return err
	}
	// At the activation moment the invitation ringing window (rows pre-written at creation) is refreshed uniformly, and then the initial notifications are sent.
	ringDDL := nowT.Add(s.timers.Ring)
	if err := s.InviteRepo.RefreshAll(ctx, tx, c.CallID, ringDDL); err != nil {
		return err
	}
	// The overall "nobody joined" timer: it expires at the same moment as the first round of invitations, and additional invitations do not reset it;
	// at the deadline, if nobody other than the initiator has joined the room -> the whole call ends (expireGroupNoJoin). If someone else is already in the room at the moment of activation it is not counted.
	joined, err := s.SessionRepo.JoinedUsers(ctx, tx, c.CallID)
	if err != nil {
		return err
	}
	if !othersJoined(joined, c.CallerPubkey) {
		if err := s.CallRepo.SetGroupNoJoinDeadline(ctx, tx, c.CallID, ringDDL); err != nil {
			return err
		}
		c.RingDeadlineAt = ringDDL.UnixMilli()
	}
	invs, err := s.InviteRepo.ListValid(ctx, tx, c.CallID, nowT)
	if err != nil {
		return err
	}
	// roomMembers is the **room participants snapshot** (in the room + still ringing), which is not the same thing as members below (the group roster,
	// which decides who the banner goes to), so do not mix them up.
	roomMembers, err := s.groupMembers(ctx, tx, c, nowT.UnixMilli())
	if err != nil {
		return err
	}
	for _, inv := range invs {
		p.add([]string{inv.InviteePubkey}, "", evIncoming(c, call.StateActive, ver, nowT.UnixMilli(), snapView{
			inviteDeadlineAt: ringDDL.UnixMilli(), invitedAt: inv.InvitedAt, inviterPubkey: inv.InviterPubkey, inviterName: inv.InviterName, members: roomMembers}))
	}
	// The group banner (non-disturbing) goes to **all group members**, invitees included: the banner takes a version of its own and comes after the incoming call;
	// with the same version as the incoming call, the one arriving later on an invitee's device would be dropped by the version fence as a duplicate.
	return s.refreshGroupBanner(ctx, tx, c, "members_changed", src, "", "", "", nowT, p)
}

// bannerTargets: **all group members**: the banner is a persistent hint on the group conversation page and is not filtered by "whether in the call".
// Those in the room, ringing, who declined, or busy all receive it: the list (members[]) keeps changing,
// and how the banner should be displayed for whom is a presentation-layer decision of the client, which the server does not filter for it.
//
// The member table is an external call wrapped in tx (an existing compromise): a failure only loses this one banner and does not affect the state transition.
func (s *Service) bannerTargets(ctx *apicontext.ApiContext, c *call.Call) []string {
	roster, err := s.conv.GroupMembers(ctx, c.GroupID)
	if err != nil {
		log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
			WithFields(log.String("callId", c.CallID)).
			Warnf("[GroupCall] group members fetch failed, banner skipped: %s", log.SafeErr(err))
		return nil
	}
	return roster
}

// refreshGroupBanner: resend the banner after the room members change (EV-005).
//
// reason is written into the transition record to tell what changed the list (members_changed / invite_timeout):
// the transition table is the durable evidence for investigating "why did the list change", and keeping only a generic value would break that investigation.
//
// The banner payload carries members[], and people entering / leaving, newly ringing people and declines all rewrite it: if it were sent only once at
// activation, the list seen by group members would stay on the first frame forever. **The version must be +1**: the fence drops
// events with an equal version, so a resend without a bump is the same as not sending for the client.
//
// Both ACTIVE and EMPTY_GRACE must send: in the grace period the room and the banner are **both kept**,
// and the banner is still shown on the group conversation page, so its content must be accurate.
// Letting only ACTIVE through would swallow the list refresh of the branch where a decline / leave leads into the grace period,
// so the whole group would see a stale list for up to 60s, while the grace period exactly allows others to join from the banner.
// When the roster cannot be obtained (targets is empty) even the version does not move.
func (s *Service) refreshGroupBanner(ctx *apicontext.ApiContext, tx *ent_call.Tx, c *call.Call,
	reason string, src call.TransitionSource, actorPk, actorDv, srcID string, now time.Time, p *pending) error {
	if c.CallType != call.CallTypeGroup ||
		(c.State != call.StateActive && c.State != call.StateEmptyGrace) {
		return nil
	}
	members, err := s.groupMembers(ctx, tx, c, now.UnixMilli())
	if err != nil {
		return err // list read failed: no banner with people missing is sent (the transaction could not commit anyway)
	}
	targets := s.bannerTargets(ctx, c)
	if len(targets) == 0 {
		return nil
	}
	ver, ok, err := s.CallRepo.BumpVersion(ctx, tx, c.CallID)
	if err != nil || !ok {
		return err
	}
	if err := s.insertTransition(ctx, tx, c.CallID, ver, c.State, c.State,
		reason, src, actorPk, actorDv, srcID, now); err != nil {
		return err
	}
	c.StateVersion = ver
	p.add(targets, "", evGroupBanner(c, c.State, ver, now.UnixMilli(), snapView{members: members}))
	return nil
}

// ActiveCalls: the active call snapshot (API-007). Contains no credentials and no room address.
//
// **1v1 returns only RINGING** and every other state stays out of the snapshot: the purpose of the snapshot is to "make up for missed incoming calls";
// a call that is connected disappears together with the process and can only be reconciled with the CallClient already held by that process; putting it in the snapshot cannot be used to
// recover media and would lure the client into trying to recover: the former path "ANSWERED + this device accepted -> automatically re-fetch
// credentials" came exactly from this, and the window in which it holds is only a few seconds.
//
// **Server time is not returned**: whether each deadline has passed is decided by the client with local time. Client clocks are already
// kept within an acceptable deviation by the signed Timestamp check, and sending a server time as well would only add one more alignment logic.
func (s *Service) ActiveCalls(ctx *apicontext.ApiContext, actor Actor) (*Result, *xerror.BizError) {
	groups, err := s.conv.GroupsOf(ctx, actor.Pubkey)
	if err != nil {
		return nil, internalErr(err)
	}
	calls, err := s.CallRepo.ActiveCallsOf(ctx, actor.Pubkey, groups)
	if err != nil {
		return nil, internalErr(err)
	}
	now := s.now()
	items := make([]map[string]any, 0, len(calls))
	var ringing []string // calls where the person is the callee (1v1) or holds a valid unaccepted invitation (group): only these are recorded as "awake"
	for _, c := range calls {
		var v snapView
		if c.CallType == call.CallTypeOneToOne {
			if c.State != call.StateRinging {
				continue
			}
		} else {
			// A group CREATING call is returned to the initiator only.
			if c.State == call.StateCreating && c.CallerPubkey != actor.Pubkey {
				continue
			}
			// An accepted row that has not joined the room does not count as an incoming call: a cold-start fetch must not make it ring again.
			if inv, err := s.InviteRepo.OfUser(ctx, nil, c.CallID, actor.Pubkey); err == nil && inv.ValidAt(now) && inv.AcceptedAt == 0 {
				v.inviteDeadlineAt, v.invitedAt, v.inviterPubkey = inv.DeadlineAt, inv.InvitedAt, inv.InviterPubkey
			}
			if v.members, err = s.groupMembers(ctx, nil, c, now.UnixMilli()); err != nil {
				return nil, internalErr(err) // no list with people missing is returned
			}
		}
		items = append(items, snapshotOf(c, v))
		if ringsFor(c, v, actor.Pubkey) {
			ringing = append(ringing, c.CallID)
		}
	}
	s.markAwake(ctx, actor, ringing)
	return newResultOrInternal(map[string]any{"calls": items})
}

// ringsFor: whether this call is ringing for pubkey right now: a 1v1 call must have the callee themselves (RINGING was already filtered above), a group call must hold a valid unaccepted invitation
// (snapView has filled it in through InviteRepo.OfUser). Group members who only see the banner (not invited) and the initiator themselves do not count.
func ringsFor(c *call.Call, v snapView, pubkey string) bool {
	if c.CallerPubkey == pubkey {
		return false
	}
	if c.CallType == call.CallTypeOneToOne {
		return c.CalleePubkey == pubkey
	}
	return v.inviteDeadlineAt != 0
}

// markAwake: a recipient device fetching the active snapshot while ringing shows that the app has been woken up and JS is running (after receiving the push extra of the incoming-call VoIP, the client
// immediately fetches the snapshot and makes sure WS is connected), and at the end it dismisses CallKit itself through the WS call.end.
// It is recorded so that the cancel can skip it (planRingCancel), to avoid the cancel VoIP bringing the incoming-call UI up once more.
// The mark is bound to the pubkey ("<pubkey>|<device>", voipAwakeMember): Device-Id is self-reported by the client, and recording only the device would let anyone
// reporting another person's device ID would skip that person's device in the cancel; with the binding, dropAwake deletes only among the online devices of that pubkey itself.
// A recording failure only logs a Warn: the result is just that the cancel is sent as usual (the existing behaviour).
func (s *Service) markAwake(ctx *apicontext.ApiContext, actor Actor, callIDs []string) {
	if s.awake == nil || len(callIDs) == 0 {
		return
	}
	device := deviceUUID(actor.DeviceID)
	if device == "" {
		return
	}
	for _, id := range callIDs {
		if err := s.awake.MarkAwake(id, []string{voipAwakeMember(actor.Pubkey, device)}); err != nil {
			log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).WithFields(log.String("callId", id)).
				Warnf("[CallSync] mark device awake failed (ring cancel will still push it): %s", log.SafeErr(err))
		}
	}
}
