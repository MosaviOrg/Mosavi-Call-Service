package service

import (
	"time"

	"github.com/google/uuid"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/repo"
)

// createGroup: the unique active call of a group is finally arbitrated by the partial unique index.
// Conflict -> return the credentials of the existing call (this request's invitees are not merged in); this request created it successfully -> create the room and backfill.
//
// The idempotency anchor is uk_calls_active_group, not an idempotency key: a resend that hits the call it has just created itself
// takes the "reuse" branch. The response no longer carries a reused flag: the client can tell from state / stateVersion,
// and one more boolean would only add one more branch.
func (s *Service) createGroup(ctx *apicontext.ApiContext, actor Actor, conversationID, groupID string, isVideo bool, invitees []string, n PushNames) (*Result, *xerror.BizError) {
	// Member validation (including invitees) is done outside the transaction, because the conversation service is an external call.
	if ok, err := s.conv.IsGroupMember(ctx, groupID, actor.Pubkey); err != nil || !ok {
		return nil, xerror.Errf(xerror.CodeNotGroupMember, "caller not a group member")
	}
	for _, inv := range invitees {
		if ok, err := s.conv.IsGroupMember(ctx, groupID, inv); err != nil || !ok {
			return nil, xerror.Errf(xerror.CodeNotGroupMember, "invitee not a group member")
		}
	}

	// Busy members are not invited this time ("join failed / cannot join for now"): no invitation row,
	// no ringing, no EV-001, and a separate EV-007 notice instead. The group call is still created, **even if everyone is busy**
	// (when everyone is busy the room is not closed immediately): the initiator waits alone,
	// and after activation it enters the 60s grace period by the empty-room definition, during which a new invitation extends its life.
	busy := s.busyAmong(ctx, nil, "", invitees)
	ringing, busyMembers := partition(invitees, func(u string) bool { return busy[u] != "" })

	now := s.now()
	c := &call.Call{
		CallID:             uuid.NewString(),
		CallType:           call.CallTypeGroup,
		ConversationID:     conversationID,
		GroupID:            groupID,
		State:              call.StateCreating,
		StateVersion:       1,
		CallerPubkey:       actor.Pubkey,
		CallerDeviceID:     actor.DeviceID,
		CallerName:         n.Username,
		GroupName:          n.GroupName,
		PendingToasts:      pendingFrom(busyMembers, actor.Pubkey),
		IsVideo:            isVideo,
		RoomExpAt:          now.Add(s.timers.RoomTTLGroup).UnixMilli(),
		CreatingDeadlineAt: now.Add(s.timers.Creating).UnixMilli(),
		CreationLeaseUntil: now.Add(creationLease).UnixMilli(),
	}

	tx, err := s.CallRepo.BeginTransaction(ctx)
	if err != nil {
		return nil, internalErr(err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := s.CallRepo.Insert(ctx, tx, c, now); err != nil {
		_ = tx.Rollback()
		if repo.IsUniqueViolation(err, "uk_calls_active_group") {
			return s.reuseGroup(ctx, actor, groupID)
		}
		return nil, internalErr(err)
	}
	// Reaching here means this is really a **new creation** (a hit on the unique group index was already redirected to reuse above: the initiator
	// in an existing call of this group does not count as busy, that is a join). The initiator itself is busy -> refuse to start:
	// the deferred Rollback clears the call row just inserted, no room is created and no event is sent.
	if be := s.rejectIfActorBusy(ctx, tx, c.CallID, actor); be != nil {
		return nil, be
	}
	// Participant limit: initiator + invitees ringing this time exceeding the limit -> the whole request is refused with the same rollback; the basis is the same as inviting during a call,
	// and busy people get no invitation row and take no place. Reusing an existing call (the unique index hit above) is a join and is handled by checkGroupLimit.
	seats := map[string]bool{actor.Pubkey: true}
	for _, u := range ringing {
		seats[u] = true
	}
	if len(seats) > s.groupMax {
		return nil, xerror.Errf(xerror.CodeParticipantLimitReached, "participant limit reached")
	}
	if err := s.insertTransition(ctx, tx, c.CallID, 1, "", call.StateCreating, "create",
		call.SourceAPI, actor.Pubkey, actor.DeviceID, "", now); err != nil {
		return nil, internalErr(err)
	}
	// Explicitly invited members are written first, and the ringing deadline is refreshed uniformly at activation (shared by the webhook / hint / final judgement channels).
	for _, inv := range ringing {
		if _, err := s.InviteRepo.Upsert(ctx, tx, call.Invite{
			CallID: c.CallID, InviteePubkey: inv, InviterPubkey: actor.Pubkey, InviterName: n.Username,
			DeadlineAt: now.Add(s.timers.Creating + s.timers.FirstJoin + s.timers.Ring).UnixMilli(),
			InvitedAt:  now.UnixMilli(),
		}); err != nil {
			return nil, internalErr(err)
		}
	}
	if err := tx.Commit(); err != nil {
		if repo.IsUniqueViolation(err, "uk_calls_active_group") {
			return s.reuseGroup(ctx, actor, groupID)
		}
		return nil, internalErr(err)
	}

	// Fresh: this request has just inserted this callId and holds the creation lease (not set by the takeover continuation of reuseGroup).
	room, err := s.provider.CreateRoom(ctx, mediaprovider.RoomSpec{
		Name: c.CallID, MaxParticipants: s.groupMax,
		ExpiresAt: time.UnixMilli(c.RoomExpAt), UniqueUserIDs: true,
		IsVideo: c.IsVideo, Members: append([]string{actor.Pubkey}, ringing...), Fresh: true,
	})
	if err != nil {
		log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
			WithFields(log.String("callId", c.CallID)).
			Warnf("[GroupCall] create room failed, keep CREATING: %v", err)
		s.releaseCreationLease(ctx, c.CallID)
		return nil, xerror.Errf(xerror.CodeGroupCallCreating, "room creation in progress").WithCall(c)
	}

	r, bizErr := s.backfillGroupAndIssue(ctx, actor, room, busyMembers)
	if bizErr != nil {
		s.releaseCreationLease(ctx, c.CallID)
	}
	return r, bizErr
}

// reuseGroup: the group already has an active call -> return the credentials of the existing call.
func (s *Service) reuseGroup(ctx *apicontext.ApiContext, actor Actor, groupID string) (*Result, *xerror.BizError) {
	existing, err := s.CallRepo.ActiveOfGroup(ctx, nil, groupID)
	if err != nil {
		// The call reached a terminal state at the moment of the conflict: a resend will create a new one.
		return nil, xerror.Errf(xerror.CodeGroupCallCreating, "transient conflict, retry")
	}
	if existing.State == call.StateCreating && existing.RoomURL == "" {
		now := s.now()
		if existing.CreationLeaseUntil > now.UnixMilli() {
			// The first request is still calling the provider, and this request can only wait: the room is not created once more concurrently.
			return nil, xerror.Errf(xerror.CodeGroupCallCreating, "group call is being created").
				WithCall(existing)
		}
		// The lease has expired -> this request takes over and continues, converging the room creation.
		taken, err := s.CallRepo.TakeCreationLease(ctx, nil, existing.CallID, now, now.Add(creationLease))
		if err != nil {
			return nil, internalErr(err)
		}
		if !taken {
			return nil, xerror.Errf(xerror.CodeGroupCallCreating, "group call is being created").
				WithCall(existing)
		}
		// When taking over and continuing the invitee list is not read back: only the initiator is pre-created, and the other members are registered by IssueCredential as a fallback when they accept.
		room, err := s.provider.CreateRoom(ctx, mediaprovider.RoomSpec{
			Name: existing.CallID, MaxParticipants: s.groupMax,
			ExpiresAt: time.UnixMilli(existing.RoomExpAt), UniqueUserIDs: true,
			IsVideo: existing.IsVideo, Members: []string{existing.CallerPubkey},
		})
		if err != nil {
			s.releaseCreationLease(ctx, existing.CallID)
			return nil, xerror.Errf(xerror.CodeGroupCallCreating, "room creation in progress").
				WithCall(existing)
		}
		return s.backfillGroupAndIssue(ctx, actor, room, nil)
	}
	// Reaching here room_url is never empty. Reusing an existing call does not merge this request's invitees, so naturally there is no busy list either.
	return s.backfillGroupAndIssue(ctx, actor,
		mediaprovider.RoomRef{Name: existing.CallID, URL: existing.RoomURL}, nil)
}

// backfillGroupAndIssue: backfill room_url (while still CREATING) + sign the credentials locally.
// room.URL is the join address given by the provider adapter (from the room creation result for a new call, from calls.room_url when reusing).
func (s *Service) backfillGroupAndIssue(ctx *apicontext.ApiContext, actor Actor, room mediaprovider.RoomRef,
	busyMembers []string) (*Result, *xerror.BizError) {
	now := s.now()
	callID, roomURL := room.Name, room.URL
	firstJoin := now.Add(s.timers.FirstJoin)

	tx, err := s.CallRepo.BeginTransaction(ctx)
	if err != nil {
		return nil, internalErr(err)
	}
	defer func() { _ = tx.Rollback() }()

	c, err := s.CallRepo.Lock(ctx, tx, callID)
	if err != nil {
		return nil, internalErr(err)
	}
	if c.State.Terminal() {
		return nil, xerror.Errf(xerror.CodeCallStateInvalid, "group call already ended").WithCall(c)
	}
	// Starting again while the group already has a call = joining the existing call, with the same participant limit as joining from the banner (for a new call only the initiator exists, so it always passes).
	if _, be := s.checkGroupLimit(ctx, tx, c, actor.Pubkey); be != nil {
		return nil, be
	}
	if c.State == call.StateCreating && c.RoomURL == "" {
		if roomURL == "" {
			// Fallback: when neither side has a URL it is better to let the client retry than to backfill an empty value:
			// non-empty room_url is also the criterion for "room ready" (see reuseGroup / room deletion enqueueing).
			return nil, xerror.Errf(xerror.CodeGroupCallCreating, "room url not resolved yet").WithCall(c)
		}
		ver, ok, err := s.CallRepo.BackfillGroupRoom(ctx, tx, callID, roomURL, firstJoin, now)
		if err != nil {
			return nil, internalErr(err)
		}
		if !ok {
			return nil, internalErr(errConcurrent)
		}
		if err := s.insertTransition(ctx, tx, callID, ver, call.StateCreating, call.StateCreating,
			"room_ready", call.SourceAPI, actor.Pubkey, actor.DeviceID, "", now); err != nil {
			return nil, internalErr(err)
		}
		c.StateVersion, c.RoomURL, c.FirstJoinDeadlineAt = ver, roomURL, firstJoin.UnixMilli()
	}

	cred, err := s.provider.IssueCredential(ctx, mediaprovider.RoomRef{Name: callID, URL: c.RoomURL},
		actor.Pubkey, s.credentialTTL(c.RoomExpAt))
	if err != nil {
		return nil, internalErr(err)
	}
	data := credentialData(c, cred, c.StateVersion)
	if c.State == call.StateCreating {
		data["joinDeadlineAt"] = s.clientDeadline(c.FirstJoinDeadlineAt)
		// The fallback deadline of invitee ringing uses the same basis as 1v1 (see promoteDMAndIssue): the invitation ringing is refreshed uniformly at activation to
		// activation + Ring; at this moment it is not yet activated, so it is computed as "activated at the join deadline" plus the 15s margin.
		data["ringDeadlineAt"] = s.createRingDeadline(c.FirstJoinDeadlineAt)
	}
	// The group create / reuse response carries a snapshot of the room participants together with the credentials: on reuse it is "who is already in the call",
	// on a new call it is this request's invitee list (not yet activated, all already_ringing). A database read failure is a failure (the transaction could
	// not commit anyway), and a response with missing fields is never sent.
	members, err := s.groupMembers(ctx, tx, c, now.UnixMilli())
	if err != nil {
		return nil, internalErr(err)
	}
	data["members"] = members
	// busyMembers: the people who could not be invited this time because they are busy (the caller side picks the single-person / multi-person text by the count).
	// Only in the HTTP response to the initiator and in no event payload: it is not call state, and the whole group should not learn
	// who is in a call elsewhere. Their own notice (EV-007) is not sent here: it was parked at call creation and is pushed by the worker
	// after the group call record "created" has been sent.
	// It is always present in the group response and is [] when empty (also when reusing an existing call).
	if busyMembers == nil {
		busyMembers = []string{}
	}
	data["busyMembers"] = busyMembers
	r, err := newResult(data)
	if err != nil {
		return nil, internalErr(err)
	}
	if err := tx.Commit(); err != nil {
		return nil, internalErr(err)
	}
	return r, nil
}

// toastGroupBusy tells members blocked by the busy rule "who started the group call" (EV-007). From it the client writes
// "did not join this group call" into the conversation, so it must come after the group call record "created": it is called by the worker that publishes created
// (completeCreated), and a re-invitation made after created was sent is sent directly.
//
// They have no invitation row and therefore receive no EV-001, so this toast is the only immediate signal. The trace afterwards
// is left by the group call record: the Relay-002 published at the end carries the joined list, and those not in it are rendered as
// "did not join this group call".
func (s *Service) toastGroupBusy(ctx *apicontext.ApiContext, c *call.Call, inviter string,
	busyMembers []string, now time.Time) {
	if len(busyMembers) == 0 {
		return
	}
	var p pending
	p.add(busyMembers, "", evToast(c.CallID, ToastGroupInviteBusy, now.UnixMilli(), map[string]any{
		"inviterPubkey": inviter,
		"groupId":       c.GroupID,
		"isVideo":       c.IsVideo,
	}))
	s.flush(ctx, &p)
}

// acceptGroup: a group member joins the group call, both "accepting an invitation" and "joining actively from the banner".
// Dispatched by AcceptCall according to the chatType of the call itself.
//
// The only difference from 1v1 is the server arbitration (no CAS contention here); the client action is exactly the same: get credentials and join the room.
// That is why it is no longer a separate endpoint: splitting it would only make the client write one more call logic that branches by conversation type.
//
// The caller already holds the row lock and is responsible for committing.
func (s *Service) acceptGroup(ctx *apicontext.ApiContext, tx *ent_call.Tx, actor Actor, c *call.Call,
	now time.Time, p *pending) (*Result, *xerror.BizError) {
	if ok, err := s.conv.IsGroupMember(ctx, c.GroupID, actor.Pubkey); err != nil || !ok {
		return nil, xerror.Errf(xerror.CodeNotGroupMember, "not a group member").WithCall(c)
	}
	if c.State != call.StateActive && c.State != call.StateEmptyGrace {
		return nil, xerror.Errf(xerror.CodeCallStateInvalid, "call not joinable").WithCall(c)
	}
	joined, be := s.checkGroupLimit(ctx, tx, c, actor.Pubkey)
	if be != nil {
		return nil, be
	}

	cred, err := s.provider.IssueCredential(ctx, mediaprovider.RoomRef{Name: c.CallID, URL: c.RoomURL},
		actor.Pubkey, s.credentialTTL(c.RoomExpAt))
	if err != nil {
		return nil, internalErr(err)
	}

	// Issuing credentials counts as accepted, but the **invitation row is not deleted**: the few seconds between accepting and joining the room
	// must still count as busy + a valid invitation; the row is marked with accepted_at, the deadline is reset to 20s for joining the room after accepting, and in members[]
	// it turns to joining; it is deleted only on joining the room / declining / expiry / terminal state. Someone who joins actively from the banner has no row, and one is added here.
	// The list changed -> when accepting while ringing, first stop the ringing on the person's other devices, then refresh the banner of the whole group, each taking one version.
	if _, in := joined[actor.Pubkey]; !in {
		wasRinging, err := s.InviteRepo.Accept(ctx, tx, c.CallID, actor.Pubkey, now.UnixMilli(), now.Add(s.timers.Join).UnixMilli())
		if err != nil {
			return nil, internalErr(err)
		}
		bannerReason := "invite_accepted"
		if wasRinging {
			// Stop ringing on another device: state is still ACTIVE, from which the client knows "the call is still going, the person is merely no longer an invitee".
			// Stop-ringing takes a version of its own and comes before the banner: both reach the person's other devices, and with the same version the one that arrives later
			// is dropped by the version fence; with the banner first the ringing would never stop.
			ver, ok, err := s.CallRepo.BumpVersion(ctx, tx, c.CallID)
			if err != nil {
				return nil, internalErr(err)
			}
			if !ok {
				return nil, internalErr(errConcurrent)
			}
			if err := s.insertTransition(ctx, tx, c.CallID, ver, c.State, c.State,
				"invite_accepted", call.SourceAPI, actor.Pubkey, actor.DeviceID, "", now); err != nil {
				return nil, internalErr(err)
			}
			c.StateVersion = ver
			members, err := s.groupMembers(ctx, tx, c, now.UnixMilli())
			if err != nil {
				return nil, internalErr(err)
			}
			v := snapView{members: members}
			p.add([]string{actor.Pubkey}, actor.DeviceID, evEnd(c, c.State, ver, now.UnixMilli(), v))
			// The person's other devices are still ringing -> cancel push (excluding the accepting device), with a payload identical to the call.end of the same version above
			addRingCancel(p, []string{actor.Pubkey}, actor.DeviceID, c, c.State, ver, now.UnixMilli(), v)
			bannerReason = "members_changed"
		}
		if err := s.refreshGroupBanner(ctx, tx, c, bannerReason, call.SourceAPI, actor.Pubkey, actor.DeviceID, "", now, p); err != nil {
			return nil, internalErr(err)
		}
	}

	data := credentialData(c, cred, c.StateVersion)
	// When joining a group the call is already in progress, so the room expiry (= the maximum duration set at room creation) can be used directly for duration display.
	data["roomExpAt"] = c.RoomExpAt
	return newResultOrInternal(data)
}

// pendingFrom: busy list -> parked notices (member -> inviter), see calls.pending_toasts.
func pendingFrom(busy []string, inviter string) map[string]string {
	if len(busy) == 0 {
		return nil
	}
	m := make(map[string]string, len(busy))
	for _, u := range busy {
		m[u] = inviter
	}
	return m
}

// checkGroupLimit: the participant limit of a group call, counted as in the room + the valid invitations of others (ringing + accepted and joining),
// on the same basis as inviting during a call. Invitees who are ringing also take a place: otherwise someone joining from the banner
// while it is ringing would take the place of the invitees, who would then be told the call is full when they accept. The person's own invitation does not count: the place of a ringing
// invitee was already counted at invitation time, and a repeated accept by someone who accepted (joining the room) or is already in the room is not limited. The two paths that issue group credentials,
// banner / invitation join (acceptGroup) and starting again that reuses an existing call (backfillGroupAndIssue), both have to pass through here. It returns the in-room list for the caller to reuse.
func (s *Service) checkGroupLimit(ctx *apicontext.ApiContext, tx *ent_call.Tx, c *call.Call, pubkey string) (map[string]int64, *xerror.BizError) {
	joined, err := s.SessionRepo.JoinedUsers(ctx, tx, c.CallID)
	if err != nil {
		return nil, internalErr(err)
	}
	invs, err := s.InviteRepo.ListValid(ctx, tx, c.CallID, s.now())
	if err != nil {
		return nil, internalErr(err)
	}
	_, in := joined[pubkey]
	occupied := len(joined)
	for _, inv := range invs {
		if _, j := joined[inv.InviteePubkey]; j {
			continue
		}
		if inv.InviteePubkey == pubkey {
			in = in || inv.AcceptedAt != 0
			continue
		}
		occupied++
	}
	if !in && occupied >= s.groupMax {
		return nil, xerror.Errf(xerror.CodeParticipantLimitReached, "participant limit reached").WithCall(c)
	}
	return joined, nil
}

// InviteCallMembers: invite group members during a call (API-005).
func (s *Service) InviteCallMembers(ctx *apicontext.ApiContext, actor Actor, callID string, invitees []string, names ...PushNames) (*Result, *xerror.BizError) {
	n := firstNames(names)
	pre, err := s.CallRepo.Get(ctx, nil, callID)
	if err != nil {
		return nil, xerror.Errf(xerror.CodeCallStateInvalid, "call not found")
	}
	if pre.CallType != call.CallTypeGroup {
		return nil, xerror.Errf(xerror.CodeCallStateInvalid, "not a group call").WithCall(pre)
	}
	for _, inv := range append([]string{actor.Pubkey}, invitees...) {
		if ok, err := s.conv.IsGroupMember(ctx, pre.GroupID, inv); err != nil || !ok {
			return nil, xerror.Errf(xerror.CodeNotGroupMember, "not a group member").WithCall(pre)
		}
	}
	if !s.allowInvite(actor.Pubkey, callID, len(invitees)) {
		return nil, xerror.Errf(xerror.CodeInviteRateLimited, "invite rate limited").WithCall(pre)
	}

	now := s.now()
	ddl := now.Add(s.timers.Ring)
	var p pending

	tx, err := s.CallRepo.BeginTransaction(ctx)
	if err != nil {
		return nil, internalErr(err)
	}
	defer func() { _ = tx.Rollback() }()

	c, err := s.CallRepo.Lock(ctx, tx, callID)
	if err != nil {
		return nil, internalErr(err)
	}
	// EMPTY_GRACE can also be invited: the member waiting alone keeps the call alive with a new invitation (under the empty-room definition,
	// the appearance of a valid invitation means the room is no longer empty).
	if c.State != call.StateActive && c.State != call.StateEmptyGrace {
		return nil, xerror.Errf(xerror.CodeCallStateInvalid, "call not active").WithCall(c)
	}
	// While the overall "nobody joined" timer is running: an additional invitation does not reset the timer, and the ringing deadline is capped at the overall deadline, because the validity of an
	// invitation must not exceed the lifetime of the room; the overall deadline has passed = the call is timing out and ending, so nobody is invited any more.
	if c.RingDeadlineAt > 0 {
		if c.RingDeadlineAt <= now.UnixMilli() {
			return nil, xerror.Errf(xerror.CodeCallStateInvalid, "call timing out").WithCall(c)
		}
		if total := time.UnixMilli(c.RingDeadlineAt); ddl.After(total) {
			ddl = total
		}
	}
	// The group name is optional at call creation; when it was not sent and this invitation carries it, fill it in so that later cancel / missed pushes can use it too.
	if c.GroupName == "" && n.GroupName != "" {
		if err := s.CallRepo.FillGroupName(ctx, tx, callID, n.GroupName); err != nil {
			return nil, internalErr(err)
		}
		c.GroupName = n.GroupName
	}
	joined, err := s.SessionRepo.JoinedUsers(ctx, tx, callID)
	if err != nil {
		return nil, internalErr(err)
	}
	if _, in := joined[actor.Pubkey]; !in {
		return nil, xerror.Errf(xerror.CodeCallParticipantRequired, "inviter not in room").WithCall(c)
	}

	// Busy members are not invited this time, on the same basis as the creation path.
	busy := s.busyAmong(ctx, tx, callID, invitees)
	ringing, busyMembers := partition(invitees, func(u string) bool { return busy[u] != "" })

	// Participant limit: in the room + valid invitations (ringing + joining) + newly ringing this time exceeding the limit -> the whole request is refused,
	// and no row is written. Ringing ones count too: otherwise when several people invite at the same time, those beyond the limit would still ring and be told it is full only when they accept.
	// A request that adds nobody new (all are in the room / already ringing) is not blocked.
	valid, err := s.InviteRepo.ListValid(ctx, tx, callID, now)
	if err != nil {
		return nil, internalErr(err)
	}
	taken := make(map[string]bool, len(joined)+len(valid)+len(ringing))
	for u := range joined {
		taken[u] = true
	}
	for _, inv := range valid {
		taken[inv.InviteePubkey] = true
	}
	occupied := len(taken)
	for _, u := range ringing {
		taken[u] = true
	}
	if len(taken) > occupied && len(taken) > s.groupMax {
		return nil, xerror.Errf(xerror.CodeParticipantLimitReached, "participant limit reached").WithCall(c)
	}

	// Those already in the room or with an unexpired invitation are skipped directly and not rung again: this very rule makes repeatedly inviting the same group of people
	// naturally idempotent, with no idempotency key needed.
	var invited []string
	for _, invitee := range ringing {
		if _, in := joined[invitee]; in {
			continue
		}
		inv := call.Invite{CallID: callID, InviteePubkey: invitee, InviterPubkey: actor.Pubkey, InviterName: n.Username,
			DeadlineAt: ddl.UnixMilli(), InvitedAt: now.UnixMilli()}
		fresh, err := s.InviteRepo.Upsert(ctx, tx, inv)
		if err != nil {
			return nil, internalErr(err)
		}
		if !fresh {
			refreshed, err := s.InviteRepo.Refresh(ctx, tx, inv, now.UnixMilli())
			if err != nil {
				return nil, internalErr(err)
			}
			if !refreshed {
				continue
			}
		}
		invited = append(invited, invitee)
	}

	ver := c.StateVersion
	if len(invited) > 0 {
		if c.State == call.StateEmptyGrace {
			// Extending life during the empty-room grace period: once a valid invitation lands the room is no longer empty, so the grace period is cleared and the call goes back to ACTIVE.
			nv, ok, err := s.CallRepo.GroupActivate(ctx, tx, callID, now)
			if err != nil {
				return nil, internalErr(err)
			}
			if !ok {
				return nil, internalErr(errConcurrent)
			}
			ver = nv
			if err := s.insertTransition(ctx, tx, callID, ver, call.StateEmptyGrace, call.StateActive,
				"invited", call.SourceAPI, actor.Pubkey, actor.DeviceID, "", now); err != nil {
				return nil, internalErr(err)
			}
			c.State, c.GraceDeadlineAt = call.StateActive, 0
		} else {
			nv, ok, err := s.CallRepo.BumpVersion(ctx, tx, callID)
			if err != nil {
				return nil, internalErr(err)
			}
			if ok {
				ver = nv
				if err := s.insertTransition(ctx, tx, callID, ver, c.State, c.State,
					"invited", call.SourceAPI, actor.Pubkey, actor.DeviceID, "", now); err != nil {
					return nil, internalErr(err)
				}
			}
		}
		c.StateVersion = ver
	}
	// members is built after all invitation rows are persisted (including this round's new invitees), and the event and the response share the same copy:
	// who is in the room / ringing / busy (busy_in_other_call) is clear at a glance, and the inviter need not wait for the next snapshot.
	members, err := s.groupMembers(ctx, tx, c, now.UnixMilli())
	if err != nil {
		return nil, internalErr(err)
	}
	for _, invitee := range invited {
		p.add([]string{invitee}, "", evIncoming(c, c.State, ver, now.UnixMilli(), snapView{
			inviteDeadlineAt: ddl.UnixMilli(),
			invitedAt:        now.UnixMilli(), // the same as the created_at written by Upsert / Refresh
			inviterPubkey:    actor.Pubkey,
			inviterName:      n.Username,
			members:          members,
		}))
	}

	// People newly ringing also change members[], so the banner of members outside the call has to be refreshed as well (EV-005).
	if len(invited) > 0 {
		if err := s.refreshGroupBanner(ctx, tx, c, "members_changed", call.SourceAPI, actor.Pubkey, actor.DeviceID, "", now, &p); err != nil {
			return nil, internalErr(err)
		}
	}

	// Busy members do not receive EV-001, and EV-007 tells them "who started the group call and that you are busy". The notice must come after the group call
	// record "created": if created has not been sent yet it is parked and pushed by the worker that publishes it.
	if len(busyMembers) > 0 {
		published, err := s.NostrTaskRepo.Done(ctx, tx, callID, call.RecordCreated)
		if err != nil {
			return nil, internalErr(err)
		}
		if published {
			p.add(busyMembers, "", evToast(callID, ToastGroupInviteBusy, now.UnixMilli(), map[string]any{
				"inviterPubkey": actor.Pubkey,
				"groupId":       c.GroupID,
				"isVideo":       c.IsVideo,
			}))
		} else if err := s.CallRepo.AddPendingToasts(ctx, tx, callID, pendingFrom(busyMembers, actor.Pubkey)); err != nil {
			return nil, internalErr(err)
		}
	}

	// The response carries the complete members (API-005): who is in the room and who is ringing is expressed by the list; people who cannot enter this time because
	// they are busy go through busyMembers. "Whom was invited and whom was skipped" is still not expressed separately: those already in the room are
	// in the list, so the semantics are self-contained.
	// busyMembers is always present and is [] when empty (same as the group response of POST /calls).
	if busyMembers == nil {
		busyMembers = []string{}
	}
	resp := map[string]any{"members": members, "busyMembers": busyMembers}
	r, err := newResult(resp)
	if err != nil {
		return nil, internalErr(err)
	}
	if err := tx.Commit(); err != nil {
		return nil, internalErr(err)
	}
	s.flush(ctx, &p)
	s.provisionInvitees(ctx, c, invited)
	return r, nil
}

// provisionInvitees pre-registers media participants for the new invitees (when the provider implements Provisioner; Stream: pre-register users).
//
// Executed asynchronously after the commit: outbound calls stay out of the transaction and do not slow down the invitation response. A failure is only
// logged: when the client runs connectUser Stream also creates the user from the user_id in the token (see stream.CreateRoom).
func (s *Service) provisionInvitees(ctx *apicontext.ApiContext, c *call.Call, invited []string) {
	pv, ok := s.provider.(mediaprovider.Provisioner)
	if !ok || len(invited) == 0 {
		return
	}
	room := mediaprovider.RoomRef{Name: c.CallID, URL: c.RoomURL}
	bg := ctx.Detach()
	logger := log.WithTraceIds(bg.GetTraceId(), bg.GetRootTraceId()).WithFields(log.String("callId", c.CallID))
	log.Go(logger, "[GroupCall] provision invitees", func() {
		if err := pv.Provision(bg, room, c.IsVideo, invited); err != nil {
			logger.Warnf("[GroupCall] provision invitees failed (issue will fall back): %s", log.SafeErr(err))
		}
	})
}

// allowInvite: 5 per minute per inviter per call (single-instance in-memory implementation).
func (s *Service) allowInvite(pubkey, callID string, n int) bool {
	if n <= 0 {
		return true
	}
	const limit = 5
	key := pubkey + "|" + callID
	now := s.now()
	s.inviteMu.Lock()
	defer s.inviteMu.Unlock()
	hits := s.inviteHits[key]
	fresh := hits[:0]
	for _, t := range hits {
		if now.Sub(t) < rateWindow {
			fresh = append(fresh, t)
		}
	}
	if len(fresh)+1 > limit {
		s.inviteHits[key] = fresh
		return false
	}
	s.inviteHits[key] = append(fresh, now)
	return true
}
