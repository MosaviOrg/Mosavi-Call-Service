package service

import (
	"errors"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/logmask"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/repo"
)

// ApplyFact is the only entry point for inbound media facts: within one short transaction it does
// provider event deduplication, call row locking and conditional updates; 200 is returned to the provider only after a successful commit.
// Returning retryable=true means a temporary failure (HTTP 503, redelivered by the provider with exponential backoff).
//
// **Permanent data errors are not retried**: Postgres class 22/23 errors are decided by the data itself, and a provider redelivering ten thousand times
// gets the same error. Such failures answer 200 (controller contract: 200 = handled or permanently unprocessable) and raise an
// error-level log; without this classification an over-long event_id would only produce a warn + 503,
// the provider would redeliver endlessly, and warn triggers no alert.
func (s *Service) ApplyFact(ctx *apicontext.ApiContext, f *mediaprovider.Fact) (retryable bool) {
	// The member validation for joining a group room is an external call and is done outside the transaction.
	authorized := true
	// event is the provider event id; the whole course of one webhook is investigated through it, so it goes into a structured field.
	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
		WithFields(log.String("event", f.ProviderEventID), log.String("callId", f.Room.Name))

	if f.Kind == mediaprovider.FactParticipantJoined && f.UserID != "" {
		pre, err := s.CallRepo.Get(ctx, nil, f.Room.Name)
		if err != nil && !errors.Is(err, repo.ErrNotFound) {
			// Not fatal here: the transaction below locks the call again and asks for redelivery if that fails too.
			logger.Warnf("[Webhook] pre-read of the call failed: %s", log.SafeErr(err))
		}
		if err == nil && pre.CallType == call.CallTypeGroup {
			ok, err := s.conv.IsGroupMember(ctx, pre.GroupID, f.UserID)
			if err != nil {
				logger.Warnf("[Webhook] group membership check failed, asking for redelivery user=%s: %s", logmask.Pubkey(f.UserID), log.SafeErr(err))
				return true // the permission decision is unavailable -> let the provider redeliver later
			}
			authorized = ok
		}
	}

	var p pending
	var ejectSession mediaprovider.SessionID

	tx, err := s.CallRepo.BeginTransaction(ctx)
	if err != nil {
		logger.Warnf("[Webhook] apply fact begin tx failed: %s", log.SafeErr(err))
		return true
	}
	defer func() { _ = tx.Rollback() }()

	fresh, err := s.WebhookRepo.Insert(ctx, tx, f.ProviderEventID)
	if err != nil {
		if repo.IsPermanentDataError(err) {
			logger.Errorf("[Webhook] apply fact dedup failed permanently (ack 200): %s", log.SafeErr(err))
			return false
		}
		logger.Warnf("[Webhook] apply fact dedup failed: %s", log.SafeErr(err))
		return true
	}
	// outcome exists only for the info log line after the commit: the webhook chain is silent on success,
	// and when investigating, the ownership of an event can only be guessed from byte counts and timing; this line adds the ownership.
	outcome := "applied"
	if !fresh {
		outcome = "duplicate"
	}
	if fresh {
		c, err := s.CallRepo.Lock(ctx, tx, f.Room.Name)
		switch {
		case errors.Is(err, repo.ErrNotFound):
			// A room unrelated to us (or already cleaned up): commit the deduplication record and answer 200 directly.
			outcome = "no_call"
		case err != nil:
			logger.Warnf("[Webhook] apply fact lock failed: %s", log.SafeErr(err))
			return true
		default:
			var applyErr error
			switch f.Kind {
			case mediaprovider.FactParticipantJoined:
				applyErr = s.applyJoined(ctx, tx, c, f, authorized, &p, &ejectSession)
			case mediaprovider.FactParticipantLeft:
				applyErr = s.applyLeft(ctx, tx, c, f, &p)
			case mediaprovider.FactSessionEnded:
				applyErr = s.applyMeetingEnded(ctx, tx, c, f, &p)
			}
			if applyErr != nil {
				if repo.IsPermanentDataError(applyErr) {
					logger.Errorf("[Webhook] apply fact failed permanently kind=%s (ack 200): %s", f.Kind, log.SafeErr(applyErr))
					return false
				}
				logger.Warnf("[Webhook] apply fact failed kind=%s: %s", f.Kind, log.SafeErr(applyErr))
				return true
			}
		}
	}
	if err := tx.Commit(); err != nil {
		// A class 23 error that appears at commit time is mostly a deferred constraint: it is likewise decided by the data and does not improve with redelivery.
		if repo.IsPermanentDataError(err) {
			logger.Errorf("[Webhook] apply fact commit failed permanently (ack 200): %s", log.SafeErr(err))
			return false
		}
		logger.Warnf("[Webhook] apply fact commit failed: %s", log.SafeErr(err))
		return true
	}

	// One line per event, carrying only identifiers and no payload (~150B): it gives the hooks/stream lines of the access log a name.
	var occurredMS, lagMS int64
	if !f.OccurredAt.IsZero() {
		occurredMS = f.OccurredAt.UnixMilli()
		lagMS = s.now().UnixMilli() - occurredMS
	}
	logger.Infof("[Webhook] fact %s kind=%s user=%s session=%s occurredAt=%d lagMs=%d",
		outcome, f.Kind, logmask.Pubkey(f.UserID), f.Session, occurredMS, lagMS)

	// Outbound actions run after the commit (calling the provider REST inside a transaction is forbidden).
	if ejectSession != "" {
		if err := s.provider.Eject(ctx, f.Room, ejectSession); err != nil {
			logger.Warnf("[Webhook] eject failed (reconcile will retry) session=%s: %s", ejectSession, log.SafeErr(err))
		}
	}
	s.flush(ctx, &p)
	return false
}

func (s *Service) applyJoined(ctx *apicontext.ApiContext, tx *ent_call.Tx, c *call.Call, f *mediaprovider.Fact,
	authorized bool, p *pending, eject *mediaprovider.SessionID) error {
	now := s.now()

	// A late / unauthorized joined after the terminal state: the state and members are not updated, and only an eject after the commit is flagged.
	unauthorized := c.CallType == call.CallTypeOneToOne &&
		f.UserID != c.CallerPubkey && f.UserID != c.CalleePubkey
	if c.CallType == call.CallTypeGroup && !authorized {
		unauthorized = true
	}
	if c.State.Terminal() || unauthorized {
		*eject = f.Session
		return nil
	}

	outcome, err := s.SessionRepo.ApplyJoined(ctx, tx, c.CallID, f.UserID, string(f.Session), f.OccurredAt)
	if err != nil {
		return err
	}
	if !outcome.BecameJoined {
		return nil // a late old connection / already deduplicated by a tombstone
	}
	if outcome.AlreadyPresent && outcome.SupersededOld == "" {
		// A pure duplicate delivery: the same session is already JOINED and it is not a replacement of an old connection. The fact has not changed, and neither the state,
		// the invitations nor the list will change, so it goes no further; otherwise the version would be bumped once more and one more banner with the same content sent
		// (a webhook making up after an early activation by a hint, or a provider redelivering a webhook, are both this case).
		return nil
	}

	switch c.CallType {
	case call.CallTypeOneToOne:
		// The caller is confirmed in the room -> RINGING (one of the three channels).
		if c.State == call.StateCallerJoining && f.UserID == c.CallerPubkey {
			ringDDL := now.Add(s.timers.Ring)
			ver, ok, err := s.CallRepo.PromoteToRinging(ctx, tx, c.CallID, ringDDL, now)
			if err != nil {
				return err
			}
			if ok {
				if err := s.insertTransition(ctx, tx, c.CallID, ver, c.State, call.StateRinging,
					"caller_in_room", call.SourceWebhook, "", "", f.ProviderEventID, now); err != nil {
					return err
				}
				c.State, c.StateVersion, c.RingDeadlineAt = call.StateRinging, ver, ringDDL.UnixMilli()
				p.add([]string{c.CalleePubkey}, "", evIncoming(c, call.StateRinging, ver, now.UnixMilli(), snapView{}))
			}
		}
		// Both parties are in the room -> CONNECTED (connected_at is the later of the media join times).
		if c.State == call.StateAnswered {
			joined, err := s.SessionRepo.JoinedUsers(ctx, tx, c.CallID)
			if err != nil {
				return err
			}
			callerAt, callerIn := joined[c.CallerPubkey]
			calleeAt, calleeIn := joined[c.CalleePubkey]
			if callerIn && calleeIn {
				connectedAt := callerAt
				if calleeAt > connectedAt {
					connectedAt = calleeAt
				}
				ver, ok, err := s.CallRepo.Connect(ctx, tx, c.CallID, connectedAt, now)
				if err != nil {
					return err
				}
				if ok {
					if err := s.insertTransition(ctx, tx, c.CallID, ver, call.StateAnswered, call.StateConnected,
						"both_in_room", call.SourceWebhook, "", "", f.ProviderEventID, now); err != nil {
						return err
					}
				}
			}
		}
		// After a replacement / return everyone is in the room -> clear the session replacement confirmation deadline.
		if c.LeaveConfirmDeadlineAt > 0 {
			joined, err := s.SessionRepo.JoinedUsers(ctx, tx, c.CallID)
			if err != nil {
				return err
			}
			if s.expectedPresent(c, joined) {
				if err := s.CallRepo.ClearLeaveConfirm(ctx, tx, c.CallID); err != nil {
					return err
				}
			}
		}

	case call.CallTypeGroup:
		fromCreating := c.State == call.StateCreating
		if fromCreating || c.State == call.StateEmptyGrace {
			if err := s.activateGroup(ctx, tx, c, call.SourceWebhook, p); err != nil {
				return err
			}
		}
		// Someone other than the initiator joins the room -> cancel the overall "nobody joined" timer, and afterwards it converges by the empty-room rules.
		if f.UserID != c.CallerPubkey && c.RingDeadlineAt > 0 {
			if err := s.CallRepo.ClearGroupNoJoinDeadline(ctx, tx, c.CallID); err != nil {
				return err
			}
			c.RingDeadlineAt = 0
		}
		// Joining the room deletes the invitation row. A row that went through /accept (accepted_at non-empty) has merely finished the last
		// step of "accepted -> in the room": the stop-ringing was already sent at /accept time and the banner is refreshed uniformly by members_changed below, so no separate
		// bump is done here; only someone who joined the room directly without /accept (fallback) gets a stop-ringing.
		prev, err := s.InviteRepo.Get(ctx, tx, c.CallID, f.UserID)
		if err != nil && !errors.Is(err, repo.ErrNotFound) {
			return err
		}
		if deleted, err := s.InviteRepo.Delete(ctx, tx, c.CallID, f.UserID); err != nil {
			return err
		} else if deleted && (prev == nil || prev.AcceptedAt == 0) {
			ver, ok, err := s.CallRepo.BumpVersion(ctx, tx, c.CallID)
			if err != nil {
				return err
			}
			if ok {
				if err := s.insertTransition(ctx, tx, c.CallID, ver, c.State, c.State,
					"invite_accepted", call.SourceWebhook, "", "", f.ProviderEventID, now); err != nil {
					return err
				}
				members, err := s.groupMembers(ctx, tx, c, now.UnixMilli())
				if err != nil {
					return err
				}
				p.add([]string{f.UserID}, "", evEnd(c, c.State, ver, now.UnixMilli(), snapView{members: members}))
			}
		}
		// The in-room list changed -> refresh the banner of members outside the call; the frame activated from CREATING has its initial banner sent by
		// activateGroup itself and is not resent.
		if !fromCreating {
			return s.refreshGroupBanner(ctx, tx, c, "members_changed", call.SourceWebhook, "", "", f.ProviderEventID, now, p)
		}
	}
	return nil
}

// expectedPresent: whether all expected participants are in the room (the 1v1 final judgement goes by the set rather than a single person).
func (s *Service) expectedPresent(c *call.Call, joined map[string]int64) bool {
	switch c.State {
	case call.StateCallerJoining, call.StateRinging:
		_, ok := joined[c.CallerPubkey]
		return ok
	case call.StateAnswered, call.StateConnected:
		_, a := joined[c.CallerPubkey]
		_, b := joined[c.CalleePubkey]
		return a && b
	}
	return true
}

func (s *Service) applyLeft(ctx *apicontext.ApiContext, tx *ent_call.Tx, c *call.Call, f *mediaprovider.Fact, p *pending) error {
	now := s.now()
	outcome, err := s.SessionRepo.ApplyLeft(ctx, tx, c.CallID, f.UserID, string(f.Session), f.OccurredAt)
	if err != nil {
		return err
	}
	if c.State.Terminal() {
		return nil
	}
	if !outcome.ClosedJoined || outcome.HasNewerJoined {
		// Replacement scenario (enforce_unique_user_ids) or a tombstone: the state is not advanced.
		return nil
	}

	switch c.CallType {
	case call.CallTypeOneToOne:
		// Not ended immediately: the session replacement confirmation deadline is written and presence makes the final judgement on expiry.
		if err := s.CallRepo.SetLeaveConfirm(ctx, tx, c.CallID, now.Add(s.timers.LeaveConfirm)); err != nil {
			return err
		}
		s.armLeaveConfirmTimer(ctx, c.CallID, p)
		return nil
	case call.CallTypeGroup:
		// The initiator leaves before the first invitee joins the room (a dropped connection also comes here) -> the whole call ends, and invitees no longer ring into an empty room.
		if err := s.endIfCallerLeftBeforeFirstInvitee(ctx, tx, c, f.UserID,
			call.SourceWebhook, "", "", f.ProviderEventID, now, p); err != nil {
			return err
		}
		if c.State.Terminal() {
			return nil
		}
		// Empty-room definition: in the room <= 1 and no valid invitation counts as an empty room,
		// without waiting for the last person to leave as well. The decision and entering the grace period both go through enterEmptyGraceIfDue.
		if err := s.enterEmptyGraceIfDue(ctx, tx, c, call.SourceWebhook, "", "", f.ProviderEventID, now); err != nil {
			return err
		}
		// Already in the grace period and dropping to zero again (0 people, 0 invitations) -> end immediately without using up the grace period.
		if err := s.endIfEmptyInGrace(ctx, tx, c, call.SourceWebhook, f.ProviderEventID, now, p); err != nil {
			return err
		}
		if c.State.Terminal() {
			return nil
		}
		// One person fewer on the list, so the banner is refreshed; it is refreshed even when entering the grace period (the banner is kept, and the payload state is honestly EMPTY_GRACE).
		return s.refreshGroupBanner(ctx, tx, c, "members_changed", call.SourceWebhook, "", "", f.ProviderEventID, now, p)
	}
	return nil
}

// applyMeetingEnded: the meeting session ended (only 1v1 goes to a terminal state from it).
// meeting.ended != room deletion: the terminal transition must be in the same transaction as the room deletion task (mandatory on this path).
func (s *Service) applyMeetingEnded(ctx *apicontext.ApiContext, tx *ent_call.Tx, c *call.Call, f *mediaprovider.Fact, p *pending) error {
	now := s.now()
	if err := s.CallRepo.BackfillEndedAt(ctx, tx, c.CallID, f.OccurredAt.UnixMilli()); err != nil {
		return err
	}
	if c.CallType != call.CallTypeOneToOne || c.State.Terminal() {
		return nil
	}

	to := call.StateFailed
	if c.State == call.StateConnected {
		to = call.StateEnded
	}
	t := termination{
		to: to, reason: call.ReasonMeetingEnded, endedAt: f.OccurredAt.UnixMilli(),
		source: call.SourceWebhook, srcID: f.ProviderEventID,
	}
	ver, ok, err := s.terminate(ctx, tx, c, t, now)
	if err != nil || !ok {
		return err
	}
	addDMEnd(p, c, to, ver, now.UnixMilli(), "")
	return nil
}
