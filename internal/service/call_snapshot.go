package service

import (
	"sort"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
)

// snapView is the part that **differs by recipient** when a snapshot is built: an invitation contains only the one that belongs to that recipient;
// the member list is looked up by the caller and passed in, and a group snapshot without one is sent with an empty list (a terminal call has nobody anyway).
type snapView struct {
	inviteDeadlineAt int64
	invitedAt        int64 // time of this invitation round, appearing together with inviteDeadlineAt
	inviterPubkey    string
	inviterName      string // for push only (Event.PushUsername), not part of the snapshot
	members          []map[string]any
}

// snapshotOf builds a CallSnapshot: the active snapshot entry, the data of a WS downlink event and the business payload of a Push
// share the same structure in all three places (components/CallSnapshot in the API definition).
//
// The only difference from the active snapshot is the value range of state: a snapshot by definition contains no terminal state (a 1v1 call returns only
// RINGING), while call.end carries exactly the terminal state. The field sets are completely identical.
//
// The caller must first update c.State / c.StateVersion to the values after this transaction commits.
func snapshotOf(c *call.Call, v snapView) map[string]any {
	m := map[string]any{
		"callId":         c.CallID,
		"chatType":       c.CallType.ChatType(),
		"conversationId": c.ConversationID,
		"state":          c.State,
		"stateVersion":   c.StateVersion,
		"isVideo":        c.IsVideo,
		"roomExpAt":      c.RoomExpAt,
	}
	if c.CallType == call.CallTypeOneToOne {
		m["callerPubkey"] = c.CallerPubkey
		m["calleePubkey"] = c.CalleePubkey
		if c.State == call.StateRinging && c.RingDeadlineAt > 0 {
			// The client fallback stop-ringing deadline = server unanswered deadline + margin, on the same basis as the create response (see ringDeadlineSlack);
			// the server still judges MISSED by RingDeadlineAt.
			m["ringDeadlineAt"] = c.RingDeadlineAt + ringDeadlineSlack.Milliseconds()
		}
		return m
	}

	m["groupId"] = c.GroupID
	if c.State == call.StateCreating {
		// After room creation the creating deadline is cleared and CREATING is closed out by the first-join deadline (BackfillGroupRoom),
		// so one of the two always exists; the field is always present by contract (a missing field makes the client drop the whole message).
		ddl := c.CreatingDeadlineAt
		if ddl == 0 {
			ddl = c.FirstJoinDeadlineAt
		}
		m["creatingDeadlineAt"] = ddl
	}
	if c.State == call.StateEmptyGrace && c.GraceDeadlineAt > 0 {
		m["graceDeadlineAt"] = c.GraceDeadlineAt
	}
	if v.inviteDeadlineAt > 0 {
		m["inviteDeadlineAt"] = v.inviteDeadlineAt
		m["invitedAt"] = v.invitedAt
		m["inviterPubkey"] = v.inviterPubkey
	}
	// members is always present in a group snapshot (the client parses it as required, and a missing field makes it drop the whole message).
	members := v.members
	if members == nil {
		members = []map[string]any{}
	}
	m["members"] = members
	return m
}

// groupMembers summarizes the room participants snapshot of a group call: members in the room + invitees still ringing.
// It replaces the ringing array that used to be given only once in the /join response: that list
// was valid only at the moment credentials were issued, later changes were neither pushed nor put into the active snapshot, and what the client received was already stale.
//
// A database read failure returns an error and never a list with people missing: the caller fails accordingly (the transaction could not commit anyway),
// instead of sending out an incomplete members.
func (s *Service) groupMembers(ctx *apicontext.ApiContext, tx *ent_call.Tx, c *call.Call, nowMS int64) ([]map[string]any, error) {
	if c.CallType != call.CallTypeGroup {
		return nil, nil
	}
	joined, err := s.SessionRepo.JoinedUsers(ctx, tx, c.CallID)
	if err != nil {
		return nil, err
	}
	members := make([]map[string]any, 0, len(joined)+1)
	for user := range joined {
		members = append(members, map[string]any{"userPubkey": user, "status": memberInRoom})
	}
	// During CREATING the initiator is not yet in the room (the join credentials are being sent down with the create response), but the client requires the members of the first response
	// to contain the initiator, so it is injected as joining. After activation they are either already in the room (already_in_room)
	// or have left (no longer fabricated); this state exists only in CREATING.
	if c.State == call.StateCreating {
		if _, in := joined[c.CallerPubkey]; !in {
			members = append(members, map[string]any{"userPubkey": c.CallerPubkey, "status": memberJoining})
		}
	}
	invs, err := s.InviteRepo.ListValid(ctx, tx, c.CallID, msTime(nowMS))
	if err != nil {
		return nil, err
	}
	for _, inv := range invs {
		if _, in := joined[inv.InviteePubkey]; in {
			continue
		}
		status := memberRinging
		if inv.AcceptedAt != 0 {
			status = memberJoining
		}
		members = append(members, map[string]any{"userPubkey": inv.InviteePubkey, "status": status})
	}
	sortMembers(members, c.CallerPubkey)
	return members, nil
}

// busyAmong returns, among users, the people who are busy right now -> the occupying callID (the unified criteria:
// in the room / caller or callee of a non-terminal 1v1 / holding a group invitation / group initiator during CREATING; regardless of conversation type).
//
// Busy people are not invited this time ("join failed / cannot join for now"), so this decision must be made before writing
// call_invites. A query failure degrades to "nobody is busy": when it cannot be decided it is better to invite as usual than to
// silently exclude people from the call.
func (s *Service) busyAmong(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, users []string) map[string]string {
	if len(users) == 0 {
		return nil
	}
	busy, err := s.SessionRepo.BusyElsewhere(ctx, tx, callID, users, s.now())
	if err != nil {
		log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).WithFields(log.String("callId", callID)).
			Warnf("[Call] busy lookup failed, treating everyone as free users=%d: %s", len(users), log.SafeErr(err))
		return nil
	}
	return busy
}

const (
	memberInRoom  = "already_in_room"
	memberRinging = "already_ringing"
	// memberJoining: credentials obtained and on the way into the room: the initiator during CREATING, or an invitee who accepted but has not yet
	// joined the room (the invitation row carries accepted_at).
	memberJoining = "joining"
)

// The former busy_in_other_call has been removed from members[]: a busy person is not invited this time at all
// and is not "a person in the call". The busy list seen by the inviter goes through the busyMembers field of the response,
// and the busy person themselves still receives the EV-005 banner: they are outside the call and can join from the banner after hanging up the other call.

func msTime(ms int64) time.Time { return time.UnixMilli(ms) }

// sortMembers gives the member list a stable order: **when the initiator is in the room or on the way in (joining) they are always first**
// (so the client can show "who started the call" without scanning the whole list), and the rest are grouped by state:
// in the room -> on the way in -> calling (the client displays in the order sent, and connected ones must come first),
// ascending by pubkey within a group, so the client need not sort before a diff and tests need not depend on map iteration order.
//
// Pinning goes by already_in_room / joining: when the initiator is invited again after leaving the room they return to the list as
// already_ringing, and at that moment "the most important person in the call" is no longer them,
// so they are not pinned and are placed by state and pubkey.
func sortMembers(members []map[string]any, callerPubkey string) {
	pinCaller := false
	for _, m := range members {
		if m["userPubkey"] == callerPubkey && (m["status"] == memberInRoom || m["status"] == memberJoining) {
			pinCaller = true
			break
		}
	}
	sort.Slice(members, func(i, j int) bool {
		pi, pj := members[i]["userPubkey"].(string), members[j]["userPubkey"].(string)
		if pinCaller && (pi == callerPubkey || pj == callerPubkey) {
			return pi == callerPubkey
		}
		if ri, rj := memberRank(members[i]), memberRank(members[j]); ri != rj {
			return ri < rj
		}
		return pi < pj
	})
}

// memberRank: in the room -> on the way in -> calling.
func memberRank(m map[string]any) int {
	switch m["status"] {
	case memberInRoom:
		return 0
	case memberJoining:
		return 1
	}
	return 2
}
