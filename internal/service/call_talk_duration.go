package service

import (
	"sort"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/repo"
)

// talkDurationMS is the call duration in the record of a 1v1 call: **the overlap of the time both parties were really in the room together**.
//
// EndedAt-ConnectedAt cannot be used: EndedAt is the moment the server converged, not the moment the two parties stopped talking.
// The fallback path for leaving the room (both leave -> 5s leave-confirm -> up to 5s scan interval) makes EndedAt later than
// the last person leaving by about 10s, and the call record would gain these 10s out of nowhere. The real duration is the overlap of the in-room intervals of the two sessions
// in call_sessions: if one party leaves first, the call lasts only until that moment.
//
// When session data is unavailable (query failure / no interval) it falls back to EndedAt-ConnectedAt:
// better too long than a record without a duration.
func (s *Service) talkDurationMS(ctx *apicontext.ApiContext, c *call.Call) int64 {
	if c.CallType != call.CallTypeOneToOne || c.ConnectedAt <= 0 || c.EndedAt <= c.ConnectedAt {
		return 0
	}
	fallback := c.EndedAt - c.ConnectedAt

	spans, err := s.SessionRepo.SessionsOf(ctx, nil, c.CallID)
	if err != nil {
		return fallback
	}
	caller := presenceIntervals(spans, c.CallerPubkey, c.EndedAt)
	callee := presenceIntervals(spans, c.CalleePubkey, c.EndedAt)
	if got := overlapMS(caller, callee); got > 0 {
		return got
	}
	// ConnectedAt>0 shows that both parties really were in the room together; if the intervals yield no overlap it can only be missing data.
	return fallback
}

// callParticipants are the people in a group call who **have ever been in the room** (de-duplicated, ascending), used as the joined list of the group record.
//
// SessionsOf is used instead of JoinedUsers: publishing happens after the terminal state, when nobody is JOINED any more.
// A query failure returns an empty list and publishing goes on as usual (not worth failing to send the record), but it must be [] and not nil:
// nil serializes to "joined": null, and a client parsing an array would drop the whole record.
func (s *Service) callParticipants(ctx *apicontext.ApiContext, c *call.Call) []string {
	if c.CallType != call.CallTypeGroup {
		return nil
	}
	spans, err := s.SessionRepo.SessionsOf(ctx, nil, c.CallID)
	if err != nil {
		log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).WithFields(log.String("callId", c.CallID)).
			Warnf("[Nostr] joined lookup failed, record published with empty joined: %s", log.SafeErr(err))
		return []string{}
	}
	seen := map[string]bool{}
	out := make([]string, 0, len(spans))
	for _, sp := range spans {
		if sp.JoinedAt <= 0 || seen[sp.User] {
			continue
		}
		seen[sp.User] = true
		out = append(out, sp.User)
	}
	sort.Strings(out)
	return out
}

type interval struct{ start, end int64 }

// presenceIntervals merges the session intervals of a user into non-overlapping in-room intervals.
// A session without a leave time is closed at the call end time (endedAt): on a voluntary hang-up with /end both parties are still in the room
// and the call ends right away; a tombstone without a join time (left arrived first) has no interval and is skipped.
func presenceIntervals(spans []repo.SessionSpan, user string, endedAt int64) []interval {
	var raw []interval
	for _, sp := range spans {
		if sp.User != user || sp.JoinedAt <= 0 {
			continue
		}
		end := sp.LeftAt
		if end <= 0 || end > endedAt {
			end = endedAt
		}
		if end > sp.JoinedAt {
			raw = append(raw, interval{sp.JoinedAt, end})
		}
	}
	sort.Slice(raw, func(i, j int) bool { return raw[i].start < raw[j].start })
	var merged []interval
	for _, iv := range raw {
		if n := len(merged); n > 0 && iv.start <= merged[n-1].end {
			if iv.end > merged[n-1].end {
				merged[n-1].end = iv.end
			}
			continue
		}
		merged = append(merged, iv)
	}
	return merged
}

// overlapMS is the total overlap duration of two sets of merged intervals.
func overlapMS(a, b []interval) int64 {
	var total int64
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		start, end := a[i].start, a[i].end
		if b[j].start > start {
			start = b[j].start
		}
		if b[j].end < end {
			end = b[j].end
		}
		if end > start {
			total += end - start
		}
		if a[i].end < b[j].end {
			i++
		} else {
			j++
		}
	}
	return total
}
