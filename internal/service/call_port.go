// Package service is the business orchestration layer of the call service:
// The four sources (HTTP intent, media facts, final judgement on deadline, presence reconciliation) share the same set of
// conditional store updates, and whoever commits first wins (see docs/architecture.md).
package service

import (
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// Actor is the authentication context (user and device are always taken from the authentication layer, the request body is not trusted).
type Actor struct {
	Pubkey   string
	DeviceID string
}

// PushNames are the display names reported by the client at creation / invitation: they are used for the username /
// groupName of push payloads, shown when the receiving end finds no local remark. Both are optional.
type PushNames struct {
	Username  string
	GroupName string
}

// firstNames takes the display names from the variadic argument: service entries receive `names ...PushNames`, so existing calls need no change.
func firstNames(names []PushNames) PushNames {
	if len(names) == 0 {
		return PushNames{}
	}
	return names[0]
}

// Conversation is the conversation service port: membership, block lists and so on are provided authoritatively by the conversation service,
// and this service does not copy them.
//
// There is no method to "look up the conversation type by id": the conversation type is given explicitly by the client in the chatType of the request body
// (API-001). The client starts a call from a chat page, and whether it is a single or group chat is already determined when the page is opened,
// so the server need not look it up again; a false type grants no permission either: the group path still goes through the IsGroupMember check.
type Conversation interface {
	IsGroupMember(ctx *apicontext.ApiContext, groupID, user string) (bool, error)
	GroupMembers(ctx *apicontext.ApiContext, groupID string) ([]string, error)
	GroupsOf(ctx *apicontext.ApiContext, user string) ([]string, error)
}

// Device is one device of a user, merging two sources (the device directory):
//   - the Switchboard connection key switchboard:conn:<pubkey>:<deviceID> (online devices only, real time);
//   - push_tokens of the push service (including offline devices).
//
// When both sides have the same device the online connection prevails (fresher).
type Device struct {
	DeviceID  string
	OS        string // ios | android | ""
	Online    bool   // has a WS connection right now
	UpdatedAt int64  // unix seconds; online device = query time, offline device = last token report
}

// DeviceDirectory is the device directory port: it lists all devices of a user (used by the ring-status hint to tell whether
// every device of the callee reported). A pubkey that cannot be found maps to an empty slice; a total failure returns an error
// and the caller decides how to degrade.
type DeviceDirectory interface {
	Devices(ctx *apicontext.ApiContext, pubkeys []string) (map[string][]Device, error)
}

// NostrPublisher publishes the call record event (1v1 plaintext kind 104; group goes through an NIP-59 gift wrap kind 1059,
// containing a rumor of kind 3042; see the push-events document).
// Called by the Nostr task worker and retried on failure.
//
// talkMS is the real talk duration of a 1v1 call (the overlap of both parties in the room, see talkDurationMS), computed by the worker from
// call_sessions and passed in: the publisher only formats and does not touch storage; always 0 for groups.
//
// joined are the people in a group call who **have ever been in the room** (see callParticipants), also passed in by the worker;
// always nil for 1v1. The client renders "did not join this group call" from it: the group record is a single event shared by
// the whole group, and without this list there is no way to tell who did not come in.
type NostrPublisher interface {
	// kind decides which one is sent: for a group created (first activation) or ended (terminal state); a 1v1 call has only ended.
	PublishCallRecord(ctx *apicontext.ApiContext, call *call.Call, kind call.RecordKind, talkMS int64, joined []string) error
}
