// Package mediaprovider defines the media provider ports: the outbound Adapter + the inbound Fact.
// This package contains only provider-independent
// port types; the concrete provider implementation lives in a sub-package (stream), and the fx wiring in the fxwire sub-package.
package mediaprovider

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// Provider name. It is selected per deployment (config [media] Provider) and is also the mediaProvider value of the credential response,
// from which the client picks its native media implementation; both places must use the same literals, so they live in the port package.
const (
	ProviderStream = "stream"
)

// SessionID identifies one media connection of a participant (produced by the provider; the domain keeps the concept).
type SessionID string

type RoomRef struct {
	// Name is the callId and is never reused.
	Name string
	// URL is the room address and is **issued by the provider** (returned by CreateRoom / LookupRoom); this service does not
	// assemble it from a domain name: assembling would require a configured base url, and a wrong value would stop clients from connecting without the server noticing.
	// Once the service stores it in calls.room_url, that column is authoritative and later paths use the value on the row directly.
	URL string
}

type RoomSpec struct {
	Name            string
	MaxParticipants int
	// ExpiresAt is the **maximum lifetime** of the room, set once when the room is created and never rewritten.
	// Calls that die halfway are judged by the deadline scan of the server (creation convergence / first join / ringing / join after
	// accepting) and closed early through the room deletion task; that schedule is the server's own fallback check points
	// and not a room attribute to be synchronized to the provider.
	ExpiresAt time.Time
	// UniqueUserIDs: at most one in-room connection per identity (the foundation of session replacement semantics).
	// Stream has no matching switch; it is approximated by a cooperative client leave
	// + a server-side Eject by identity as the fallback.
	UniqueUserIDs bool
	// IsVideo and Members are the media form and the members known when the room is created.
	// Stream uses Members only to pre-register users and ignores IsVideo.
	IsVideo bool
	Members []string
	// Fresh: this is the **first** room creation for this callId (the call row has just been inserted and this request holds the creation lease).
	// A provider whose room names are not unique uses it to skip the "look up by name first" step:
	// a new callId cannot have a room yet, so the lookup would be a wasted outbound call. The continue / takeover / convergence paths must pass false,
	// because a room may exist there that was created last time while the response was lost. Stream room creation is idempotent itself and ignores this.
	Fresh bool
}

type Credential struct {
	RoomURL   string
	Token     string
	ExpiresAt time.Time
	// Provider is the mediaProvider of the credential response (one of the Provider* constants), filled in by the adapter.
	Provider string
	// Config is the mediaConfig of the credential response: additional parameters the provider needs to join a room that roomUrl / token cannot express
	// (Stream: apiKey/callType/callId). Only public values go here,
	// never any secret. When nil, the field does not appear in the response.
	Config map[string]any
}

type Participant struct {
	UserID   string
	Session  SessionID
	JoinedAt time.Time
}

// Presence is a fresh snapshot of who is in the room.
type Presence struct {
	// RoomExists=false means the room no longer exists (the basis of the room_unavailable terminal state).
	RoomExists   bool
	Participants []Participant
	// TakenAt supports the check that "only a snapshot that was started after the deadline expired and returned successfully counts as fresh".
	TakenAt time.Time
}

// Has decides whether the identity is in the snapshot (by identity, see the truncation tolerance of IdentityMatches).
func (p Presence) Has(userID string) bool {
	for _, x := range p.Participants {
		if IdentityMatches(x.UserID, userID) {
			return true
		}
	}
	return false
}

// HasSession decides whether the media connection is in the snapshot. The provider does not truncate session ids,
// so they are exact evidence of which participant a snapshot entry belongs to (identity fields may be truncated, see IdentityMatches).
func (p Presence) HasSession(session SessionID) bool {
	if session == "" {
		return false
	}
	for _, x := range p.Participants {
		if x.Session == session {
			return true
		}
	}
	return false
}

// IdentityMatches decides whether the identity field in a snapshot and a full identity belong to the same person.
//
// A provider may silently truncate the user_id of a credential (for example a snapshot API that returns only the first 36 characters
// while the webhook carries the full value). Equality comparison
// always fails on a 64-character hex pubkey, so a snapshot identity equal to the full identity, or a sufficiently long prefix of it
// (>= 32 characters, 128 bits, collision-free in practice), is treated as the same person.
func IdentityMatches(snapshotID, fullID string) bool {
	if snapshotID == "" || fullID == "" {
		return false
	}
	if snapshotID == fullID {
		return true
	}
	return len(snapshotID) >= 32 && strings.HasPrefix(fullID, snapshotID)
}

// Adapter is the outbound port: defined by the actions the domain needs, not by the provider API surface.
type Adapter interface {
	// The RoomRef returned by CreateRoom always carries a URL (the value from the provider response).
	CreateRoom(ctx *apicontext.ApiContext, spec RoomSpec) (RoomRef, error)
	// LookupRoom looks up the URL of an existing room. Used only on the creation convergence path: the response of the room creation request was lost
	// (timeout / crash) but the room was created, so the row has no room_url and the provider must be asked once.
	LookupRoom(ctx *apicontext.ApiContext, name string) (RoomRef, error)
	// IssueCredential signs locally and makes no outbound call. room.URL is required.
	IssueCredential(ctx *apicontext.ApiContext, room RoomRef, userID string, ttl time.Duration) (Credential, error)
	Snapshot(ctx *apicontext.ApiContext, room RoomRef) (Presence, error)
	DeleteRoom(ctx *apicontext.ApiContext, room RoomRef) error
	Eject(ctx *apicontext.ApiContext, room RoomRef, session SessionID) error
}

// CredentialTTLPolicy is an optional port: for provider implementations whose credential validity does not follow the domain default (Timers.TokenTTL).
// The service layer asks it before issuing: roomExpiresAt is the product maximum lifetime of the room (calls.room_exp_at), def is the domain default.
//
// Stream: the client SDK keeps the signalling connection of the whole call with this token and presents it again on every reconnect, so a 60s
// token would make any reconnect after the first minute fail; it is therefore signed up to the room lifetime (see stream.CredentialTTL).
type CredentialTTLPolicy interface {
	CredentialTTL(roomExpiresAt time.Time, def time.Duration) time.Duration
}

// Provisioner is an optional port: provided only by implementations that must register participants with the provider beforehand (Stream: pre-register users).
// Called when inviting during a group call, to register the new invitees in advance. A failure does not affect the invitation itself.
type Provisioner interface {
	Provision(ctx *apicontext.ApiContext, room RoomRef, isVideo bool, userIDs []string) error
}

// WebhookTranslator is the inbound port: it verifies the signature + translates the provider payload into a Fact, and is called by the generic webhook controller.
type WebhookTranslator interface {
	// Provider returns the provider name and also decides the inbound path /hooks/<provider>.
	Provider() string
	// Translate returns (nil, false, nil) for events unrelated to us (unsubscribed types / another call type).
	// Errors are of two kinds: errors.Is(err, ErrWebhookRejected) means permanently unprocessable (signature failure, malformed payload),
	// and the controller answers 200 without requesting redelivery; any other error is a temporary failure (e.g. fetching the verification key failed) and is answered with 503 to request redelivery.
	Translate(ctx *apicontext.ApiContext, header http.Header, rawBody []byte) (*Fact, bool, error)
}

// ErrWebhookRejected marks an inbound payload that is permanently unprocessable (see WebhookTranslator).
var ErrWebhookRejected = errors.New("webhook rejected")

// FactKind is the type of an inbound media fact.
type FactKind string

const (
	FactParticipantJoined FactKind = "participant_joined"
	FactParticipantLeft   FactKind = "participant_left"
	FactSessionEnded      FactKind = "session_ended" // one meeting session ended (the basis of the 1v1 terminal state)
)

// Fact is the domain fact the adapter produces by translating a provider webhook.
// Deduplication by ProviderEventID is a domain invariant (in the same transaction as the business update); the value comes from the provider.
type Fact struct {
	Kind            FactKind
	Room            RoomRef
	UserID          string
	Session         SessionID
	OccurredAt      time.Time // time of the media fact, not the delivery time
	ProviderEventID string
	// Reason is the leave reason given by the provider (currently only carried by the Stream participant_left); it goes to logs only and plays no part in decisions.
	Reason string
}
