package xerror

import "github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"

// Package xerror holds the business response codes and business errors (see docs/response-codes.md).
// Code is a business response code.
// The HTTP status is always 200 and success or failure is told by the code in the body; adjusting the 8xxx ranges only changes the numbers.
type Code int

const (
	CodeSuccess Code = 0

	// VE parameter / authentication range 8400-8499
	CodeInvalidParam  Code = 8400
	CodeMissingPubkey Code = 8404
	// 8405 / 8410 / 8614 / 8615 / 8616 are retired. **Numbers are not reused**: a client that still knows the
	// old meaning of a number would show the wrong text for a new one.

	// Encrypted transport error code (a **range shared across services**, not part of this service's VE/SE/BE 8xxx).
	// 6409 has the same value in go-common/xerror and the other Mosavi services, and the client handles it with the same code;
	// giving it a separate 8xxx number would only force the client to write one more branch.
	CodeDecryptRequestFailed Code = 6409

	// SE system range 8500-8599
	CodeInternalError Code = 8501
	CodeDatabaseError Code = 8502

	// BE business range 8600-8699
	CodeCallerBusy      Code = 8601
	CodeCalleeBusy      Code = 8602
	CodeCallCreating    Code = 8603
	CodeCallRateLimited Code = 8604
	// CodeRoomCreateFailed currently has **no producer**: since the idempotency key was retired, the scanner releases the active slot
	// in the same transaction in which it marks a call whose room creation failed as FAILED, so a client resend no longer hits it but
	// directly creates a new call and succeeds, which is better for the user than "failed, please redial". The definition is kept because it is still
	// listed in the response-code document, and because there should be a termination signal when the provider is unavailable for a long time (currently the client keeps retrying and receiving CALL_CREATING).
	// To restore that signal, add a limit on creation retry count / time window, not an idempotency record.
	CodeRoomCreateFailed        Code = 8605
	CodeCallAlreadyAnswered     Code = 8606
	CodeGroupCallCreating       Code = 8607
	CodeParticipantLimitReached Code = 8608
	CodeCallParticipantRequired Code = 8609
	CodeCallStateInvalid        Code = 8610
	CodeNotGroupMember          Code = 8611
	CodeInviteRateLimited       Code = 8612
	// CodeCallGlareLost means losing a mutual dial (glare); it is kept apart from CodeCalleeBusy (the other party is in a call with a third party).
	// Merging them into one code would force the client to add a branch "first check whether this peer has an incoming-call UI locally", while in a glare case
	// there is no guarantee whether the incoming call or the error arrives first: if the call has not arrived the check finds nothing, so a "peer is busy" toast appears
	// and the incoming call rings a second later. The decision is made by the server, and the client has no branch for this code (client handling principle 5 in the response-code document).
	CodeCallGlareLost Code = 8613
	// When all invitees are busy the call is still created, and the initiator waits alone in the empty-room grace period
	// (there is no "all invitees busy" error).
)

// fallbackToastKey is the generic frontend error text (cms: "Operation failed, please try again later.\nError code: "),
// used for every code without a dedicated text, with the error code appended at the end.
const fallbackToastKey = "universal_fallback_action_failed_with_error_code_tip"

// toastKeys are the codes that have a dedicated text.
var toastKeys = map[Code]string{
	CodeCalleeBusy:        "call_caller_busy_full_tip",
	CodeCallRateLimited:   "call_rate_limited_tip",
	CodeInviteRateLimited: "call_rate_limited_tip",
	CodeNotGroupMember:    "universal_group_chat_not_member_toast",
}

// preferredToastKeys are dedicated texts that are **not yet confirmed to be registered in cms**.
// The difference from toastKeys: when the entry is missing it does not fall back to the key itself (which would show the raw key to the user),
// but to the generic error text + error code, so behaviour is unchanged until the entry is registered and takes effect automatically afterwards.
//
//	8601 CALLER_BUSY: the client shows a toast "you are in a call"; no matching key exists
//	8608 PARTICIPANT_LIMIT_REACHED: the client shows a toast "the call is full"
//	8610 CALL_STATE_INVALID: the client converges silently and shows no toast; a text that does not expose the error code is still given,
//	     for clients that still display the server msg directly (the error code must not be exposed)
var preferredToastKeys = map[Code]string{
	CodeCallerBusy:              "call_self_busy_tip",
	CodeParticipantLimitReached: "call_participant_limit_tip",
	CodeCallStateInvalid:        "call_state_changed_tip",
}

// ToastText is one candidate text for the msg of a failure envelope: a key + whether to append the error code after the text.
type ToastText struct {
	Key      string
	WithCode bool
}

// ToastTexts returns the candidate texts for the msg of a failure envelope in priority order (the msg of every failure response is multi-language).
// The renderer takes the first candidate whose entry exists; if none matches it uses the key of the **last** candidate itself.
func (c Code) ToastTexts() []ToastText {
	if k, ok := toastKeys[c]; ok {
		return []ToastText{{Key: k}}
	}
	fallback := ToastText{Key: fallbackToastKey, WithCode: true}
	if k, ok := preferredToastKeys[c]; ok {
		return []ToastText{{Key: k}, fallback}
	}
	return []ToastText{fallback}
}

// ToastKey returns the preferred text key; withCode means the error code is appended after the text.
func (c Code) ToastKey() (key string, withCode bool) {
	t := c.ToastTexts()[0]
	return t.Key, t.WithCode
}

// BizError carries a business code and (optionally) the convergence information of a located call;
// a business failure must also let the client advance its local version (client handling principle 4 in the response-code document).
//
// Message is an internal diagnostic string and goes to logs only; the msg of a failure envelope is rendered by response from Code.ToastKey
// into text in the language of the requester.
type BizError struct {
	Code         Code
	Message      string
	CallID       string
	State        call.State
	StateVersion int64
	// Cause is the underlying error of an internal error (8501), for the one ERROR line the controller writes; it is
	// never sent to the client.
	Cause error
}

func (e *BizError) Error() string { return e.Message }

func Errf(code Code, msg string) *BizError { return &BizError{Code: code, Message: msg} }

func (e *BizError) WithCall(c *call.Call) *BizError {
	if c != nil {
		e.CallID, e.State, e.StateVersion = c.CallID, c.State, c.StateVersion
	}
	return e
}
