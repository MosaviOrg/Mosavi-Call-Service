// Package req holds the inbound request structs (with binding / validate tags, validated uniformly by the util/request parser).
package req

// PostCreateCallParams [API-001] Create call.
type PostCreateCallParams struct {
	// ConversationID: the peer pubkey when chatType=1, the groupId when chatType=2.
	ConversationID string `json:"conversationId" binding:"required,hexadecimal,len=64"`
	// ChatType: 1=1v1, 2=group chat. Given explicitly by the client; the server does not look it up (API-001).
	ChatType int      `json:"chatType" binding:"required,oneof=1 2"`
	IsVideo  bool     `json:"isVideo"`
	Invitees []string `json:"invitees" binding:"omitempty,max=50,dive,hexadecimal,len=64"`
	// Username / GroupName: the original names from the metadata of the initiator (inviter) and the original group name,
	// used only in push payloads, shown when the receiving end finds no local remark. Optional: when absent the server sends an empty string
	// (the groupName of group incoming / missed calls has its own fallback, see service.pushGroupName). The length limit keeps the push payload within bounds.
	Username  string `json:"username" binding:"omitempty,max=256"`
	GroupName string `json:"groupName" binding:"omitempty,max=256"`
}

// PostInviteCallMembersParams [API-005] Invite group members during a call.
type PostInviteCallMembersParams struct {
	Invitees []string `json:"invitees" binding:"required,min=1,max=50,dive,hexadecimal,len=64"`
	// Username / GroupName: the original names from the metadata of the initiator (inviter) and the original group name,
	// used only in push payloads, shown when the receiving end finds no local remark. Optional: when absent the server sends an empty string
	// (the groupName of group incoming / missed calls has its own fallback, see service.pushGroupName). The length limit keeps the push payload within bounds.
	Username  string `json:"username" binding:"omitempty,max=256"`
	GroupName string `json:"groupName" binding:"omitempty,max=256"`
}

// CallIDPathParams holds the path parameters of all /calls/{callId}/* endpoints.
type CallIDPathParams struct {
	CallID string `uri:"callId" binding:"required,uuid"`
}

// PostRingStatusParams [API-008] The callee device reports whether the incoming call of this call alerted the user on that device.
type PostRingStatusParams struct {
	// Alerted is required: false = the system did not alert the user (for example iOS do-not-disturb / Focus filtered the CallKit incoming call);
	// true = retract an earlier false.
	Alerted *bool `json:"alerted" binding:"required"`
	// CallerFriend is optional: whether the callee client judged the caller to be one of its friends (the hint is shown only between friends;
	// this service has no access to the friend relation and trusts the protected party). With alerted=false only true is recorded; absent / false is not.
	// *bool tells "absent" apart from false (both are logged only); alerted=true (retract) ignores it.
	CallerFriend *bool `json:"callerFriend"`
	// Reason goes into the logs only (for example "filtered") and takes no part in the decision.
	Reason string `json:"reason" binding:"omitempty,max=32"`
}
