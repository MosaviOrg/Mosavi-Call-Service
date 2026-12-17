package service

import (
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/logmask"
)

// stubConversation is the membership-check allow-all stub **for integration testing only** (config.Call.StubAllowAllMembership):
// see conversation_server.go for the real implementation. In production the start-up validation refuses to enable it (see the config validation).

type stubConversation struct {
	allowAll bool
}

func (e stubConversation) IsGroupMember(ctx *apicontext.ApiContext, groupID, user string) (bool, error) {
	if e.allowAll {
		log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
			Warnf("[Conversation] group membership check stubbed to allow groupId=%s user=%s", groupID, logmask.Pubkey(user))
		return true, nil
	}
	return false, nil
}

func (e stubConversation) GroupMembers(ctx *apicontext.ApiContext, groupID string) ([]string, error) {
	log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
		Warnf("[Conversation] group members stubbed to empty groupId=%s", groupID)
	return nil, nil
}

func (e stubConversation) GroupsOf(_ *apicontext.ApiContext, _ string) ([]string, error) {
	return nil, nil
}
