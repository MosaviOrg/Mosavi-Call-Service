package controller

import (
	"github.com/gin-gonic/gin"
	"go.uber.org/fx"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/req"
	_ "github.com/MosaviOrg/Mosavi-Call-Service/internal/model/res"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/server/http/middlewares"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/service"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/util/request"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/util/response"
)

// CallGroup holds the endpoints specific to group calls. Joining a group call was merged into [API-002] /accept
// (there is a single entry point for credentials), so only inviting during a call remains here.
type CallGroup struct {
	fx.In

	CallService *service.Service
	Route       *gin.RouterGroup `name:"api-v1"`
	Config      config.Env
}

func RegisterCallGroup(c CallGroup) {
	u := c.Route.Group("calls")

	u.POST("/:callId/invite", c.InviteCallMembers)
}

// InviteCallMembers godoc
// @Summary [API-005] Invite group members during a call
// @Description The inviter must be in the room; members already in the room or still ringing are skipped and not rung again. The response data is always {}
// @Tags CallGroup
// @Accept json
// @Produce json
// @Param callId path string true "Call ID"
// @Param data body req.PostInviteCallMembersParams true "Invite parameters"
// @Success 0 {object} res.Result[any] "success"
// @Failure 8606 {object} res.Result[res.CallErrorData] "Not a group member"
// @Failure 8612 {object} res.Result[res.CallErrorData] "Invite rate limit hit"
// @Router /api/v1/calls/{callId}/invite [post]
func (c *CallGroup) InviteCallMembers(ctx *gin.Context) {
	apiCtx := apicontext.NewApiContext(ctx)
	logger := log.WithTraceIds(apiCtx.GetTraceId(), apiCtx.GetRootTraceId())

	path, e := request.PathParser[req.CallIDPathParams](ctx)
	if e != nil {
		response.Error(ctx, e)
		return
	}
	body, ok := readBody(ctx)
	if !ok {
		return
	}
	params, e := request.BodyParser[req.PostInviteCallMembersParams](ctx, body)
	if e != nil {
		response.Error(ctx, e)
		return
	}

	result, bizErr := c.CallService.InviteCallMembers(apiCtx, middlewares.Actor(ctx), path.CallID, params.Invitees,
		service.PushNames{Username: params.Username, GroupName: params.GroupName})
	if bizErr != nil {
		logRejected(logger, bizErr, "[CallGroup][InviteCallMembers] callId=%s", path.CallID)
		response.Error(ctx, bizErr)
		return
	}
	response.SuccessRaw(ctx, result.Raw)
}
