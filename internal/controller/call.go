// Package controller exposes the HTTP contract of the call service (see docs/api.yaml).
package controller

import (
	"io"

	"github.com/gin-gonic/gin"
	"go.uber.org/fx"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/req"
	_ "github.com/MosaviOrg/Mosavi-Call-Service/internal/model/res"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/logmask"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/server/http/middlewares"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/service"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/util/request"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/util/response"
)

// Call holds the 1v1 call lifecycle endpoints (create / accept / end).
type Call struct {
	fx.In

	CallService *service.Service
	Route       *gin.RouterGroup `name:"api-v1"`
	Config      config.Env
}

func RegisterCall(c Call) {
	u := c.Route.Group("calls")

	u.POST("", c.CreateCall)
	// accept is the only entry point that returns credentials for joining the room: 1v1 accept and group join share one endpoint,
	// and the server dispatches by the chatType of the call itself ([API-004] /join was merged into it; the number is left unused and not renumbered).
	u.POST("/:callId/accept", c.AcceptCall)
	u.POST("/:callId/end", c.EndCall)
}

// CreateCall godoc
// @Summary [API-001] Create call
// @Description Creates a 1v1 or group call; the conversation type is given explicitly by chatType
// @Tags Call
// @Accept json
// @Produce json
// @Param data body req.PostCreateCallParams true "Create call parameters"
// @Success 0 {object} res.Result[any] "success"
// @Failure 8400 {object} res.Result[res.CallErrorData] "Parameter validation failed"
// @Failure 8601 {object} res.Result[res.CallErrorData] "Caller is busy"
// @Failure 8602 {object} res.Result[res.CallErrorData] "Callee is busy"
// @Router /api/v1/calls [post]
func (c *Call) CreateCall(ctx *gin.Context) {
	apiCtx := apicontext.NewApiContext(ctx)
	logger := log.WithTraceIds(apiCtx.GetTraceId(), apiCtx.GetRootTraceId())

	body, ok := readBody(ctx)
	if !ok {
		return
	}
	params, e := request.BodyParser[req.PostCreateCallParams](ctx, body)
	if e != nil {
		response.Error(ctx, e)
		return
	}

	result, bizErr := c.CallService.CreateCall(apiCtx, middlewares.Actor(ctx),
		service.ChatType(params.ChatType), params.ConversationID, params.IsVideo, params.Invitees,
		service.PushNames{Username: params.Username, GroupName: params.GroupName})
	if bizErr != nil {
		// A rejection must be searchable by "who called whom" (entry point for busy / mutual-dial / version / rate-limit investigations): include the initiator,
		// the peer (1v1 = peer pubkey, group = groupId) and the business code; if a call exists (busy / mutual dial / creating) also include callId.
		logRejected(logger, bizErr, "[Call][CreateCall] actor=%s chatType=%d peer=%s invitees=%d",
			logmask.Pubkey(middlewares.Actor(ctx).Pubkey), params.ChatType, conversationLabel(params.ChatType, params.ConversationID), len(params.Invitees))
		response.Error(ctx, bizErr)
		return
	}
	// Only the call id and state of the response are logged (never the whole response, which carries the room credential):
	// the create / reuse response is the only write response without a callId path parameter,
	// so it is the only way to match it to a root trace when investigating.
	logger.Infof("[Call][CreateCall] ok chatType=%d conversationId=%s isVideo=%t invitees=%d callId=%v state=%v",
		params.ChatType, conversationLabel(params.ChatType, params.ConversationID), params.IsVideo, len(params.Invitees),
		result.Data["callId"], result.Data["state"])
	response.SuccessRaw(ctx, result.Raw)
}

// AcceptCall godoc
// @Summary [API-002] Accept call / join group call
// @Description The only entry point that returns credentials for joining the room; for 1v1 the server arbitrates with CAS (only the first device succeeds), group calls have no preemption
// @Tags Call
// @Accept json
// @Produce json
// @Param callId path string true "Call ID"
// @Success 0 {object} res.Result[any] "success"
// @Failure 8610 {object} res.Result[res.CallErrorData] "Already answered on another device"
// @Router /api/v1/calls/{callId}/accept [post]
func (c *Call) AcceptCall(ctx *gin.Context) {
	c.callOp(ctx, "AcceptCall", func(apiCtx *apicontext.ApiContext, callID string) (*service.Result, *xerror.BizError) {
		return c.CallService.AcceptCall(apiCtx, middlewares.Actor(ctx), callID)
	})
}

// EndCall godoc
// @Summary [API-003] End call
// @Description Unified termination entry point; the action and reason are decided by the server from state + role + device, the client sends none; the response data is always {}
// @Tags Call
// @Accept json
// @Produce json
// @Param callId path string true "Call ID"
// @Success 0 {object} res.Result[any] "success"
// @Failure 8604 {object} res.Result[res.CallErrorData] "The call state does not allow this operation"
// @Router /api/v1/calls/{callId}/end [post]
func (c *Call) EndCall(ctx *gin.Context) {
	c.callOp(ctx, "EndCall", func(apiCtx *apicontext.ApiContext, callID string) (*service.Result, *xerror.BizError) {
		return c.CallService.EndCall(apiCtx, middlewares.Actor(ctx), callID)
	})
}

// callOp is the common skeleton of "read callId from the path + invoke + write the response".
func (c *Call) callOp(ctx *gin.Context, op string,
	fn func(*apicontext.ApiContext, string) (*service.Result, *xerror.BizError)) {
	apiCtx := apicontext.NewApiContext(ctx)
	logger := log.WithTraceIds(apiCtx.GetTraceId(), apiCtx.GetRootTraceId())

	path, e := request.PathParser[req.CallIDPathParams](ctx)
	if e != nil {
		response.Error(ctx, e)
		return
	}

	result, bizErr := fn(apiCtx, path.CallID)
	if bizErr != nil {
		logRejected(logger, bizErr, "[Call][%s] callId=%s", op, path.CallID)
		response.Error(ctx, bizErr)
		return
	}
	response.SuccessRaw(ctx, result.Raw)
}

// conversationLabel is the conversation id as it may appear in a log: for a 1v1 call it is the peer public key (shortened),
// for a group call it is the group id.
func conversationLabel(chatType int, id string) string {
	if chatType == int(service.ChatTypeDM) {
		return logmask.Pubkey(id)
	}
	return id
}

func readBody(c *gin.Context) ([]byte, bool) {
	body, err := io.ReadAll(io.LimitReader(c.Request.Body, 1<<20))
	if err != nil {
		response.Error(c, xerror.Errf(xerror.CodeInvalidParam, "unreadable body"))
		return nil, false
	}
	return body, true
}
