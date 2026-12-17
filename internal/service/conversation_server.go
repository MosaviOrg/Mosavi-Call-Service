package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	neturl "net/url"
	"strings"
	"sync"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/util/request"
)

// Conversation service adapter: group membership is provided authoritatively by the MOSS API, and this service does not copy it.
//
// Interface conventions (MOSS API group endpoints):
//   GET {ApiBaseUrl}{GroupMembersPath}?group_id=X → {code,msg,data:{groupMembers:[]}}
//   GET {ApiBaseUrl}{UserGroupsPath}?pubkey=X     → {code,msg,data:{groupIds:[]}}
// HTTP is always 200 and success is told by the code in the body: judging only the HTTP status would treat "query failed" as "not a member".

const (
	mossCodeOK           = 0
	mossCodeNoGroupsUser = 4702 // the user belongs to no group: an empty list, not an error
	mossCodeNoMembers    = 4707 // no members found in the group: an empty list, not an error

	mossDefaultTimeout  = 5 * time.Second
	mossDefaultCacheTTL = 10 * time.Second
	// The query parameter names of the two group endpoints are inconsistent (that is how they are, not a typo):
	// /group/members uses group_id and /group/gen-pubkey uses groupId.
	mossGroupIDQueryParam       = "group_id"
	mossGenKeyGroupIDQueryParam = "groupId"
	mossPubkeyQueryParam        = "pubkey"

	// The chatType values of the burn-after-reading endpoint (used as a path segment).
	mossChatTypeDM    = "dm"
	mossChatTypeGroup = "group"
)

type mossEnvelope[T any] struct {
	Code int    `json:"code"`
	Msg  string `json:"msg"`
	Data T      `json:"data"`
}

type mossGroupMembersData struct {
	GroupMembers []string `json:"groupMembers"`
}

type mossUserGroupsData struct {
	GroupIDs []string `json:"groupIds"`
}

// mossEphemeralData is the burn-after-reading configuration (note that the json tag of Enable is enabled, not enable).
type mossEphemeralData struct {
	Type    string `json:"type"`
	ChatID  string `json:"chatId"`
	TtlSecs int64  `json:"ttlSecs"`
	Enable  bool   `json:"enabled"`
}

type mossGenPubkeyData struct {
	// Field names follow the gen-pubkey endpoint; both spellings are accepted in case of interface version differences.
	GenPubkey string `json:"genPubkey"`
	Pubkey    string `json:"pubkey"`
}

// ConversationService implements the Conversation port and also provides the group gen pubkey for Nostr.
type ConversationService struct {
	config config.Env
	http   *http.Client

	// Creating one group call has to validate the initiator + all invitees, and activation also has to fetch the members to send the banner;
	// without a cache the same query would be issued N times for the same group. The TTL is very short, and a member change lags by at most one TTL.
	cache sync.Map // key → cacheEntry
}

type cacheEntry struct {
	value   []string
	expires time.Time
}

func NewConversationService(cfg config.Env) *ConversationService {
	timeout := mossDefaultTimeout
	if s := cfg.Moss.TimeoutSec; s > 0 {
		timeout = time.Duration(s) * time.Second
	}
	return &ConversationService{
		config: cfg,
		http:   &http.Client{Timeout: timeout},
	}
}

// NewConversation binds to the Conversation port (for fx wiring).
// With StubAllowAllMembership=true it returns the integration-testing stub (production is blocked by the start-up validation).
func NewConversation(cfg config.Env, svc *ConversationService) Conversation {
	if cfg.Call.StubAllowAllMembership {
		// A start-up log that belongs to no request chain, so it uses the package-level function.
		log.Warnf("[Conversation] membership check stubbed to allow-all; MUST NOT be enabled in production")
		return stubConversation{allowAll: true}
	}
	return svc
}

func (s *ConversationService) enabled() bool {
	return strings.TrimSpace(s.config.Moss.ApiBaseUrl) != ""
}

func (s *ConversationService) cacheTTL() time.Duration {
	if s := s.config.Moss.MemberCacheTTLSec; s > 0 {
		return time.Duration(s) * time.Second
	}
	return mossDefaultCacheTTL
}

func (s *ConversationService) cached(key string) ([]string, bool) {
	v, ok := s.cache.Load(key)
	if !ok {
		return nil, false
	}
	e := v.(cacheEntry)
	if time.Now().After(e.expires) {
		s.cache.Delete(key)
		return nil, false
	}
	return e.value, true
}

func (s *ConversationService) putCache(key string, value []string) {
	s.cache.Store(key, cacheEntry{value: value, expires: time.Now().Add(s.cacheTTL())})
}

// get issues one signed GET. path must include the query (the Path field verified by the gateway includes the query),
// and userAgent is always empty (there is no User-Agent in the gateway signParams, and a non-empty value would fail verification).
func mossGet[T any](ctx *apicontext.ApiContext, s *ConversationService, path string, okCodes ...int) (T, error) {
	var zero T
	headers, err := request.MossApiReqHeaderParse(s.config, http.MethodGet, path, "", map[string]any{})
	if err != nil {
		return zero, fmt.Errorf("moss: sign request: %w", err)
	}
	url := strings.TrimRight(s.config.Moss.ApiBaseUrl, "/") + path
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return zero, err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.http.Do(req)
	if err != nil {
		// *url.Error quotes the whole URL, and the query of some paths carries a user pubkey: only the cause is kept.
		var ue *neturl.Error
		if errors.As(err, &ue) && ue.Err != nil {
			err = ue.Err
		}
		return zero, fmt.Errorf("moss: request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return zero, err
	}
	if resp.StatusCode != http.StatusOK {
		return zero, fmt.Errorf("moss: status %d bodyBytes=%d", resp.StatusCode, len(body))
	}

	var env mossEnvelope[T]
	if err := json.Unmarshal(body, &env); err != nil {
		return zero, fmt.Errorf("moss: decode: %w", err)
	}
	if env.Code == mossCodeOK {
		return env.Data, nil
	}
	for _, c := range okCodes {
		if env.Code == c {
			// A business "empty result", not a fault: the zero value is returned.
			return zero, nil
		}
	}
	// The message comes from the Moss API and ends up in log lines: bounded and scrubbed here.
	return zero, fmt.Errorf("moss: code %d: %s", env.Code, log.Clip(env.Msg, 200))
}

// GroupMembers returns the list of group member pubkeys. A dissolved group returns an empty list (not an error).
func (s *ConversationService) GroupMembers(ctx *apicontext.ApiContext, groupID string) ([]string, error) {
	if !s.enabled() {
		return nil, fmt.Errorf("moss api not configured")
	}
	key := "members:" + groupID
	if v, ok := s.cached(key); ok {
		return v, nil
	}
	path := fmt.Sprintf("%s?%s=%s", s.config.Moss.GroupMembersPath, mossGroupIDQueryParam, groupID)
	data, err := mossGet[mossGroupMembersData](ctx, s, path, mossCodeNoMembers)
	if err != nil {
		return nil, err
	}
	s.putCache(key, data.GroupMembers)
	return data.GroupMembers, nil
}

// IsGroupMember decides membership. MOSS has no separate decision endpoint, and the common practice across services is
// to fetch all members and compare locally.
//
// ⚠️ A query failure must return an error and not false: upstream treats both error and false as "not a member" and rejects,
// but the two differ in meaning: an error is seen by logs and alerts, while a silent false is not.
func (s *ConversationService) IsGroupMember(ctx *apicontext.ApiContext, groupID, user string) (bool, error) {
	members, err := s.GroupMembers(ctx, groupID)
	if err != nil {
		return false, err
	}
	for _, m := range members {
		if m == user {
			return true, nil
		}
	}
	return false, nil
}

// GroupsOf returns the list of groups the user belongs to. When the user belongs to no group MOSS returns 4702, which is treated as an empty list.
func (s *ConversationService) GroupsOf(ctx *apicontext.ApiContext, user string) ([]string, error) {
	if !s.enabled() {
		return nil, fmt.Errorf("moss api not configured")
	}
	key := "groups:" + user
	if v, ok := s.cached(key); ok {
		return v, nil
	}
	path := fmt.Sprintf("%s?%s=%s", s.config.Moss.UserGroupsPath, mossPubkeyQueryParam, user)
	data, err := mossGet[mossUserGroupsData](ctx, s, path, mossCodeNoGroupsUser)
	if err != nil {
		return nil, err
	}
	s.putCache(key, data.GroupIDs)
	return data.GroupIDs, nil
}

// GroupGenPubkey returns the gen pubkey of a group (the p tag of the Nostr group call record).
//
// The query parameter name and the response field name follow the queryUserGroupKeys of the MOSS API (?groupId= / data.genPubkey);
// keeping the pubkey fallback is only a defence and is normally never reached.
func (s *ConversationService) GroupGenPubkey(ctx *apicontext.ApiContext, groupID string) (string, error) {
	if !s.enabled() || strings.TrimSpace(s.config.Moss.UserGroupsGenKey) == "" {
		return "", fmt.Errorf("moss gen-pubkey not configured")
	}
	path := fmt.Sprintf("%s?%s=%s", s.config.Moss.UserGroupsGenKey, mossGenKeyGroupIDQueryParam, groupID)
	data, err := mossGet[mossGenPubkeyData](ctx, s, path)
	if err != nil {
		return "", err
	}
	if data.GenPubkey != "" {
		return data.GenPubkey, nil
	}
	return data.Pubkey, nil
}

// CallEphemeralConfig queries the burn-after-reading configuration of the conversation this call belongs to (queryChatEphemeralConfig of the MOSS API).
// A returned ttlSecs<=0 means it is not enabled.
//
// ⚠️ There are two kinds of chatId in the interface path, do not mix them up:
//   - group chat: it is the groupId;
//   - 1v1: the hex of sha256 (the two pubkeys sorted and concatenated), **not** the conversationId
//     (the same value is also the i tag of the Nostr event, computed locally by nostr_server).
func (s *ConversationService) CallEphemeralConfig(ctx *apicontext.ApiContext, c *call.Call) (int64, error) {
	if !s.enabled() || strings.TrimSpace(s.config.Moss.EphemeralPath) == "" {
		return 0, fmt.Errorf("moss ephemeral config not configured")
	}
	chatType, chatID := mossChatTypeGroup, c.GroupID
	if c.CallType != call.CallTypeGroup {
		chatType, chatID = mossChatTypeDM, dmChatID(c.CallerPubkey, c.CalleePubkey)
	}
	if chatID == "" {
		return 0, fmt.Errorf("cannot derive ephemeral chat id for call %s", c.CallID)
	}

	// Path-segment form, no query; the signed Path matches the request path.
	path := fmt.Sprintf("%s/%s/%s", strings.TrimRight(s.config.Moss.EphemeralPath, "/"), chatType, chatID)
	data, err := mossGet[mossEphemeralData](ctx, s, path)
	if err != nil {
		return 0, err
	}
	if !data.Enable || data.TtlSecs <= 0 {
		return 0, nil
	}
	return data.TtlSecs, nil
}
