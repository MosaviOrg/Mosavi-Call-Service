package request

import (
	"strings"
	"testing"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/req"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
)

// The request body is validated by the binding tag of the req structs, and anything invalid is always VE-001 (8400).
func TestBodyParserValidatesBindingTags(t *testing.T) {
	pk := strings.Repeat("a", 64)
	if _, e := BodyParser[req.PostCreateCallParams](nil, []byte(`{"conversationId":"`+pk+`","chatType":1}`)); e != nil {
		t.Fatalf("a valid request was rejected: %+v", e)
	}
	for _, body := range []string{
		`{"chatType":1}`,
		`{"conversationId":"abc","chatType":1}`,
		`{"conversationId":"` + pk + `","chatType":3}`,
		`{"conversationId":"` + pk + `","chatType":2,"invitees":["x"]}`,
	} {
		if _, e := BodyParser[req.PostCreateCallParams](nil, []byte(body)); e == nil || e.Code != xerror.CodeInvalidParam {
			t.Errorf("%s: want 8400, got %+v", body, e)
		}
	}
	if _, e := BodyParser[req.PostInviteCallMembersParams](nil, []byte(`{"invitees":[]}`)); e == nil || e.Code != xerror.CodeInvalidParam {
		t.Errorf("empty invitees should be rejected, got %+v", e)
	}
}

// [API-008] alerted is required and false is valid (*bool + required rejects only absence, not false); an overlong reason is rejected.
func TestBodyParserRingStatus(t *testing.T) {
	for _, body := range []string{`{"alerted":false,"reason":"filtered"}`, `{"alerted":true}`} {
		p, e := BodyParser[req.PostRingStatusParams](nil, []byte(body))
		if e != nil || p.Alerted == nil {
			t.Fatalf("%s: a valid request was rejected: %+v", body, e)
		}
	}
	for _, body := range []string{`{}`, `{"reason":"filtered"}`, `{"alerted":false,"reason":"` + strings.Repeat("x", 33) + `"}`} {
		if _, e := BodyParser[req.PostRingStatusParams](nil, []byte(body)); e == nil || e.Code != xerror.CodeInvalidParam {
			t.Errorf("%s: want 8400, got %+v", body, e)
		}
	}
}

// [API-008] callerFriend is optional: absent -> nil, distinct from an explicit false; true is parsed as is.
func TestBodyParserRingStatusCallerFriend(t *testing.T) {
	for body, want := range map[string]string{
		`{"alerted":false}`:                      "nil",
		`{"alerted":false,"callerFriend":false}`: "false",
		`{"alerted":false,"callerFriend":true}`:  "true",
	} {
		p, e := BodyParser[req.PostRingStatusParams](nil, []byte(body))
		if e != nil {
			t.Fatalf("%s: a valid request was rejected: %+v", body, e)
		}
		got := "nil"
		if p.CallerFriend != nil {
			got = map[bool]string{true: "true", false: "false"}[*p.CallerFriend]
		}
		if got != want {
			t.Errorf("%s: callerFriend want %s, got %s", body, want, got)
		}
	}
}
