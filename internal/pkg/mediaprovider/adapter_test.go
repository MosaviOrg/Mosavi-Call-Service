package mediaprovider

import "testing"

// IdentityMatches: after a provider truncates the credential user_id (e.g. to 36 characters), the snapshot identity is only a
// prefix of the full pubkey: equal or a prefix of >= 32 characters counts as the same person, a short prefix does not (prevents misattribution).
func TestIdentityMatches(t *testing.T) {
	full := "5c277ff4826e19674fee5e3757e8fe72b96b3d044bc074b7bb805c35d0797fb7"
	other := "6e5ddd1c0c63aa340d96a2d9269217cb72e5f1b9388274176b3b10194863cd33"
	cases := []struct {
		name     string
		snapshot string
		want     bool
	}{
		{"equal", full, true},
		{"truncated to 36 characters", full[:36], true},
		{"32-character lower bound", full[:32], true},
		{"31 characters too short", full[:31], false},
		{"empty snapshot identity", "", false},
		{"another user's prefix", other[:36], false},
	}
	for _, tc := range cases {
		if got := IdentityMatches(tc.snapshot, full); got != tc.want {
			t.Errorf("%s: got %v want %v", tc.name, got, tc.want)
		}
	}
	if IdentityMatches(full[:36], "") {
		t.Error("an empty full identity must not match")
	}
}

// Has goes through IdentityMatches; HasSession accepts only an exact session, and an empty value does not match.
func TestPresenceHasAndHasSession(t *testing.T) {
	full := "5c277ff4826e19674fee5e3757e8fe72b96b3d044bc074b7bb805c35d0797fb7"
	p := Presence{RoomExists: true, Participants: []Participant{{UserID: full[:36], Session: "sess-1"}}}
	if !p.Has(full) {
		t.Error("a truncated prefix should match Has")
	}
	if p.Has("deadbeef") {
		t.Error("an unrelated identity must not match")
	}
	if !p.HasSession("sess-1") || p.HasSession("sess-2") || p.HasSession("") {
		t.Error("HasSession accepts only an exact non-empty session")
	}
}
