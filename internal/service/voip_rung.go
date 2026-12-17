package service

import (
	"fmt"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/infra"
)

// VoipRungStore records the people who "actually received the incoming-call VoIP (Push-001) of this call", used to filter the recipients of the cancel (Push-002).
//
// Why it is needed: every iOS VoIP push must be reported to CallKit. Push-001 decides offline by person
// (a person with one online device is not pushed at all), and a person who was online at the incoming call rang over WS only and never received a VoIP; if at the end CALL_CANCEL
// were still pushed to them, their offline devices would be brought up as a "ghost incoming call" once, and their online devices would race with the WS call.end. Apple's own wording
// (Responding to VoIP Notifications from PushKit): do not cancel the call by push after the initial push, communicate over the already established
// connection. So the cancel is pushed only to people who received a VoIP (who may not be connected to signalling yet), and everyone else is wrapped up by the WS call.end.
type VoipRungStore interface {
	// Mark records the recipients whose incoming-call VoIP was accepted.
	Mark(callID string, pubkeys []string) error
	// Filter returns those of pubkeys who received the incoming-call VoIP of this call (keeping the order of the input).
	Filter(callID string, pubkeys []string) ([]string, error)
	// MarkWSOnly records the devices that were online at the incoming call and received it over WS only (already excluded from the incoming-call push).
	MarkWSOnly(callID string, deviceIDs []string) error
	// WSOnly returns the devices that received this call over WS only: they never received the incoming-call VoIP, and the cancel is not pushed to them either.
	WSOnly(callID string) ([]string, error)
	// MarkAwake records the recipient devices that fetched the active snapshot (GET /calls/active) while this call was ringing (member "<pubkey>|<device>", voipAwakeMember):
	// the app has been woken up and JS is running, and will dismiss the incoming call itself through the WS call.end (moss.PushIOSCancelSkipAwake).
	MarkAwake(callID string, deviceIDs []string) error
	// Awake returns the devices that are already awake in this call.
	Awake(callID string) ([]string, error)
}

// voipRungTTL covers the longest duration of a call from ringing to its end (of the order of the room lifetime), and entries are cleaned up automatically after it expires.
const voipRungTTL = 6 * time.Hour

const (
	voipRungKeyFmt   = "callsvc:voip-rung:%s"
	voipWSOnlyKeyFmt = "callsvc:voip-wsonly:%s"
	voipAwakeKeyFmt  = "callsvc:voip-awake:%s"
)

type redisVoipRungStore struct{ r *infra.SwitchboardRedis }

// NewVoipRungStore stores the marks in the Switchboard Redis this service is already connected to (presence also writes to the same database).
func NewVoipRungStore(r *infra.SwitchboardRedis) VoipRungStore {
	if r == nil || r.Client == nil {
		return nil
	}
	return &redisVoipRungStore{r: r}
}

func (s *redisVoipRungStore) Mark(callID string, pubkeys []string) error {
	return s.add(fmt.Sprintf(voipRungKeyFmt, callID), pubkeys)
}

func (s *redisVoipRungStore) Filter(callID string, pubkeys []string) ([]string, error) {
	if len(pubkeys) == 0 {
		return nil, nil
	}
	got, err := s.r.Client.SMembers(fmt.Sprintf(voipRungKeyFmt, callID)).Result()
	if err != nil {
		return nil, err
	}
	return intersectKeepOrder(pubkeys, got), nil
}

func (s *redisVoipRungStore) MarkWSOnly(callID string, deviceIDs []string) error {
	return s.add(fmt.Sprintf(voipWSOnlyKeyFmt, callID), deviceIDs)
}

func (s *redisVoipRungStore) WSOnly(callID string) ([]string, error) {
	return s.r.Client.SMembers(fmt.Sprintf(voipWSOnlyKeyFmt, callID)).Result()
}

func (s *redisVoipRungStore) MarkAwake(callID string, deviceIDs []string) error {
	return s.add(fmt.Sprintf(voipAwakeKeyFmt, callID), deviceIDs)
}

func (s *redisVoipRungStore) Awake(callID string) ([]string, error) {
	return s.r.Client.SMembers(fmt.Sprintf(voipAwakeKeyFmt, callID)).Result()
}

// add merges into the set and refreshes the TTL.
func (s *redisVoipRungStore) add(key string, values []string) error {
	if len(values) == 0 {
		return nil
	}
	members := make([]interface{}, len(values))
	for i, v := range values {
		members[i] = v
	}
	pipe := s.r.Client.TxPipeline()
	pipe.SAdd(key, members...)
	pipe.Expire(key, voipRungTTL)
	_, err := pipe.Exec()
	return err
}

func intersectKeepOrder(want, have []string) []string {
	set := make(map[string]struct{}, len(have))
	for _, h := range have {
		set[h] = struct{}{}
	}
	var out []string
	for _, w := range want {
		if _, ok := set[w]; ok {
			out = append(out, w)
		}
	}
	return out
}
