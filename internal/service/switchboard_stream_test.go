package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Go-Common/appnotice"
	commonEncrypt "github.com/MosaviOrg/Mosavi-Go-Common/encrypt"
	"github.com/MosaviOrg/Mosavi-Go-Common/pushstream"
	"github.com/MosaviOrg/Mosavi-Go-Common/shardlease"
	"github.com/MosaviOrg/Mosavi-Go-Common/svcstream"
	"github.com/nbd-wtf/go-nostr"
	redisv9 "github.com/redis/go-redis/v9"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// The shard stream is written only for pubkeys that are online in the gateway registry,
// the frame = the same {category, encrypt_key, data} as SB, encrypted per person; the excluded device and critical are carried as they are; people who are not online go to Offline;
// on a Redis error all count as offline and an error is returned.
func TestSendForwardWritesShardStream(t *testing.T) {
	const (
		serverPriv = "b715f779a29e92d2d61f13e8542345f68a89f9618a7edc450f0d10410ef2b5a0"
		clientPriv = "fb7b67092022ab4482215cda6839791262bad2227916a1d829518b569660ab28"
	)
	clientPub, _ := nostr.GetPublicKey(clientPriv)
	serverPub, _ := nostr.GetPublicKey(serverPriv)
	offline := strings.Repeat("a", 64)
	c := newStreamClient(t, serverPriv)
	rdb := c.switchboardRedis.Stream
	ctx := context.Background()
	if err := shardlease.EnsureStreams(ctx, rdb, pushstream.Prefix, pushstream.Group, pushstream.Shards); err != nil {
		t.Fatal(err)
	}
	rdb.HSet(ctx, pushstream.RouteKey(clientPub), "gw-1", "1")
	data := json.RawMessage(`{"cmd":"call.end","data":{"callId":"c1"}}`)

	res, err := c.SendForwardExcludingDevice(apicontext.New(), []string{clientPub, offline, clientPub}, " "+uuidA+" ", data)
	if err != nil || !reflect.DeepEqual(res.Offline, []string{offline}) {
		t.Fatalf("SendForwardExcludingDevice = %+v, %v; want offline [%s]", res, err, offline)
	}
	got := xrangeFor(t, rdb, clientPub)
	if len(got) != 1 {
		t.Fatalf("%d entries, want 1 (deduplicated)", len(got))
	}
	if m := got[0]; m.ExcludeDeviceID != uuidA || m.DeviceID != "" || m.Priority != pushstream.PriorityCritical || m.Category != "callsvc" {
		t.Fatalf("entry = %+v", m)
	}
	var frame struct {
		Category   string `json:"category"`
		EncryptKey string `json:"encrypt_key"`
		Data       string `json:"data"`
	}
	if err := json.Unmarshal(got[0].Payload, &frame); err != nil || frame.Category != "callsvc" || frame.EncryptKey == "" {
		t.Fatalf("frame %s: %v; want encrypted callsvc frame", got[0].Payload, err)
	}
	if plain, err := commonEncrypt.HybridDecryptAES(frame.EncryptKey, frame.Data, serverPub, clientPriv); err != nil || string(plain) != string(data) {
		t.Fatalf("client decrypts %q, %v; want %s", plain, err, data)
	}
	if n := len(xrangeFor(t, rdb, offline)); n != 0 {
		t.Fatalf("offline pubkey: %d entries, want 0", n)
	}

	// No server private key configured: a plaintext frame.
	c.config.Basic.MosaviServiceNsec = ""
	if _, err := c.SendForward(apicontext.New(), []string{clientPub}, data); err != nil {
		t.Fatal(err)
	}
	got = xrangeFor(t, rdb, clientPub)
	if want := `{"category":"callsvc","data":` + string(data) + `}`; len(got) != 2 || string(got[1].Payload) != want || got[1].ExcludeDeviceID != "" {
		t.Fatalf("plaintext entry = %+v (payload %s), want payload %s", got, got[len(got)-1].Payload, want)
	}

	_ = rdb.Close()
	res, err = c.SendForward(apicontext.New(), []string{clientPub, offline}, data)
	if err == nil || !reflect.DeepEqual(res.Offline, []string{clientPub, offline}) {
		t.Fatalf("redis down: %+v, %v; want all offline and an error", res, err)
	}
}

// A conversation notification (debug endpoint) goes through the shard stream: category changed to chat-message-notification, with the target device,
// and even with the server private key configured a plaintext frame is sent by that protocol; not online in the gateway registry = Online false.
func TestSendChatMessage(t *testing.T) {
	c := newStreamClient(t, "b715f779a29e92d2d61f13e8542345f68a89f9618a7edc450f0d10410ef2b5a0")
	rdb := c.switchboardRedis.Stream
	ctx := context.Background()
	if err := shardlease.EnsureStreams(ctx, rdb, pushstream.Prefix, pushstream.Group, pushstream.Shards); err != nil {
		t.Fatal(err)
	}
	online, offline := strings.Repeat("c", 64), strings.Repeat("d", 64)
	rdb.HSet(ctx, pushstream.RouteKey(online), "gw-1", "1")
	m := appnotice.ChatMessage{ChatID: "g1", Content: "The conversation status has been updated", CreatedAt: 1791172800}

	if d, err := c.SendChatMessage(ctx, appnotice.Target{Pubkey: online, DeviceID: " " + uuidA + " "}, m); err != nil || !d.Online {
		t.Fatalf("online target: %+v, %v", d, err)
	}
	got := xrangeFor(t, rdb, online)
	want := `{"category":"chat-message-notification","data":{"chatId":"g1","content":"The conversation status has been updated","createdAt":1791172800}}`
	if len(got) != 1 || got[0].DeviceID != uuidA || got[0].Category != appnotice.ChatMessageCategory || string(got[0].Payload) != want {
		t.Fatalf("entries %+v, want one plaintext frame %s for device %s", got, want, uuidA)
	}
	if d, err := c.SendChatMessage(ctx, appnotice.Target{Pubkey: offline}, m); err != nil || d.Online {
		t.Fatalf("offline target: %+v, %v", d, err)
	}
	if _, err := c.SendChatMessage(ctx, appnotice.Target{Pubkey: online}, appnotice.ChatMessage{ChatID: "g1"}); err == nil {
		t.Fatal("invalid message must be rejected")
	}
	if n := len(xrangeFor(t, rdb, online)) + len(xrangeFor(t, rdb, offline)); n != 1 {
		t.Fatalf("%d entries, want only the first one", n)
	}
}

// The per-device online query reads switchboard:pubkey, and the UA is taken from switchboard:conn.
func TestDeviceLookups(t *testing.T) {
	c := newStreamClient(t, "")
	sb := c.switchboardRedis.Client
	pk := strings.Repeat("b", 64)
	sb.SAdd(fmt.Sprintf(switchboardPubkeyKeyFmt, pk), devA1, devB1)
	sb.HSet(fmt.Sprintf(switchboardConnKeyFmt, pk, devB1), "user_agent", "Mosavi Version/1.9.4")

	if routes, err := c.DeviceRoutes(pk); err != nil || !reflect.DeepEqual(routes, map[string]string{devA1: "", devB1: ""}) {
		t.Fatalf("DeviceRoutes = %v, %v", routes, err)
	}
	if uas := c.DeviceUserAgents(pk); !reflect.DeepEqual(uas, map[string]string{devB1: "Mosavi Version/1.9.4"}) {
		t.Fatalf("DeviceUserAgents = %v", uas)
	}
}

// Presence is consumed from the svcstream stream and handed to HandleMessage
// (confirmation window expires -> query switchboard:pubkey and no reconnect -> end).
func TestPresenceConsumer(t *testing.T) {
	var cfg config.Env
	cfg.RedisConfig.Host, cfg.RedisConfig.Port = "127.0.0.1", startRedis(t)
	cfg.Presence = config.Presence{Enabled: true, Category: "callsvc-presence-test", ConfirmMs: 10}
	sb := infra.NewSwitchboardRedis(cfg)
	t.Cleanup(func() { _ = sb.Client.Close(); _ = sb.Stream.Close() })
	routes := NewSwitchboardClient(cfg, sb)
	if !routes.Enabled() {
		t.Fatal("the switchboard client must be enabled with a Switchboard Redis")
	}
	pc := NewPresenceConsumer(cfg, nil, sb, routes)
	ender := &fakeEnder{ended: make(chan string, 1)}
	pc.watcher.ender = ender
	if err := pc.Start(); err != nil {
		t.Fatal(err)
	}
	defer pc.Stop(context.Background())

	ctx, cat, field := context.Background(), cfg.Presence.Category, sbField("d1")
	// The stream exists only after the consumer has created the group (before that Publish reports an error, and no orphan stream is created).
	for deadline := time.Now().Add(5 * time.Second); svcstream.Publish(ctx, sb.Stream, cat, presenceMsg("pk1", field)) != nil; {
		if time.Now().After(deadline) {
			t.Fatal("svcstream consumer did not provision its stream")
		}
		time.Sleep(20 * time.Millisecond)
	}
	select {
	case got := <-ender.ended:
		if got != "pk1|"+field {
			t.Fatalf("ended %s, want pk1|%s", got, field)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("presence from svcstream did not end the call")
	}
	if svc := sb.Stream.HGet(ctx, svcstream.RoutesKey, cat).Val(); svc != cat {
		t.Fatalf("route %s → %q, want %s", cat, svc, cat)
	}
}

// fakeEnder: the pre-check always hits, and on ending it records pubkey|device.
type fakeEnder struct{ ended chan string }

func (f *fakeEnder) inCallDeviceOffline(*apicontext.ApiContext, string, string) (string, bool, error) {
	return "c1", true, nil
}

func (f *fakeEnder) EndOnDeviceOffline(_ *apicontext.ApiContext, pubkey, device string) (string, bool, error) {
	f.ended <- pubkey + "|" + device
	return "c1", true, nil
}

// newStreamClient goes through the real wiring (infra builds the two clients v6 + v9).
func newStreamClient(t *testing.T, serverPriv string) *SwitchboardClient {
	var cfg config.Env
	cfg.RedisConfig.Host, cfg.RedisConfig.Port = "127.0.0.1", startRedis(t)
	cfg.Basic.MosaviServiceNsec = serverPriv
	sb := infra.NewSwitchboardRedis(cfg)
	t.Cleanup(func() { _ = sb.Client.Close(); _ = sb.Stream.Close() })
	return NewSwitchboardClient(cfg, sb)
}

func xrangeFor(t *testing.T, rdb *redisv9.Client, pubkey string) []pushstream.Message {
	t.Helper()
	stream := shardlease.StreamName(pushstream.Prefix, shardlease.ShardOf(pubkey, pushstream.Shards))
	entries, err := rdb.XRange(context.Background(), stream, "-", "+").Result()
	if err != nil {
		t.Fatal(err)
	}
	var out []pushstream.Message
	for _, e := range entries {
		m, err := pushstream.Decode(e.Values)
		if err != nil {
			t.Fatal(err)
		}
		if m.TargetPubkey == pubkey {
			out = append(out, m)
		}
	}
	return out
}

// startRedis starts a throwaway redis-server (adapted from the pushstream tests of go-common) and returns the port; skipped when the machine has none.
func startRedis(t *testing.T) int {
	t.Helper()
	path, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("redis-server not found")
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	cmd := exec.Command(path, "--port", fmt.Sprint(port), "--save", "", "--appendonly", "no")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	c := redisv9.NewClient(&redisv9.Options{Addr: fmt.Sprintf("127.0.0.1:%d", port)})
	defer c.Close()
	for deadline := time.Now().Add(5 * time.Second); c.Ping(context.Background()).Err() != nil; {
		if time.Now().After(deadline) {
			t.Fatal("redis-server did not start")
		}
		time.Sleep(20 * time.Millisecond)
	}
	return port
}

// When encryption fails for a recipient (here: a pubkey that is not a curve point), nothing is sent to that recipient:
// no plaintext frame, and it is not reported as offline either (that would hand the event to another channel). The other
// recipients still get their encrypted frame, and the error names the recipient only in masked form.
func TestSendForwardNeverFallsBackToPlaintext(t *testing.T) {
	const (
		serverPriv = "b715f779a29e92d2d61f13e8542345f68a89f9618a7edc450f0d10410ef2b5a0"
		clientPriv = "fb7b67092022ab4482215cda6839791262bad2227916a1d829518b569660ab28"
	)
	clientPub, _ := nostr.GetPublicKey(clientPriv)
	broken := strings.Repeat("f", 64)
	c := newStreamClient(t, serverPriv)
	rdb := c.switchboardRedis.Stream
	ctx := context.Background()
	if err := shardlease.EnsureStreams(ctx, rdb, pushstream.Prefix, pushstream.Group, pushstream.Shards); err != nil {
		t.Fatal(err)
	}
	rdb.HSet(ctx, pushstream.RouteKey(clientPub), "gw-1", "1")
	rdb.HSet(ctx, pushstream.RouteKey(broken), "gw-1", "1")
	data := json.RawMessage(`{"cmd":"call.incoming","data":{"callId":"c2"}}`)

	res, err := c.SendForward(apicontext.New(), []string{broken, clientPub}, data)
	if err == nil {
		t.Fatal("an encryption failure must be reported")
	}
	if strings.Contains(err.Error(), broken) {
		t.Fatalf("the error must not carry the full pubkey: %v", err)
	}
	if len(res.Offline) != 0 {
		t.Fatalf("a recipient whose encryption failed must not be handed to the offline channel, got %v", res.Offline)
	}
	if n := len(xrangeFor(t, rdb, broken)); n != 0 {
		t.Fatalf("nothing may be sent to the recipient whose encryption failed, got %d entries", n)
	}
	got := xrangeFor(t, rdb, clientPub)
	if len(got) != 1 || !strings.Contains(string(got[0].Payload), `"encrypt_key"`) || strings.Contains(string(got[0].Payload), "call.incoming") {
		t.Fatalf("the other recipient must get exactly one encrypted frame, got %+v", got)
	}
}
