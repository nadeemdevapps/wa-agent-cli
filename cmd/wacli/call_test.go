package main

import (
	"strings"
	"testing"
	"time"

	"github.com/openclaw/wacli/internal/meowcaller"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// The vendored meowcaller hooks whatsmeow's unexported nodeHandlers via
// reflection; this pins that hook against the whatsmeow version wacli
// builds with, without connecting or pairing.
func TestMeowcallerHookInstallsOnPinnedWhatsmeow(t *testing.T) {
	wa := whatsmeow.NewClient(&store.Device{}, waLog.Noop)
	caller := meowcaller.NewClient(wa)
	if err := caller.HookError(); err != nil {
		t.Fatalf("meowcaller hook failed on pinned whatsmeow: %v", err)
	}
}

func TestCallPhaseName(t *testing.T) {
	cases := map[meowcaller.CallPhase]string{
		meowcaller.CallPhaseIdle:        "idle",
		meowcaller.CallPhaseCalling:     "calling",
		meowcaller.CallPhaseRinging:     "ringing",
		meowcaller.CallPhaseConnecting:  "connecting",
		meowcaller.CallPhaseActive:      "active",
		meowcaller.CallPhaseEnded:       "ended",
		meowcaller.CallPhaseWaitingRoom: "waiting_room",
		meowcaller.CallPhase(99):        "unknown",
	}
	for phase, want := range cases {
		if got := callPhaseName(phase); got != want {
			t.Errorf("callPhaseName(%d) = %q, want %q", phase, got, want)
		}
	}
}

func TestCallCommandRejectsBadTargetsBeforeAuth(t *testing.T) {
	for _, args := range [][]string{
		{"call"},
		{"call", "123@g.us"},
		{"call", "notanumber"},
		{"call", "abc@s.whatsapp.net"},
		{"call", "123@s.whatsapp.net"},
		{"call", "1234567890:5@s.whatsapp.net"},
		{"call", "1234567890", "--ring-seconds", "0"},
		{"call", "1234567890", "--ring-seconds", "301"},
		{"call", "1234567890", "--count", "0"},
		{"call", "1234567890", "--count", "101"},
		{"call", "1234567890", "--interval", "61s"},
		{"call", "1234567890", "--interval", "-1s"},
		{"--read-only", "call", "1234567890"},
	} {
		if err := execute(args); err == nil {
			t.Errorf("execute(%q) succeeded, want error", strings.Join(args, " "))
		}
	}
}

func TestValidateCallTarget(t *testing.T) {
	valid := []types.JID{
		{User: "1234567890", Server: types.DefaultUserServer},
		{User: "123456789012345", Server: types.HiddenUserServer},
	}
	for _, jid := range valid {
		if err := validateCallTarget(jid, jid.String()); err != nil {
			t.Errorf("validateCallTarget(%s) = %v, want nil", jid, err)
		}
	}
	invalid := []types.JID{
		{User: "123", Server: types.GroupServer},
		{User: "abc", Server: types.DefaultUserServer},
		{User: "12345a", Server: types.HiddenUserServer},
		{User: "123456", Server: types.DefaultUserServer},
		{User: "1234567890123456", Server: types.DefaultUserServer},
		{User: "", Server: types.HiddenUserServer},
		{User: "1234567890", Device: 5, Server: types.DefaultUserServer},
		{User: "1234567890", RawAgent: 1, Server: types.DefaultUserServer},
	}
	for _, jid := range invalid {
		if err := validateCallTarget(jid, jid.String()); err == nil {
			t.Errorf("validateCallTarget(%s) = nil, want error", jid)
		}
	}
}

func TestIsSelfCallTarget(t *testing.T) {
	own := types.JID{User: "1234567890", Device: 3, Server: types.DefaultUserServer}
	ownLID := types.JID{User: "987654321098765", Server: types.HiddenUserServer}
	if !isSelfCallTarget(types.JID{User: "1234567890", Server: types.DefaultUserServer}, own, ownLID) {
		t.Error("own phone JID not detected as self")
	}
	if !isSelfCallTarget(ownLID, own, ownLID) {
		t.Error("own LID not detected as self")
	}
	other := types.JID{User: "1112223334", Server: types.DefaultUserServer}
	if isSelfCallTarget(other, own, ownLID, types.EmptyJID) {
		t.Error("other JID detected as self")
	}
}

func TestStopAndDrainTimer(t *testing.T) {
	// Let the timer fire so its expiry sits pending in the channel, as
	// when it fires concurrently with the peer answering.
	fired := time.NewTimer(time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	stopAndDrainTimer(fired)
	select {
	case <-fired.C:
		t.Error("drained timer still delivered an expiry")
	default:
	}

	pending := time.NewTimer(time.Hour)
	stopAndDrainTimer(pending)
	select {
	case <-pending.C:
		t.Error("stopped timer delivered an expiry")
	default:
	}
}
