package app

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestConnectedStateWriterTracksTransitions(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 26, 22, 30, 0, 0, time.UTC)
	connected := false
	w := &connectedStateWriter{
		dir:      dir,
		interval: time.Second,
		now:      func() time.Time { return now },
		state:    func() bool { return connected },
	}

	w.write()
	state, since, updated, ok := ReadConnectedState(dir)
	if !ok || state != "disconnected" || !since.Equal(now) || !updated.Equal(now) {
		t.Fatalf("initial = %q since=%s updated=%s ok=%v", state, since, updated, ok)
	}

	// Still disconnected a minute later: since must not move, updated must.
	now = now.Add(time.Minute)
	w.write()
	state, since, updated, ok = ReadConnectedState(dir)
	if !ok || state != "disconnected" || !since.Equal(now.Add(-time.Minute)) || !updated.Equal(now) {
		t.Fatalf("stuck = %q since=%s updated=%s ok=%v; supervisor needs the original disconnect time", state, since, updated, ok)
	}

	connected = true
	now = now.Add(30 * time.Second)
	w.write()
	state, since, _, ok = ReadConnectedState(dir)
	if !ok || state != "connected" || !since.Equal(now) {
		t.Fatalf("recovered = %q since=%s ok=%v", state, since, ok)
	}

	// Shutdown must not leave a trusted "connected" behind.
	now = now.Add(10 * time.Second)
	w.writeDisconnected()
	state, since, _, ok = ReadConnectedState(dir)
	if !ok || state != "disconnected" || !since.Equal(now) {
		t.Fatalf("shutdown = %q since=%s ok=%v", state, since, ok)
	}
}

func TestRedactReconnectErrorKeepsCloseCodeDropsIdentifiers(t *testing.T) {
	err := errors.New("websocket: close 1006 (abnormal closure): unexpected EOF for 923001234567@s.whatsapp.net")
	got := redactReconnectError(err)
	if strings.Contains(got, "923001234567") || strings.Contains(got, "s.whatsapp.net") {
		t.Fatalf("identifier leaked: %q", got)
	}
	if !strings.Contains(got, "close 1006") {
		t.Fatalf("close code lost: %q", got)
	}
	if redactReconnectError(nil) != "" {
		t.Fatal("nil error must redact to empty")
	}
}

func TestReconnectGaveUpIsDistinguishable(t *testing.T) {
	a := newTestApp(t)
	f := newFakeWA()
	f.connectErrs = []error{errors.New("websocket: close 1006 (abnormal closure): unexpected EOF")}
	a.wa = f
	err := a.reconnect(t.Context(), time.Minute, SyncPresenceModeQuiet)
	if !errors.Is(err, ErrReconnectGaveUp) {
		t.Fatalf("err = %v, want ErrReconnectGaveUp so the process exits for supervisor fresh-start", err)
	}
}
