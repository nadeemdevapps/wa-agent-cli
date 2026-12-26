package app

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/openclaw/wacli/internal/fsutil"
)

// ConnectedStateFile is the liveness signal an external supervisor polls to
// tell a healthy-but-quiet sync from a stuck one. HEARTBEAT only moves on
// sync activity, so a quiet healthy session looks stale there; this file is
// rewritten on a fixed ticker while sync --follow runs and records the
// transport state plus when that state began:
//
//	state=connected|disconnected since=<RFC3339> updated=<RFC3339>
//
// A supervisor can kill and fresh-start the child when state=disconnected
// has lasted past its threshold, or when updated stops advancing (the
// process itself is wedged). The file holds no account identifiers.
const ConnectedStateFile = "CONNECTED_STATE"

const connectedStateInterval = 15 * time.Second

type connectedStateWriter struct {
	dir      string
	interval time.Duration
	now      func() time.Time
	state    func() bool // true = connected and authenticated
	last     string
	since    time.Time
}

func (w *connectedStateWriter) write() {
	now := w.now().UTC()
	state := "disconnected"
	if w.state() {
		state = "connected"
	}
	if state != w.last {
		w.last = state
		w.since = now
	}
	if w.since.IsZero() {
		w.since = now
	}
	line := fmt.Sprintf("state=%s since=%s updated=%s\n",
		state, w.since.Format(time.RFC3339), now.Format(time.RFC3339))
	_ = fsutil.WritePrivateFileAtomic(filepath.Join(w.dir, ConnectedStateFile), []byte(line))
}

// writeDisconnected records a final disconnected state on shutdown so a
// leftover "connected" line is never trusted after the process exits.
func (w *connectedStateWriter) writeDisconnected() {
	now := w.now().UTC()
	if w.last != "disconnected" {
		w.last = "disconnected"
		w.since = now
	}
	line := fmt.Sprintf("state=disconnected since=%s updated=%s\n",
		w.since.Format(time.RFC3339), now.Format(time.RFC3339))
	_ = fsutil.WritePrivateFileAtomic(filepath.Join(w.dir, ConnectedStateFile), []byte(line))
}

func (w *connectedStateWriter) run(ctx context.Context) {
	w.write()
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			w.writeDisconnected()
			return
		case <-ticker.C:
			w.write()
		}
	}
}

// startConnectedStateWriter runs the liveness writer until ctx is done.
// Only follow mode needs it: one-shot sync exits on its own.
func (a *App) startConnectedStateWriter(ctx context.Context) {
	w := &connectedStateWriter{
		dir:      a.opts.StoreDir,
		interval: connectedStateInterval,
		now:      nowUTC,
		state:    func() bool { return a.wa.IsConnected() && a.wa.IsAuthed() },
	}
	go w.run(ctx)
}

// ReadConnectedState parses CONNECTED_STATE for external tooling and tests.
// ok is false when the file is missing or malformed.
func ReadConnectedState(storeDir string) (state string, since, updated time.Time, ok bool) {
	data, err := os.ReadFile(filepath.Join(storeDir, ConnectedStateFile))
	if err != nil {
		return "", time.Time{}, time.Time{}, false
	}
	for _, field := range strings.Fields(strings.TrimSpace(string(data))) {
		key, value, found := strings.Cut(field, "=")
		if !found {
			continue
		}
		switch key {
		case "state":
			state = value
		case "since":
			since, _ = time.Parse(time.RFC3339, value)
		case "updated":
			updated, _ = time.Parse(time.RFC3339, value)
		}
	}
	if state != "connected" && state != "disconnected" {
		return "", time.Time{}, time.Time{}, false
	}
	return state, since, updated, true
}
