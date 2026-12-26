package app

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sync/atomic"
	"time"

	"github.com/openclaw/wacli/internal/wa"
)

// ErrReconnectGaveUp marks a reconnect loop that hit its --max-reconnect
// deadline. The sync process exits with it so an external supervisor can
// fresh-start the process: a fresh process reliably connects where an
// in-process reconnect loop can stay stuck after a websocket drop.
var ErrReconnectGaveUp = errors.New("reconnect deadline exceeded; exiting for supervisor fresh-start")

var reconnectErrorRedactPattern = regexp.MustCompile(`[0-9]{7,}(@[a-z.]+)?`)

// redactReconnectError strips phone-number/JID-shaped digit runs from a dial
// error before it is logged. Websocket close codes/reasons carry no digits
// that long, so they survive for diagnosis.
func redactReconnectError(err error) string {
	if err == nil {
		return ""
	}
	return reconnectErrorRedactPattern.ReplaceAllString(err.Error(), "[redacted]")
}

// A revocation can queue both Disconnected and LoggedOut. Even if select
// chooses Disconnected first, a queued logout must prevent another dial.
func loggedOutPending(loggedOut <-chan struct{}) bool {
	select {
	case <-loggedOut:
		return true
	default:
		return false
	}
}

func (a *App) stopLoggedOut(messagesStored *atomic.Int64) (SyncResult, error) {
	a.emitOrPrint("stopping", map[string]any{
		"messages_synced": messagesStored.Load(),
		"reason":          "logged_out",
	}, "\nStopping sync (logged out).\n")
	return SyncResult{MessagesStored: messagesStored.Load()}, nil
}

func (a *App) runSyncFollow(ctx context.Context, maxReconnect time.Duration, presenceMode SyncPresenceMode, messagesStored, connectionEpoch *atomic.Int64, disconnected <-chan struct{}, loggedOut <-chan struct{}, staleReconnect <-chan staleReconnectRequest) (SyncResult, error) {
	for {
		select {
		case <-ctx.Done():
			a.emitOrPrint("stopping", map[string]any{"messages_synced": messagesStored.Load()}, "\nStopping sync.\n")
			return SyncResult{MessagesStored: messagesStored.Load()}, nil
		case req := <-staleReconnect:
			if loggedOutPending(loggedOut) {
				return a.stopLoggedOut(messagesStored)
			}
			if epoch := connectionEpoch.Load(); epoch > 0 && req.lastSuccess.Before(time.Unix(0, epoch)) {
				continue
			}
			a.emitOrPrint("stale", map[string]any{
				"threshold":     req.threshold.String(),
				"idle_duration": req.idle.String(),
				"error_count":   req.errorCount,
				"source":        req.source,
			}, "\nKeepalive has been failing for %s (threshold %s), reconnecting...\n", req.idle, req.threshold)
			// Force-close before reconnecting, matching StreamReplaced. Without this,
			// Client.Connect can see the existing socket as still live and return nil.
			a.wa.Disconnect()
		case <-disconnected:
			if loggedOutPending(loggedOut) {
				return a.stopLoggedOut(messagesStored)
			}
			a.emitOrPrint("reconnecting", nil, "Reconnecting...\n")
		case <-loggedOut:
			return a.stopLoggedOut(messagesStored)
		}
		connectionEpoch.Store(nowUTC().UnixNano())
		loggedOutDuringReconnect, err := a.reconnectWhileWatchingLogout(ctx, maxReconnect, presenceMode, loggedOut)
		if loggedOutDuringReconnect {
			return a.stopLoggedOut(messagesStored)
		}
		if err != nil {
			return SyncResult{MessagesStored: messagesStored.Load()}, err
		}
	}
}

func (a *App) runSyncUntilIdle(ctx context.Context, idleExit, maxReconnect time.Duration, presenceMode SyncPresenceMode, messagesStored, lastEvent *atomic.Int64, disconnected <-chan struct{}, loggedOut <-chan struct{}) (SyncResult, error) {
	poll := 250 * time.Millisecond
	if idleExit >= 2*time.Second {
		poll = 1 * time.Second
	}
	ticker := time.NewTicker(poll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			a.emitOrPrint("stopping", map[string]any{"messages_synced": messagesStored.Load()}, "\nStopping sync.\n")
			return SyncResult{MessagesStored: messagesStored.Load()}, nil
		case <-disconnected:
			if loggedOutPending(loggedOut) {
				return a.stopLoggedOut(messagesStored)
			}
			a.emitOrPrint("reconnecting", nil, "Reconnecting...\n")
			loggedOutDuringReconnect, err := a.reconnectWhileWatchingLogout(ctx, maxReconnect, presenceMode, loggedOut)
			if loggedOutDuringReconnect {
				return a.stopLoggedOut(messagesStored)
			}
			if err != nil {
				return SyncResult{MessagesStored: messagesStored.Load()}, err
			}
		case <-loggedOut:
			return a.stopLoggedOut(messagesStored)
		case <-ticker.C:
			if a.wa.PhoneRecoveryPending() {
				continue
			}
			last := time.Unix(0, lastEvent.Load())
			if time.Since(last) >= idleExit {
				a.emitOrPrint("idle_exit", map[string]any{
					"idle_duration":   idleExit.String(),
					"messages_synced": messagesStored.Load(),
				}, "\nIdle for %s, exiting.\n", idleExit)
				return SyncResult{MessagesStored: messagesStored.Load()}, nil
			}
		}
	}
}

// reconnect wraps ReconnectWithBackoff with an optional deadline. If maxDuration
// is positive, reconnection gives up after that long; otherwise it retries until
// ctx is cancelled.
func (a *App) reconnect(ctx context.Context, maxDuration time.Duration, presenceMode SyncPresenceMode) error {
	rctx := ctx
	var cancel context.CancelFunc
	if maxDuration > 0 {
		rctx, cancel = context.WithTimeout(ctx, maxDuration)
		defer cancel()
	}
	attempts := 0
	err := a.wa.ReconnectWithBackoff(rctx, 2*time.Second, 30*time.Second, wa.ConnectOptions{
		SuppressInitialAvailablePresence: !presenceMode.SendsAvailablePresence(),
	}, func(attempt int, attemptErr error, nextDelay time.Duration) {
		attempts = attempt
		a.emitOrPrint("reconnect_attempt_failed", map[string]any{
			"attempt":    attempt,
			"error":      redactReconnectError(attemptErr),
			"next_delay": nextDelay.String(),
		}, "Reconnect attempt %d failed: %s (retry in %s)\n", attempt, redactReconnectError(attemptErr), nextDelay)
	})
	if err != nil && ctx.Err() == nil {
		a.emitOrPrint("reconnect_gave_up", map[string]any{
			"attempts":     attempts,
			"max_duration": maxDuration.String(),
			"error":        redactReconnectError(err),
		}, "Could not reconnect after %s (%d attempts); exiting so the supervisor can fresh-start sync.\n", maxDuration, attempts)
		return fmt.Errorf("%w: could not reconnect after %s (%d attempts): %w", ErrReconnectGaveUp, maxDuration, attempts, err)
	}
	return err
}

// reconnectWhileWatchingLogout lets the terminal logout signal interrupt an
// active reconnect. Checking the channel only before reconnecting is not enough:
// LoggedOut may arrive while ReconnectWithBackoff is sleeping or dialing.
func (a *App) reconnectWhileWatchingLogout(ctx context.Context, maxDuration time.Duration, presenceMode SyncPresenceMode, loggedOut <-chan struct{}) (bool, error) {
	reconnectCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- a.reconnect(reconnectCtx, maxDuration, presenceMode)
	}()

	select {
	case <-loggedOut:
		cancel()
		<-done
		return true, nil
	case err := <-done:
		// If reconnect and logout complete together, the terminal signal still
		// wins. Otherwise it remains queued for the loop's next select.
		if loggedOutPending(loggedOut) {
			return true, nil
		}
		return false, err
	}
}
