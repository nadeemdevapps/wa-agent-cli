package wa

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestReconnectWithBackoffReportsAttemptsAndRecovers(t *testing.T) {
	boom := errors.New("websocket: close 1006 (abnormal closure): unexpected EOF")
	calls := 0
	type report struct {
		attempt int
		err     error
		delay   time.Duration
	}
	var reports []report
	err := reconnectWithBackoff(context.Background(), func(context.Context) error {
		calls++
		if calls < 3 {
			return boom
		}
		return nil
	}, time.Millisecond, 4*time.Millisecond, func(attempt int, err error, nextDelay time.Duration) {
		reports = append(reports, report{attempt, err, nextDelay})
	})
	if err != nil {
		t.Fatalf("reconnect: %v", err)
	}
	if calls != 3 {
		t.Fatalf("connect calls = %d, want 3", calls)
	}
	if len(reports) != 2 || reports[0].attempt != 1 || reports[1].attempt != 2 {
		t.Fatalf("reports = %+v, want attempts 1 and 2", reports)
	}
	if !errors.Is(reports[0].err, boom) {
		t.Fatalf("reported error = %v, want the dial error", reports[0].err)
	}
	if reports[0].delay != time.Millisecond || reports[1].delay != 2*time.Millisecond {
		t.Fatalf("delays = %s, %s; want backoff doubling", reports[0].delay, reports[1].delay)
	}
}

func TestReconnectWithBackoffStopsAtDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	attempts := 0
	err := reconnectWithBackoff(ctx, func(context.Context) error {
		return errors.New("dial failed")
	}, 5*time.Millisecond, 10*time.Millisecond, func(attempt int, err error, nextDelay time.Duration) {
		attempts = attempt
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded so the caller can exit for a fresh start", err)
	}
	if attempts == 0 {
		t.Fatal("observer never called; failed attempts must be reported, not swallowed")
	}
}
