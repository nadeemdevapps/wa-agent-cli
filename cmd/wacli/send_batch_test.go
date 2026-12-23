package main

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestParseBatchMessages(t *testing.T) {
	messages, err := parseBatchMessages("hi 😀\r\n\r\nsecond\n  \nthird")
	if err != nil {
		t.Fatalf("parseBatchMessages: %v", err)
	}
	if len(messages) != 3 || messages[0] != "hi 😀" || messages[2] != "third" {
		t.Fatalf("messages = %#v", messages)
	}
	if _, err := parseBatchMessages("\n \n"); err == nil {
		t.Fatal("empty batch accepted")
	}
}

func TestReadBatchMessagesFromStdin(t *testing.T) {
	messages, err := readBatchMessages(strings.NewReader("one\ntwo\n"), "")
	if err != nil {
		t.Fatalf("readBatchMessages: %v", err)
	}
	if len(messages) != 2 {
		t.Fatalf("messages = %#v", messages)
	}
}

func TestRunBatchSendStartToStartInterval(t *testing.T) {
	now := time.Unix(100, 0)
	var starts []time.Duration
	var sleeps []time.Duration
	results, err := runBatchSendWithClock(context.Background(), []string{"one", "two", "three"}, time.Second,
		func(ctx context.Context, index int, message string) (batchSendResult, error) {
			starts = append(starts, now.Sub(time.Unix(100, 0)))
			now = now.Add(200 * time.Millisecond) // simulated send duration
			return batchSendResult{ID: message}, nil
		},
		func() time.Time { return now },
		func(ctx context.Context, d time.Duration) {
			sleeps = append(sleeps, d)
			now = now.Add(d)
		})
	if err != nil {
		t.Fatalf("runBatchSendWithClock: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("results = %#v", results)
	}
	wantStarts := []time.Duration{0, time.Second, 2 * time.Second}
	for i := range wantStarts {
		if starts[i] != wantStarts[i] {
			t.Fatalf("starts = %v, want %v", starts, wantStarts)
		}
	}
	if len(sleeps) != 2 || sleeps[0] != 800*time.Millisecond || sleeps[1] != 800*time.Millisecond {
		t.Fatalf("sleeps = %v", sleeps)
	}
}

func TestRunBatchSendSlowSendDoesNotAddFullInterval(t *testing.T) {
	now := time.Unix(100, 0)
	slept := false
	_, err := runBatchSendWithClock(context.Background(), []string{"one", "two"}, time.Second,
		func(ctx context.Context, index int, message string) (batchSendResult, error) {
			now = now.Add(2 * time.Second)
			return batchSendResult{ID: message}, nil
		},
		func() time.Time { return now },
		func(ctx context.Context, d time.Duration) { slept = true })
	if err != nil {
		t.Fatalf("runBatchSendWithClock: %v", err)
	}
	if slept {
		t.Fatal("slow send still waited a full interval")
	}
}

func TestRunBatchSendPartialFailure(t *testing.T) {
	now := time.Unix(100, 0)
	results, err := runBatchSendWithClock(context.Background(), []string{"one", "two", "three"}, time.Second,
		func(ctx context.Context, index int, message string) (batchSendResult, error) {
			if index == 1 {
				return batchSendResult{}, errors.New("boom")
			}
			return batchSendResult{ID: message}, nil
		},
		func() time.Time { return now },
		func(ctx context.Context, d time.Duration) { now = now.Add(d) })
	if err == nil || !strings.Contains(err.Error(), "message 2/3") {
		t.Fatalf("err = %v", err)
	}
	if len(results) != 1 || results[0].ID != "one" {
		t.Fatalf("results = %#v", results)
	}
}

func TestRunBatchSendCancellationDuringWait(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	now := time.Unix(100, 0)
	results, err := runBatchSendWithClock(ctx, []string{"one", "two"}, time.Second,
		func(ctx context.Context, index int, message string) (batchSendResult, error) {
			return batchSendResult{ID: message}, nil
		},
		func() time.Time { return now },
		func(ctx context.Context, d time.Duration) { cancel() })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("results = %#v", results)
	}
}

func TestBatchValidation(t *testing.T) {
	if err := validateBatchInterval(50 * time.Millisecond); err == nil {
		t.Fatal("too-small interval accepted")
	}
	if err := validateBatchTimeout(32*time.Second, 20, time.Second, 2*time.Second, batchOptions{}); err != nil {
		t.Fatalf("valid timeout rejected: %v", err)
	}
	if err := validateBatchTimeout(31*time.Second, 20, time.Second, 2*time.Second, batchOptions{}); err == nil {
		t.Fatal("too-small timeout accepted")
	}
}

func TestSendBatchCommandFlags(t *testing.T) {
	cmd := newSendBatchCmd(&rootFlags{})
	for _, name := range []string{"to", "file", "interval", "allow-self", "preview", "post-send-wait", "no-confirm", "validate-at-end", "validate-wait"} {
		if cmd.Flags().Lookup(name) == nil {
			t.Fatalf("missing --%s flag", name)
		}
	}
	if got := cmd.Flags().Lookup("interval").DefValue; got != "1s" {
		t.Fatalf("interval default = %q", got)
	}
	if got := cmd.Flags().Lookup("no-confirm").DefValue; got != "false" {
		t.Fatalf("no-confirm default = %q, want confirm mode by default", got)
	}
	if got := cmd.Flags().Lookup("validate-wait").DefValue; got != "15s" {
		t.Fatalf("validate-wait default = %q", got)
	}
}

func TestExecuteDelegatedBatchValidation(t *testing.T) {
	if _, err := executeDelegatedBatch(context.Background(), nil, sendDelegateRequest{Messages: []string{"hi"}, IntervalMS: 50}); err == nil {
		t.Fatal("too-small delegated interval accepted")
	}
	if _, err := executeDelegatedBatch(context.Background(), nil, sendDelegateRequest{Messages: []string{strings.Repeat("x", maxBatchInputBytes+1)}, IntervalMS: 1000}); err == nil {
		t.Fatal("oversized delegated batch accepted")
	}
	if _, err := executeDelegatedBatch(context.Background(), nil, sendDelegateRequest{Messages: []string{"hi"}, IntervalMS: 1000, PostSendWaitMS: -1}); err == nil {
		t.Fatal("negative delegated post-send wait accepted")
	}
	if _, err := executeDelegatedBatch(context.Background(), nil, sendDelegateRequest{Messages: []string{"hi"}, IntervalMS: 1000, NoConfirm: true, ValidateAtEnd: true, ValidateWaitMS: -1}); err == nil {
		t.Fatal("negative delegated validate wait accepted")
	}
	if _, err := executeDelegatedBatch(context.Background(), nil, sendDelegateRequest{Messages: []string{"hi"}, IntervalMS: 1000, ValidateAtEnd: true, ValidateWaitMS: int64((maxBatchValidateWait + time.Second) / time.Millisecond)}); err == nil {
		t.Fatal("oversized delegated validate wait accepted")
	}
}

func TestBatchDelegateKindSelection(t *testing.T) {
	// Plain batches keep the old kind so older daemons still serve them;
	// no-confirm/validate must use the new kind so an older daemon
	// rejects instead of silently running confirm mode.
	if got := (batchOptions{}).delegateKind(); got != batchKind {
		t.Fatalf("plain kind = %q", got)
	}
	for _, opts := range []batchOptions{{noConfirm: true}, {validate: true}, {noConfirm: true, validate: true}} {
		if got := opts.delegateKind(); got != batchNoConfirmKind {
			t.Fatalf("opts %+v kind = %q", opts, got)
		}
	}
	if err := validateBatchOptions(batchOptions{validateWait: maxBatchValidateWait + time.Second}); err == nil {
		t.Fatal("oversized validate wait accepted")
	}
	if err := validateBatchOptions(batchOptions{validateWait: -time.Second}); err == nil {
		t.Fatal("negative validate wait accepted")
	}
}

// A send that never gets its acknowledgement must not delay dispatch of
// the following messages in no-confirm mode.
func TestRunBatchSendNoConfirmDoesNotBlockOnAck(t *testing.T) {
	started := make(chan int, 5)
	release := make(chan struct{})
	done := make(chan struct{})
	var outcome batchOutcome
	var err error
	go func() {
		defer close(done)
		outcome, err = runBatchSendNoConfirm(context.Background(),
			[]string{"1", "2", "3", "4", "5"}, 100*time.Millisecond,
			func(ctx context.Context, index int, message string) (batchSendResult, error) {
				started <- index
				<-release // acknowledgement never arrives until released
				return batchSendResult{ID: message}, nil
			})
	}()
	deadline := time.After(2 * time.Second)
	for i := 0; i < 5; i++ {
		select {
		case <-started:
		case <-deadline:
			t.Fatalf("only %d/5 messages dispatched while acks were blocked", i)
		}
	}
	close(release)
	<-done
	if err != nil {
		t.Fatalf("runBatchSendNoConfirm: %v", err)
	}
	if len(outcome.Results) != 5 || len(outcome.Failures) != 0 {
		t.Fatalf("outcome = %+v", outcome)
	}
	for i, result := range outcome.Results {
		if result.Index != i+1 {
			t.Fatalf("results out of order: %+v", outcome.Results)
		}
	}
}

func TestRunBatchSendNoConfirmCollectsFailuresAndContinues(t *testing.T) {
	outcome, err := runBatchSendNoConfirm(context.Background(),
		[]string{"1", "2", "3", "4", "5"}, minBatchInterval,
		func(ctx context.Context, index int, message string) (batchSendResult, error) {
			if index == 1 || index == 3 {
				return batchSendResult{}, errors.New("boom")
			}
			return batchSendResult{ID: message}, nil
		})
	if err == nil || !strings.Contains(err.Error(), "2/5 messages failed") {
		t.Fatalf("err = %v", err)
	}
	if len(outcome.Results) != 3 || len(outcome.Failures) != 2 {
		t.Fatalf("outcome = %+v", outcome)
	}
	if outcome.Failures[0].Index != 2 || outcome.Failures[1].Index != 4 {
		t.Fatalf("failures = %+v", outcome.Failures)
	}
	if outcome.Results[0].Index != 1 || outcome.Results[1].Index != 3 || outcome.Results[2].Index != 5 {
		t.Fatalf("results = %+v", outcome.Results)
	}
}

// The in-flight window bounds queued goroutines: with a window of 2 and
// blocked acks, a third send must not start until one settles.
func TestRunBatchSendNoConfirmBackpressure(t *testing.T) {
	var mu sync.Mutex
	started := 0
	release := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = runBatchSendNoConfirmWithClock(context.Background(),
			[]string{"1", "2", "3", "4"}, minBatchInterval,
			func(ctx context.Context, index int, message string) (batchSendResult, error) {
				mu.Lock()
				started++
				mu.Unlock()
				<-release
				return batchSendResult{ID: message}, nil
			}, 2, time.Now, sleepWithContext)
	}()
	time.Sleep(450 * time.Millisecond)
	mu.Lock()
	got := started
	mu.Unlock()
	if got != 2 {
		t.Fatalf("started = %d, want exactly the in-flight window of 2", got)
	}
	close(release)
	<-done
}

func TestRunBatchSendNoConfirmCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	now := time.Unix(100, 0)
	outcome, err := runBatchSendNoConfirmWithClock(ctx,
		[]string{"1", "2", "3"}, time.Second,
		func(ctx context.Context, index int, message string) (batchSendResult, error) {
			return batchSendResult{ID: message}, nil
		}, maxBatchInFlight,
		func() time.Time { return now },
		func(ctx context.Context, d time.Duration) { cancel() })
	if err == nil || !strings.Contains(err.Error(), "dispatch stopped") {
		t.Fatalf("err = %v", err)
	}
	if len(outcome.Results) != 1 {
		t.Fatalf("outcome = %+v", outcome)
	}
}

func TestValidateBatchReceiptsCounting(t *testing.T) {
	outcome := batchOutcome{
		Results:  []batchSendResult{{Index: 1, ID: "a"}, {Index: 2, ID: "b"}, {Index: 3, ID: "c"}},
		Failures: []batchFailure{{Index: 4, Error: "boom"}},
	}
	lookup := func(id string) (int, int, error) {
		switch id {
		case "a":
			return 1, 1, nil // delivered and read
		case "b":
			return 1, 0, nil // delivered
		default:
			return 0, 0, nil // no receipt yet
		}
	}
	validation := validateBatchReceipts(context.Background(), outcome, 0, lookup)
	want := batchValidation{Accepted: 3, Failed: 1, Delivered: 2, Read: 1, Pending: 1}
	if validation != want {
		t.Fatalf("validation = %+v, want %+v", validation, want)
	}
}

// Receipts that arrive during the wait are picked up by polling, and the
// wait ends early once everything is delivered.
func TestValidateBatchReceiptsPollsUntilDelivered(t *testing.T) {
	outcome := batchOutcome{Results: []batchSendResult{{Index: 1, ID: "a"}}}
	now := time.Unix(100, 0)
	calls := 0
	validation := validateBatchReceiptsWithClock(context.Background(), outcome, 10*time.Second,
		func(id string) (int, int, error) {
			calls++
			if calls < 3 {
				return 0, 0, nil
			}
			return 1, 0, nil
		},
		func() time.Time { return now },
		func(ctx context.Context, d time.Duration) { now = now.Add(d) })
	if validation.Delivered != 1 || validation.Pending != 0 {
		t.Fatalf("validation = %+v", validation)
	}
	if calls != 3 {
		t.Fatalf("lookup calls = %d, want polling to stop once delivered", calls)
	}
}
