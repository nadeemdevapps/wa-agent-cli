package main

import (
	"context"
	"errors"
	"strings"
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
	if err := validateBatchTimeout(32*time.Second, 20, time.Second, 2*time.Second); err != nil {
		t.Fatalf("valid timeout rejected: %v", err)
	}
	if err := validateBatchTimeout(31*time.Second, 20, time.Second, 2*time.Second); err == nil {
		t.Fatal("too-small timeout accepted")
	}
}

func TestSendBatchCommandFlags(t *testing.T) {
	cmd := newSendBatchCmd(&rootFlags{})
	for _, name := range []string{"to", "file", "interval", "allow-self", "preview", "post-send-wait"} {
		if cmd.Flags().Lookup(name) == nil {
			t.Fatalf("missing --%s flag", name)
		}
	}
	if got := cmd.Flags().Lookup("interval").DefValue; got != "1s" {
		t.Fatalf("interval default = %q", got)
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
}
