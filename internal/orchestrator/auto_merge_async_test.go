package orchestrator

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/notify/route"
	"github.com/sortie-ai/sortie/internal/persistence"
	"github.com/sortie-ai/sortie/internal/waittest"
)

// asyncAutoMergeMetrics records poll cycles, loop holds, and auto-merge
// outcomes safely across goroutines.
type asyncAutoMergeMetrics struct {
	domain.NoopMetrics
	mu         sync.Mutex
	pollCycles int
	loopHolds  []loopHoldCall
	autoMerge  map[string]int
}

func newAsyncAutoMergeMetrics() *asyncAutoMergeMetrics {
	return &asyncAutoMergeMetrics{autoMerge: make(map[string]int)}
}

func (m *asyncAutoMergeMetrics) IncPollCycles(string) {
	m.mu.Lock()
	m.pollCycles++
	m.mu.Unlock()
}

func (m *asyncAutoMergeMetrics) ObserveLoopHold(handler string, seconds float64) {
	m.mu.Lock()
	m.loopHolds = append(m.loopHolds, loopHoldCall{handler: handler, seconds: seconds})
	m.mu.Unlock()
}

func (m *asyncAutoMergeMetrics) IncAutoMergeReactions(result string) {
	m.mu.Lock()
	m.autoMerge[result]++
	m.mu.Unlock()
}

func (m *asyncAutoMergeMetrics) polls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.pollCycles
}

func (m *asyncAutoMergeMetrics) mergedCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.autoMerge["merged"]
}

func (m *asyncAutoMergeMetrics) errorCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.autoMerge[outcomeError]
}

// asyncAutoMergeTracker is a thread-safe tracker stub for async auto-merge
// orchestrator tests, supporting FetchIssueStatesByIDs and TransitionIssue
// for merge_completion follow-up checks.
type asyncAutoMergeTracker struct {
	candidateTrackerAdapter
	mu          sync.Mutex
	states      map[string]string
	transitions []string
}

func newAsyncAutoMergeTracker() *asyncAutoMergeTracker {
	return &asyncAutoMergeTracker{
		candidateTrackerAdapter: candidateTrackerAdapter{mockTrackerAdapter: &mockTrackerAdapter{}},
		states:                  make(map[string]string),
	}
}

func (t *asyncAutoMergeTracker) FetchIssueStatesByIDs(_ context.Context, ids []string) (map[string]string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make(map[string]string, len(ids))
	for _, id := range ids {
		if st, ok := t.states[id]; ok {
			out[id] = st
		} else {
			out[id] = "In Review"
		}
	}
	return out, nil
}

func (t *asyncAutoMergeTracker) FetchIssueStatesAndLabelsByIDs(_ context.Context, ids []string) (map[string]domain.IssueStateAndLabels, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make(map[string]domain.IssueStateAndLabels, len(ids))
	for _, id := range ids {
		st := "In Review"
		if s, ok := t.states[id]; ok {
			st = s
		}
		out[id] = domain.IssueStateAndLabels{State: st}
	}
	return out, nil
}

func (t *asyncAutoMergeTracker) TransitionIssue(_ context.Context, issueID, targetState string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.states[issueID] = targetState
	t.transitions = append(t.transitions, issueID+":"+targetState)
	return nil
}

func (t *asyncAutoMergeTracker) transitionCalls() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]string, len(t.transitions))
	copy(out, t.transitions)
	return out
}

// newAsyncAutoMergeOrchestrator builds an Orchestrator wired for async
// auto-merge regression tests.
func newAsyncAutoMergeOrchestrator(
	t *testing.T,
	scm domain.SCMAdapter,
	tracker domain.TrackerAdapter,
	logger *slog.Logger,
	metrics domain.Metrics,
	maxWorkers int,
	opTimeout time.Duration,
	withMergeCompletion bool,
) *Orchestrator {
	t.Helper()
	wm := budgetTickConfig(0)
	wm.config.Polling.IntervalMS = 60000
	wm.config.Tracker.HandoffState = "In Review"
	wm.config.Tracker.TerminalStates = []string{"Done"}
	regs := passingPreflightRegistries()
	regs.ReloadWorkflow = func() error { return nil }
	regs.ConfigFunc = wm.Config

	params := OrchestratorParams{
		State:                       NewState(60000, 4, 0, nil, AgentTotals{}),
		Logger:                      logger,
		TrackerAdapter:              tracker,
		Router:                      route.NewRouter(tracker, nil),
		AgentAdapter:                &mockAgentAdapter{},
		WorkflowManager:             wm,
		Store:                       &stubStore{},
		PreflightParams:             regs,
		SCMAdapter:                  scm,
		AutoMergeConfig:             defaultAutoMergeConfig(),
		AutoMergeReactionConfigured: true,
		AutoMergeMaxWorkers:         maxWorkers,
		AutoMergeOpTimeout:          opTimeout,
		Metrics:                     metrics,
	}
	if withMergeCompletion {
		params.MergeCompletionConfig = MergeCompletionReactionConfig{
			TargetState:    "Done",
			PollIntervalMS: 60000,
			MaxRetries:     3,
		}
		params.MergeCompletionReactionConfigured = true
	}
	o := NewOrchestrator(params)
	o.drainTimeout = 100 * time.Millisecond
	return o
}

func startAsyncOrchestrator(t *testing.T, o *Orchestrator) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	var running sync.WaitGroup
	running.Go(func() { o.Run(ctx) })
	t.Cleanup(func() {
		cancel()
		running.Wait()
	})
	// Wait for the initial startup tick to complete so the event loop is live.
	if _, err := o.ServedSnapshotFunc()(); err != nil {
		t.Fatalf("initial ServedSnapshotFunc: %v", err)
	}
	return ctx
}

func seedAutoMergeOnLoop(t *testing.T, o *Orchestrator, ctx context.Context, entries ...*PendingReaction) {
	t.Helper()
	if outcome := o.runOnLoop(ctx, func(context.Context) {
		for _, entry := range entries {
			o.state.PendingReactions[ReactionKey(entry.IssueID, entry.Kind)] = entry
		}
	}); outcome != loopRan {
		t.Fatalf("runOnLoop(seed) = %v, want loopRan", outcome)
	}
}

func triggerAndWaitForPoll(t *testing.T, o *Orchestrator, metrics *asyncAutoMergeMetrics) {
	t.Helper()
	before := metrics.polls()
	o.RefreshFunc()()
	waittest.Until(t, func() error {
		if got := metrics.polls(); got <= before {
			return fmt.Errorf("poll cycles = %d, want > %d", got, before)
		}
		return nil
	})
}

func TestNewState_AutoMergeInFlightInitialized(t *testing.T) {
	t.Parallel()

	s := NewState(5000, 4, 0, nil, AgentTotals{})
	if s.AutoMergeInFlight == nil {
		t.Fatal("NewState().AutoMergeInFlight = nil, want non-nil map")
	}
	if s.AutoMergePreflightInFlight {
		t.Fatal("NewState().AutoMergePreflightInFlight = true, want false")
	}
}

// TestAsyncAutoMerge_BlockingSCMCallsDoNotStallEventLoop proves that
// slow/blocking SCMAdapter calls during auto-merge reconciliation run off
// the event loop without stalling handleTick, keep snapshots fresh, apply
// merge results back via runOnLoop, and trigger the merge_completion
// follow-up refresh upon merge.
func TestAsyncAutoMerge_BlockingSCMCallsDoNotStallEventLoop(t *testing.T) {
	t.Parallel()

	const issueID = "AM-ASYNC-1"
	const prNum = 42

	var merged atomic.Bool
	mergeabilityEntered := make(chan struct{}, 4)
	mergeabilityRelease := make(chan struct{})
	mergeEntered := make(chan struct{}, 4)
	mergeRelease := make(chan struct{})
	var getMergeabilityCalls atomic.Int32

	scm := &controlledSCMAdapter{
		getMergeabilityFn: func(ctx context.Context, _ int, _, _ string) (domain.PRMergeStatus, error) {
			if merged.Load() {
				return domain.PRMergeStatus{
					Merged:         true,
					MergeCommitSHA: "sha-merged-42",
					HeadSHA:        "sha-head-42",
				}, nil
			}
			// Only block the auto-merge check call (first call); allow
			// merge_completion's non-merged poll to return promptly.
			if getMergeabilityCalls.Add(1) == 1 {
				mergeabilityEntered <- struct{}{}
				select {
				case <-mergeabilityRelease:
				case <-ctx.Done():
					return domain.PRMergeStatus{}, ctx.Err()
				}
			}
			return domain.PRMergeStatus{
				Mergeability: domain.MergeabilityClean,
				HeadSHA:      "sha-head-42",
			}, nil
		},
		getReviewDecisionFn: func(_ context.Context, _ int, _, _ string) (domain.ReviewDecision, error) {
			return domain.ReviewDecisionApproved, nil
		},
		getCIStatusFn: func(_ context.Context, _ int, _, _ string) (string, error) {
			return "success", nil
		},
		mergePRFn: func(ctx context.Context, _ int, _, _ string, _ domain.MergeStrategy, _, _, _ string) (domain.MergeResult, error) {
			mergeEntered <- struct{}{}
			select {
			case <-mergeRelease:
				merged.Store(true)
				return domain.MergeResult{SHA: "sha-merged-42", Merged: true}, nil
			case <-ctx.Done():
				return domain.MergeResult{}, ctx.Err()
			}
		},
	}

	lb, logger := textLogger()
	metrics := newAsyncAutoMergeMetrics()
	tracker := newAsyncAutoMergeTracker()
	o := newAsyncAutoMergeOrchestrator(t, scm, tracker, logger, metrics, 4, 0, true)

	var mergeabilityOnce, mergeOnce sync.Once
	releaseMergeability := func() { mergeabilityOnce.Do(func() { close(mergeabilityRelease) }) }
	releaseMerge := func() { mergeOnce.Do(func() { close(mergeRelease) }) }
	t.Cleanup(func() {
		releaseMergeability()
		releaseMerge()
	})

	ctx := startAsyncOrchestrator(t, o)

	now := time.Now().UTC()
	amPending := newAutoMergePending(issueID, prNum)
	amPending.CreatedAt = now
	// Set merge_completion's PendingRetryAt in the future to mirror the
	// real-world state where merge_completion already polled before the
	// async merge finished; once auto-merge merges, it must nudge
	// merge_completion due and trigger a follow-up refresh immediately.
	mcPending := &PendingReaction{
		IssueID:        issueID,
		Identifier:     issueID + "-ident",
		DisplayID:      issueID,
		Attempt:        1,
		Kind:           ReactionKindMergeCompletion,
		CreatedAt:      now,
		PendingRetryAt: now.Add(10 * time.Minute),
		KindData:       &MergeCompletionReactionData{PRNumber: prNum, Owner: "corp", Repo: "api"},
	}
	seedAutoMergeOnLoop(t, o, ctx, amPending, mcPending)

	// Trigger tick; handleTick must finish promptly even though
	// GetMergeability is blocked off the event loop.
	beforePolls := metrics.polls()
	o.RefreshFunc()()
	waittest.Receive(t, mergeabilityEntered, "auto-merge worker entered GetMergeability")

	waittest.Until(t, func() error {
		if got := metrics.polls(); got <= beforePolls {
			return fmt.Errorf("handleTick has not finished while GetMergeability is blocked: polls=%d", got)
		}
		return nil
	})

	// Event loop must serve a fresh snapshot while GetMergeability is blocked.
	snap, err := o.ServedSnapshotFunc()()
	if err != nil {
		t.Fatalf("ServedSnapshotFunc while GetMergeability blocked: %v", err)
	}
	if snap.Stale {
		t.Fatal("ServedSnapshotFunc returned stale snapshot while GetMergeability blocked; want fresh")
	}

	// Verify state.AutoMergeInFlight tracks the issue on the event loop.
	var inFlight bool
	if outcome := o.runOnLoop(ctx, func(context.Context) {
		_, inFlight = o.state.AutoMergeInFlight[issueID]
	}); outcome != loopRan {
		t.Fatalf("runOnLoop = %v, want loopRan", outcome)
	}
	if !inFlight {
		t.Fatal("state.AutoMergeInFlight missing issue while GetMergeability is in flight")
	}

	// Unblock GetMergeability and wait for MergePR to start off-loop.
	releaseMergeability()
	waittest.Receive(t, mergeEntered, "auto-merge worker entered MergePR")

	// Event loop must remain responsive while MergePR is blocked.
	snap, err = o.ServedSnapshotFunc()()
	if err != nil {
		t.Fatalf("ServedSnapshotFunc while MergePR blocked: %v", err)
	}
	if snap.Stale {
		t.Fatal("ServedSnapshotFunc returned stale snapshot while MergePR blocked; want fresh")
	}

	// Unblock MergePR and verify state updates back on loop + merge_completion follow-up.
	releaseMerge()

	waittest.Until(t, func() error {
		if metrics.mergedCount() != 1 {
			return fmt.Errorf("merged metric = %d, want 1", metrics.mergedCount())
		}
		var stillPending, stillInFlight bool
		if outcome := o.runOnLoop(ctx, func(context.Context) {
			_, stillPending = o.state.PendingReactions[ReactionKey(issueID, ReactionKindAutoMerge)]
			_, stillInFlight = o.state.AutoMergeInFlight[issueID]
		}); outcome != loopRan {
			return fmt.Errorf("runOnLoop = %v", outcome)
		}
		if stillPending || stillInFlight {
			return fmt.Errorf("pending=%v inFlight=%v, want false, false", stillPending, stillInFlight)
		}
		transitions := tracker.transitionCalls()
		if len(transitions) != 1 || transitions[0] != issueID+":Done" {
			return fmt.Errorf("merge_completion transitions = %v, want [%s:Done]", transitions, issueID)
		}
		return nil
	})

	if strings.Contains(lb.String(), "event loop held") {
		t.Fatalf("unexpected loopHoldWarn logged during async auto-merge:\n%s", lb.String())
	}
}

// TestAsyncAutoMerge_SlowSCMExceedingLoopHoldWarnDoesNotWarn proves under
// synctest that a 3-second blocking SCMAdapter call (exceeding loopHoldWarn
// of 2s) never holds the event loop or emits the loopHoldWarn warning.
func TestAsyncAutoMerge_SlowSCMExceedingLoopHoldWarnDoesNotWarn(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const issueID = "AM-SLOW-3S"
		mergedDone := make(chan struct{}, 1)

		scm := &controlledSCMAdapter{
			getMergeabilityFn: func(ctx context.Context, _ int, _, _ string) (domain.PRMergeStatus, error) {
				select {
				case <-time.After(3 * time.Second):
				case <-ctx.Done():
					return domain.PRMergeStatus{}, ctx.Err()
				}
				return domain.PRMergeStatus{
					Mergeability: domain.MergeabilityClean,
					HeadSHA:      "sha-slow",
				}, nil
			},
			getReviewDecisionFn: func(_ context.Context, _ int, _, _ string) (domain.ReviewDecision, error) {
				return domain.ReviewDecisionApproved, nil
			},
			getCIStatusFn: func(_ context.Context, _ int, _, _ string) (string, error) {
				return "success", nil
			},
			mergePRFn: func(ctx context.Context, _ int, _, _ string, _ domain.MergeStrategy, _, _, _ string) (domain.MergeResult, error) {
				select {
				case <-time.After(3 * time.Second):
				case <-ctx.Done():
					return domain.MergeResult{}, ctx.Err()
				}
				mergedDone <- struct{}{}
				return domain.MergeResult{SHA: "sha-merged-slow", Merged: true}, nil
			},
		}

		lb, logger := textLogger()
		metrics := newAsyncAutoMergeMetrics()
		tracker := newAsyncAutoMergeTracker()
		o := newAsyncAutoMergeOrchestrator(t, scm, tracker, logger, metrics, 4, 0, false)

		ctx, cancel := context.WithCancel(t.Context())
		var running sync.WaitGroup
		running.Go(func() { o.Run(ctx) })
		defer func() {
			cancel()
			running.Wait()
		}()

		synctest.Wait()

		amPending := newAutoMergePending(issueID, 77)
		amPending.CreatedAt = time.Now().UTC()
		seedAutoMergeOnLoop(t, o, ctx, amPending)

		o.RefreshFunc()()
		<-mergedDone
		synctest.Wait()

		if metrics.mergedCount() != 1 {
			t.Fatalf("merged metric = %d, want 1", metrics.mergedCount())
		}
		if strings.Contains(lb.String(), "event loop held") {
			t.Fatalf("loopHoldWarn triggered despite async auto-merge:\n%s", lb.String())
		}
		if st := o.loop.status(); st.MaxHold >= loopHoldWarn {
			t.Fatalf("loop status MaxHold = %v (%s), want < %v", st.MaxHold, st.SlowestHandler, loopHoldWarn)
		}
	})
}

// TestAsyncAutoMerge_OverlappingTicksDeduplicatePerIssue proves that
// overlapping poll ticks and refreshes while an auto-merge check or merge
// call for an issue is in flight never launch duplicate checks or
// double-merge the same PR.
func TestAsyncAutoMerge_OverlappingTicksDeduplicatePerIssue(t *testing.T) {
	t.Parallel()

	const issueID = "AM-DEDUP-1"

	mergeabilityEntered := make(chan struct{}, 8)
	mergeabilityRelease := make(chan struct{})
	mergeEntered := make(chan struct{}, 8)
	mergeRelease := make(chan struct{})

	var mergeabilityCalls atomic.Int32
	var mergeCalls atomic.Int32

	scm := &controlledSCMAdapter{
		getMergeabilityFn: func(ctx context.Context, _ int, _, _ string) (domain.PRMergeStatus, error) {
			mergeabilityCalls.Add(1)
			mergeabilityEntered <- struct{}{}
			select {
			case <-mergeabilityRelease:
				return domain.PRMergeStatus{
					Mergeability: domain.MergeabilityClean,
					HeadSHA:      "sha-dedup-1",
				}, nil
			case <-ctx.Done():
				return domain.PRMergeStatus{}, ctx.Err()
			}
		},
		getReviewDecisionFn: func(_ context.Context, _ int, _, _ string) (domain.ReviewDecision, error) {
			return domain.ReviewDecisionApproved, nil
		},
		getCIStatusFn: func(_ context.Context, _ int, _, _ string) (string, error) {
			return "success", nil
		},
		mergePRFn: func(ctx context.Context, _ int, _, _ string, _ domain.MergeStrategy, _, _, _ string) (domain.MergeResult, error) {
			mergeCalls.Add(1)
			mergeEntered <- struct{}{}
			select {
			case <-mergeRelease:
				return domain.MergeResult{SHA: "sha-merged-dedup", Merged: true}, nil
			case <-ctx.Done():
				return domain.MergeResult{}, ctx.Err()
			}
		},
	}

	metrics := newAsyncAutoMergeMetrics()
	tracker := newAsyncAutoMergeTracker()
	o := newAsyncAutoMergeOrchestrator(t, scm, tracker, discardLogger(), metrics, 4, 0, false)

	var mergeabilityOnce, mergeOnce sync.Once
	releaseMergeability := func() { mergeabilityOnce.Do(func() { close(mergeabilityRelease) }) }
	releaseMerge := func() { mergeOnce.Do(func() { close(mergeRelease) }) }
	t.Cleanup(func() {
		releaseMergeability()
		releaseMerge()
	})

	ctx := startAsyncOrchestrator(t, o)

	pending := newAutoMergePending(issueID, 88)
	pending.CreatedAt = time.Now().UTC()
	seedAutoMergeOnLoop(t, o, ctx, pending)

	// Start the first check.
	o.RefreshFunc()()
	waittest.Receive(t, mergeabilityEntered, "first GetMergeability entered")

	// Fire several overlapping ticks while GetMergeability is in flight.
	for range 5 {
		triggerAndWaitForPoll(t, o, metrics)
	}
	if got := mergeabilityCalls.Load(); got != 1 {
		t.Fatalf("GetMergeability calls during overlapping ticks = %d, want 1", got)
	}

	// Advance to MergePR and fire several more overlapping ticks.
	releaseMergeability()
	waittest.Receive(t, mergeEntered, "first MergePR entered")

	for range 5 {
		triggerAndWaitForPoll(t, o, metrics)
	}
	if got := mergeCalls.Load(); got != 1 {
		t.Fatalf("MergePR calls during overlapping ticks = %d, want 1", got)
	}
	if got := mergeabilityCalls.Load(); got != 1 {
		t.Fatalf("GetMergeability calls while MergePR in flight = %d, want 1", got)
	}

	// Release MergePR and verify single clean completion.
	releaseMerge()

	waittest.Until(t, func() error {
		if metrics.mergedCount() != 1 {
			return fmt.Errorf("merged count = %d, want 1", metrics.mergedCount())
		}
		var stillInFlight bool
		if outcome := o.runOnLoop(ctx, func(context.Context) {
			_, stillInFlight = o.state.AutoMergeInFlight[issueID]
		}); outcome != loopRan {
			return fmt.Errorf("runOnLoop = %v", outcome)
		}
		if stillInFlight {
			return fmt.Errorf("issue %s still in AutoMergeInFlight", issueID)
		}
		return nil
	})

	if got := mergeCalls.Load(); got != 1 {
		t.Fatalf("final MergePR calls = %d, want 1", got)
	}
}

// TestAsyncAutoMerge_ConcurrencyStaysWithinWorkerBound proves that active
// concurrent auto-merge workers never exceed the configured worker cap,
// and that completing workers automatically wake queued eligible entries
// until all PRs are processed.
func TestAsyncAutoMerge_ConcurrencyStaysWithinWorkerBound(t *testing.T) {
	t.Parallel()

	const maxWorkers = 2
	const totalPRs = 6

	var active atomic.Int32
	var maxActive atomic.Int32
	entered := make(chan int, totalPRs)
	releaseByPR := make(map[int]chan struct{}, totalPRs)
	for i := 1; i <= totalPRs; i++ {
		releaseByPR[i] = make(chan struct{})
	}
	var releaseAllOnce sync.Once
	releaseAll := func() {
		releaseAllOnce.Do(func() {
			for i := 1; i <= totalPRs; i++ {
				select {
				case <-releaseByPR[i]:
				default:
					close(releaseByPR[i])
				}
			}
		})
	}
	t.Cleanup(releaseAll)

	scm := &controlledSCMAdapter{
		getMergeabilityFn: func(ctx context.Context, prNumber int, _, _ string) (domain.PRMergeStatus, error) {
			cur := active.Add(1)
			defer active.Add(-1)
			for {
				prev := maxActive.Load()
				if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
					break
				}
			}
			entered <- prNumber
			select {
			case <-releaseByPR[prNumber]:
				return domain.PRMergeStatus{
					Mergeability: domain.MergeabilityClean,
					HeadSHA:      fmt.Sprintf("sha-%d", prNumber),
				}, nil
			case <-ctx.Done():
				return domain.PRMergeStatus{}, ctx.Err()
			}
		},
		getReviewDecisionFn: func(_ context.Context, _ int, _, _ string) (domain.ReviewDecision, error) {
			return domain.ReviewDecisionApproved, nil
		},
		getCIStatusFn: func(_ context.Context, _ int, _, _ string) (string, error) {
			return "success", nil
		},
		mergePRFn: func(_ context.Context, prNumber int, _, _ string, _ domain.MergeStrategy, _, _, _ string) (domain.MergeResult, error) {
			return domain.MergeResult{SHA: fmt.Sprintf("merged-%d", prNumber), Merged: true}, nil
		},
	}

	metrics := newAsyncAutoMergeMetrics()
	tracker := newAsyncAutoMergeTracker()
	o := newAsyncAutoMergeOrchestrator(t, scm, tracker, discardLogger(), metrics, maxWorkers, 0, false)
	ctx := startAsyncOrchestrator(t, o)

	now := time.Now().UTC()
	entries := make([]*PendingReaction, 0, totalPRs)
	for i := 1; i <= totalPRs; i++ {
		p := newAutoMergePending(fmt.Sprintf("AM-CAP-%d", i), i)
		p.CreatedAt = now
		entries = append(entries, p)
	}
	seedAutoMergeOnLoop(t, o, ctx, entries...)

	o.RefreshFunc()()

	// Exactly maxWorkers entries must start initially.
	firstPR := waittest.Receive(t, entered, "first worker entered")
	secondPR := waittest.Receive(t, entered, "second worker entered")

	// Trigger another tick while both slots are full; no third worker may start.
	triggerAndWaitForPoll(t, o, metrics)
	if got := active.Load(); got != maxWorkers {
		t.Fatalf("active workers while pool saturated = %d, want %d", got, maxWorkers)
	}
	if got := maxActive.Load(); got > maxWorkers {
		t.Fatalf("max concurrent workers = %d, exceeds bound %d", got, maxWorkers)
	}

	// Release one worker; a third worker must start automatically without
	// another manual refresh, while concurrency still stays <= maxWorkers.
	close(releaseByPR[firstPR])
	thirdPR := waittest.Receive(t, entered, "third worker entered after slot freed")
	if thirdPR == firstPR || thirdPR == secondPR {
		t.Fatalf("unexpected duplicate PR %d entered", thirdPR)
	}
	if got := maxActive.Load(); got > maxWorkers {
		t.Fatalf("max concurrent workers = %d, exceeds bound %d", got, maxWorkers)
	}

	// Release all remaining PRs and wait for all totalPRs to merge cleanly.
	releaseAll()
	waittest.Until(t, func() error {
		if got := metrics.mergedCount(); got != totalPRs {
			return fmt.Errorf("merged count = %d, want %d", got, totalPRs)
		}
		var inFlightCount, pendingCount int
		if outcome := o.runOnLoop(ctx, func(context.Context) {
			inFlightCount = len(o.state.AutoMergeInFlight)
			pendingCount = len(o.state.PendingReactions)
		}); outcome != loopRan {
			return fmt.Errorf("runOnLoop = %v", outcome)
		}
		if inFlightCount != 0 || pendingCount != 0 {
			return fmt.Errorf("inFlight=%d pending=%d, want 0, 0", inFlightCount, pendingCount)
		}
		return nil
	})

	if got := maxActive.Load(); got > maxWorkers {
		t.Fatalf("peak concurrent workers = %d, exceeds configured bound %d", got, maxWorkers)
	}
	if got := active.Load(); got != 0 {
		t.Fatalf("active workers after drain = %d, want 0", got)
	}
}

// TestAsyncAutoMerge_ShutdownDrainsInFlightWorkersCleanly proves that
// cancelling the orchestrator context cancels in-flight auto-merge workers
// and waits for them via TrackerOpsWg before Run returns, leaking no
// goroutines.
func TestAsyncAutoMerge_ShutdownDrainsInFlightWorkersCleanly(t *testing.T) {
	t.Parallel()

	const workers = 3
	entered := make(chan struct{}, workers)
	var exited atomic.Int32
	var mergeCalls atomic.Int32

	scm := &controlledSCMAdapter{
		getMergeabilityFn: func(ctx context.Context, _ int, _, _ string) (domain.PRMergeStatus, error) {
			entered <- struct{}{}
			<-ctx.Done()
			exited.Add(1)
			return domain.PRMergeStatus{}, ctx.Err()
		},
		mergePRFn: func(_ context.Context, _ int, _, _ string, _ domain.MergeStrategy, _, _, _ string) (domain.MergeResult, error) {
			mergeCalls.Add(1)
			return domain.MergeResult{}, nil
		},
	}

	metrics := newAsyncAutoMergeMetrics()
	tracker := newAsyncAutoMergeTracker()
	o := newAsyncAutoMergeOrchestrator(t, scm, tracker, discardLogger(), metrics, workers, 0, false)

	ctx, cancel := context.WithCancel(t.Context())
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		o.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		waittest.Receive(t, runDone, "orchestrator Run exited on cleanup")
	})

	if _, err := o.ServedSnapshotFunc()(); err != nil {
		t.Fatalf("initial ServedSnapshotFunc: %v", err)
	}

	now := time.Now().UTC()
	entries := make([]*PendingReaction, 0, workers)
	for i := 1; i <= workers; i++ {
		p := newAutoMergePending(fmt.Sprintf("AM-SD-%d", i), 100+i)
		p.CreatedAt = now
		entries = append(entries, p)
	}
	seedAutoMergeOnLoop(t, o, ctx, entries...)

	o.RefreshFunc()()
	for range workers {
		waittest.Receive(t, entered, "auto-merge worker entered GetMergeability")
	}

	// Initiate shutdown; all workers must observe cancellation and exit
	// before Run returns.
	cancel()
	waittest.Receive(t, runDone, "orchestrator Run drained and exited")

	if got := exited.Load(); got != workers {
		t.Fatalf("workers cleanly exited on shutdown = %d, want %d", got, workers)
	}
	if got := mergeCalls.Load(); got != 0 {
		t.Fatalf("MergePR calls during shutdown = %d, want 0", got)
	}
}

// TestAsyncAutoMerge_PreflightRetryOffLoopUnblocksPendingEntries proves
// that RunAutoMergePreflightRetry runs asynchronously off the event loop,
// preserves non-escalated pending entries while the retry is in flight,
// and processes them once the retry succeeds.
func TestAsyncAutoMerge_PreflightRetryOffLoopUnblocksPendingEntries(t *testing.T) {
	t.Parallel()

	const issueID = "AM-PREFLIGHT-ASYNC"
	verifyEntered := make(chan struct{}, 1)
	verifyRelease := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(verifyRelease) }) })

	baseSCM := &controlledSCMAdapter{
		getMergeabilityFn: func(_ context.Context, _ int, _, _ string) (domain.PRMergeStatus, error) {
			return domain.PRMergeStatus{Mergeability: domain.MergeabilityClean, HeadSHA: "sha-pf"}, nil
		},
		getReviewDecisionFn: func(_ context.Context, _ int, _, _ string) (domain.ReviewDecision, error) {
			return domain.ReviewDecisionApproved, nil
		},
		getCIStatusFn: func(_ context.Context, _ int, _, _ string) (string, error) {
			return "success", nil
		},
		mergePRFn: func(_ context.Context, _ int, _, _ string, _ domain.MergeStrategy, _, _, _ string) (domain.MergeResult, error) {
			return domain.MergeResult{SHA: "sha-merged-pf", Merged: true}, nil
		},
	}
	verifier := &blockingScopeVerifierAdapter{
		scopeVerifierAdapter: scopeVerifierAdapter{scm: baseSCM},
		verifyFn: func(ctx context.Context) ([]string, []string, error) {
			verifyEntered <- struct{}{}
			select {
			case <-verifyRelease:
				return []string{"repo"}, nil, nil
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
		},
	}

	metrics := newAsyncAutoMergeMetrics()
	tracker := newAsyncAutoMergeTracker()
	o := newAsyncAutoMergeOrchestrator(t, verifier, tracker, discardLogger(), metrics, 2, 0, false)
	ctx := startAsyncOrchestrator(t, o)

	now := time.Now().UTC()
	pending := newAutoMergePending(issueID, 91)
	pending.CreatedAt = now
	if outcome := o.runOnLoop(ctx, func(context.Context) {
		o.state.AutoMergePreflightFailed = true
		o.state.AutoMergePreflightRetryDueAt = now.Add(-time.Second)
		o.state.PendingReactions[ReactionKey(issueID, ReactionKindAutoMerge)] = pending
	}); outcome != loopRan {
		t.Fatalf("runOnLoop(setup) = %v, want loopRan", outcome)
	}

	beforePolls := metrics.polls()
	o.RefreshFunc()()
	waittest.Receive(t, verifyEntered, "async preflight retry entered VerifyAutoMergeScopes")

	// handleTick must return without waiting for VerifyAutoMergeScopes.
	waittest.Until(t, func() error {
		if got := metrics.polls(); got <= beforePolls {
			return fmt.Errorf("polls = %d, want > %d", got, beforePolls)
		}
		return nil
	})

	// While preflight retry is in flight, the pending entry must stay queued.
	var stillPending, retryInFlight bool
	if outcome := o.runOnLoop(ctx, func(context.Context) {
		_, stillPending = o.state.PendingReactions[ReactionKey(issueID, ReactionKindAutoMerge)]
		retryInFlight = o.state.AutoMergePreflightInFlight
	}); outcome != loopRan {
		t.Fatalf("runOnLoop = %v, want loopRan", outcome)
	}
	if !stillPending || !retryInFlight {
		t.Fatalf("while preflight retry in flight: pending=%v retryInFlight=%v, want true, true", stillPending, retryInFlight)
	}

	// Release preflight retry; once it succeeds, the pending entry must merge.
	releaseOnce.Do(func() { close(verifyRelease) })

	waittest.Until(t, func() error {
		if metrics.mergedCount() != 1 {
			return fmt.Errorf("merged count = %d, want 1", metrics.mergedCount())
		}
		var failed, inFlight bool
		if outcome := o.runOnLoop(ctx, func(context.Context) {
			failed = o.state.AutoMergePreflightFailed
			inFlight = o.state.AutoMergePreflightInFlight
		}); outcome != loopRan {
			return fmt.Errorf("runOnLoop = %v", outcome)
		}
		if failed || inFlight {
			return fmt.Errorf("failed=%v inFlight=%v, want false, false", failed, inFlight)
		}
		return nil
	})
}

// TestAsyncAutoMerge_PerOperationTimeoutAppliesBackoff proves under
// synctest that a hung SCMAdapter call hits the configured per-operation
// timeout, clears state.AutoMergeInFlight, increments outcomeError, and
// requeues the entry with backoff.
func TestAsyncAutoMerge_PerOperationTimeoutAppliesBackoff(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const issueID = "AM-TIMEOUT"
		const opTimeout = 200 * time.Millisecond

		scm := &controlledSCMAdapter{
			getMergeabilityFn: func(ctx context.Context, _ int, _, _ string) (domain.PRMergeStatus, error) {
				<-ctx.Done()
				return domain.PRMergeStatus{}, ctx.Err()
			},
		}

		metrics := newAsyncAutoMergeMetrics()
		tracker := newAsyncAutoMergeTracker()
		o := newAsyncAutoMergeOrchestrator(t, scm, tracker, discardLogger(), metrics, 2, opTimeout, false)

		ctx, cancel := context.WithCancel(t.Context())
		var running sync.WaitGroup
		running.Go(func() { o.Run(ctx) })
		defer func() {
			cancel()
			running.Wait()
		}()

		synctest.Wait()

		pending := newAutoMergePending(issueID, 92)
		pending.CreatedAt = time.Now().UTC()
		seedAutoMergeOnLoop(t, o, ctx, pending)

		o.RefreshFunc()()
		// Advance virtual time past opTimeout; synctest settles once the
		// timeout error has been applied back on the event loop.
		time.Sleep(opTimeout + 10*time.Millisecond)
		synctest.Wait()

		if got := metrics.errorCount(); got != 1 {
			t.Fatalf("error metric = %d, want 1", got)
		}

		var (
			inFlight        bool
			pendingAttempts int
			waitReason      string
		)
		if outcome := o.runOnLoop(ctx, func(context.Context) {
			_, inFlight = o.state.AutoMergeInFlight[issueID]
			if p := o.state.PendingReactions[ReactionKey(issueID, ReactionKindAutoMerge)]; p != nil {
				pendingAttempts = p.PendingAttempts
				waitReason = p.Wait
			}
		}); outcome != loopRan {
			t.Fatalf("runOnLoop = %v, want loopRan", outcome)
		}
		if inFlight {
			t.Fatal("issue still in state.AutoMergeInFlight after op timeout")
		}
		if pendingAttempts != 1 || waitReason != waitBackoff {
			t.Fatalf("pendingAttempts=%d wait=%q, want 1, %q", pendingAttempts, waitReason, waitBackoff)
		}
	})
}

// TestAsyncAutoMerge_RemovedEntryWhileInFlightAbortsMerge proves that if a
// pending entry is removed on the event loop (for example because the issue
// transitioned to a terminal state) while off-loop precondition reads are
// running, the pre-merge loop checkpoint aborts MergePR and does not
// re-insert the stale entry.
func TestAsyncAutoMerge_RemovedEntryWhileInFlightAbortsMerge(t *testing.T) {
	t.Parallel()

	const issueID = "AM-STALE"
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	var mergeCalls atomic.Int32

	scm := &controlledSCMAdapter{
		getMergeabilityFn: func(ctx context.Context, _ int, _, _ string) (domain.PRMergeStatus, error) {
			entered <- struct{}{}
			select {
			case <-release:
				return domain.PRMergeStatus{Mergeability: domain.MergeabilityClean, HeadSHA: "sha-stale"}, nil
			case <-ctx.Done():
				return domain.PRMergeStatus{}, ctx.Err()
			}
		},
		getReviewDecisionFn: func(_ context.Context, _ int, _, _ string) (domain.ReviewDecision, error) {
			return domain.ReviewDecisionApproved, nil
		},
		getCIStatusFn: func(_ context.Context, _ int, _, _ string) (string, error) {
			return "success", nil
		},
		mergePRFn: func(_ context.Context, _ int, _, _ string, _ domain.MergeStrategy, _, _, _ string) (domain.MergeResult, error) {
			mergeCalls.Add(1)
			return domain.MergeResult{SHA: "should-not-merge"}, nil
		},
	}

	metrics := newAsyncAutoMergeMetrics()
	tracker := newAsyncAutoMergeTracker()
	o := newAsyncAutoMergeOrchestrator(t, scm, tracker, discardLogger(), metrics, 2, 0, false)
	ctx := startAsyncOrchestrator(t, o)

	pending := newAutoMergePending(issueID, 93)
	pending.CreatedAt = time.Now().UTC()
	seedAutoMergeOnLoop(t, o, ctx, pending)

	o.RefreshFunc()()
	waittest.Receive(t, entered, "worker entered GetMergeability")

	// Remove the pending entry on the event loop while preconditions are in flight.
	if outcome := o.runOnLoop(ctx, func(context.Context) {
		delete(o.state.PendingReactions, ReactionKey(issueID, ReactionKindAutoMerge))
	}); outcome != loopRan {
		t.Fatalf("runOnLoop(delete) = %v, want loopRan", outcome)
	}

	releaseOnce.Do(func() { close(release) })

	waittest.Until(t, func() error {
		var inFlight, present bool
		if outcome := o.runOnLoop(ctx, func(context.Context) {
			_, inFlight = o.state.AutoMergeInFlight[issueID]
			_, present = o.state.PendingReactions[ReactionKey(issueID, ReactionKindAutoMerge)]
		}); outcome != loopRan {
			return fmt.Errorf("runOnLoop = %v", outcome)
		}
		if inFlight {
			return fmt.Errorf("issue still in AutoMergeInFlight")
		}
		if present {
			return fmt.Errorf("stale entry was re-inserted into PendingReactions")
		}
		return nil
	})

	if got := mergeCalls.Load(); got != 0 {
		t.Fatalf("MergePR calls for removed entry = %d, want 0", got)
	}
}

type blockingScopeVerifierAdapter struct {
	scopeVerifierAdapter
	verifyFn func(ctx context.Context) ([]string, []string, error)
}

func (b *blockingScopeVerifierAdapter) VerifyAutoMergeScopes(ctx context.Context, _ bool) ([]string, []string, error) {
	return b.verifyFn(ctx)
}

type blockingPlanTracker struct {
	asyncAutoMergeTracker
	fetchEntered chan struct{}
	fetchRelease chan struct{}
	labels       []string
}

func (t *blockingPlanTracker) FetchIssueByID(ctx context.Context, id string) (domain.Issue, error) {
	t.fetchEntered <- struct{}{}
	select {
	case <-t.fetchRelease:
		return domain.Issue{ID: id, Labels: t.labels}, nil
	case <-ctx.Done():
		return domain.Issue{}, ctx.Err()
	}
}

type blockingCommentSCM struct {
	controlledSCMAdapter
	commentsEntered chan struct{}
	commentsRelease chan struct{}
	comments        []domain.ReviewComment
}

func (s *blockingCommentSCM) FetchPullRequestComments(ctx context.Context, _ int, _, _ string) ([]domain.ReviewComment, error) {
	s.commentsEntered <- struct{}{}
	select {
	case <-s.commentsRelease:
		return s.comments, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type stubVerdictStore struct {
	stubStore
}

var _ CriteriaVerdictLoader = (*stubVerdictStore)(nil)

func (*stubVerdictStore) LoadCriteriaVerdict(context.Context, string) (persistence.CriteriaVerdict, bool, error) {
	return persistence.CriteriaVerdict{Outcome: CriteriaOutcomeMet}, true, nil
}

// TestAsyncAutoMerge_ReviewGateAndClickProofsRunOffLoop proves that
// planReviewGate (tracker.FetchIssueByID) and planClickProofs
// (FetchPullRequestComments) execute asynchronously off the event loop
// without stalling handleTick or racing with event-loop snapshot reads.
func TestAsyncAutoMerge_ReviewGateAndClickProofsRunOffLoop(t *testing.T) {
	t.Parallel()

	const issueID = "AM-UI-ASYNC"
	const headSHA = "abcdef1234567890"

	tracker := &blockingPlanTracker{
		asyncAutoMergeTracker: *newAsyncAutoMergeTracker(),
		fetchEntered:          make(chan struct{}, 2),
		fetchRelease:          make(chan struct{}),
		labels:                []string{"sortie-review:ui"},
	}
	scm := &blockingCommentSCM{
		controlledSCMAdapter: controlledSCMAdapter{
			getMergeabilityFn: func(_ context.Context, _ int, _, _ string) (domain.PRMergeStatus, error) {
				return domain.PRMergeStatus{Mergeability: domain.MergeabilityClean, HeadSHA: headSHA}, nil
			},
			getReviewDecisionFn: func(_ context.Context, _ int, _, _ string) (domain.ReviewDecision, error) {
				return domain.ReviewDecisionApproved, nil
			},
			getCIStatusFn: func(_ context.Context, _ int, _, _ string) (string, error) {
				return "success", nil
			},
			mergePRFn: func(_ context.Context, _ int, _, _ string, _ domain.MergeStrategy, _, _, _ string) (domain.MergeResult, error) {
				return domain.MergeResult{SHA: "merged-ui-sha", Merged: true}, nil
			},
		},
		commentsEntered: make(chan struct{}, 2),
		commentsRelease: make(chan struct{}),
		comments:        []domain.ReviewComment{clickProofsComment(headSHA)},
	}

	var fetchOnce, commentsOnce sync.Once
	releaseFetch := func() { fetchOnce.Do(func() { close(tracker.fetchRelease) }) }
	releaseComments := func() { commentsOnce.Do(func() { close(scm.commentsRelease) }) }
	t.Cleanup(func() {
		releaseFetch()
		releaseComments()
	})

	wm := budgetTickConfig(0)
	wm.config.Polling.IntervalMS = 60000
	wm.config.Tracker.ReleaseState = "Todo"
	wm.config.Tracker.BacklogState = "Backlog"
	wm.config.Tracker.CancelState = "Canceled"
	wm.config.Tracker.DoneState = "Done"
	wm.config.Tracker.HandoffState = "In Review"
	wm.config.Tracker.TerminalStates = []string{"Done"}
	wm.config.Dispatch = gateConfig().Dispatch
	regs := passingPreflightRegistries()
	regs.ReloadWorkflow = func() error { return nil }
	regs.ConfigFunc = wm.Config

	metrics := newAsyncAutoMergeMetrics()
	o := NewOrchestrator(OrchestratorParams{
		State:                       NewState(60000, 4, 0, nil, AgentTotals{}),
		Logger:                      discardLogger(),
		TrackerAdapter:              tracker,
		Router:                      route.NewRouter(tracker, nil),
		AgentAdapter:                &mockAgentAdapter{},
		WorkflowManager:             wm,
		Store:                       &stubVerdictStore{},
		PreflightParams:             regs,
		SCMAdapter:                  scm,
		AutoMergeConfig:             defaultAutoMergeConfig(),
		AutoMergeReactionConfigured: true,
		AutoMergeMaxWorkers:         2,
		Metrics:                     metrics,
	})
	o.drainTimeout = 100 * time.Millisecond
	ctx := startAsyncOrchestrator(t, o)

	pending := newAutoMergePending(issueID, 95)
	pending.CreatedAt = time.Now().UTC()
	pending.RuleName = "check"
	seedAutoMergeOnLoop(t, o, ctx, pending)

	beforePolls := metrics.polls()
	o.RefreshFunc()()
	waittest.Receive(t, tracker.fetchEntered, "ReviewGate entered FetchIssueByID")

	// handleTick finishes and snapshots stay fresh while ReviewGate blocks.
	waittest.Until(t, func() error {
		if got := metrics.polls(); got <= beforePolls {
			return fmt.Errorf("polls = %d, want > %d", got, beforePolls)
		}
		return nil
	})
	if snap, err := o.ServedSnapshotFunc()(); err != nil || snap.Stale {
		t.Fatalf("ServedSnapshotFunc while ReviewGate blocked = stale %v, err %v; want fresh", snap.Stale, err)
	}

	// Unblock ReviewGate and block inside ClickProofs.
	releaseFetch()
	waittest.Receive(t, scm.commentsEntered, "ClickProofs entered FetchPullRequestComments")
	if snap, err := o.ServedSnapshotFunc()(); err != nil || snap.Stale {
		t.Fatalf("ServedSnapshotFunc while ClickProofs blocked = stale %v, err %v; want fresh", snap.Stale, err)
	}

	// Unblock ClickProofs and verify merge completes cleanly.
	releaseComments()
	waittest.Until(t, func() error {
		if got := metrics.mergedCount(); got != 1 {
			return fmt.Errorf("merged count = %d, want 1", got)
		}
		var stillInFlight bool
		if outcome := o.runOnLoop(ctx, func(context.Context) {
			_, stillInFlight = o.state.AutoMergeInFlight[issueID]
		}); outcome != loopRan {
			return fmt.Errorf("runOnLoop = %v", outcome)
		}
		if stillInFlight {
			return fmt.Errorf("issue still in AutoMergeInFlight")
		}
		return nil
	})
}

// TestAsyncAutoMerge_PreflightRetryWaitingForSlotPreservesPendingEntries
// proves that when a due preflight retry cannot immediately acquire a worker
// slot because the pool is saturated by an escalated entry, non-escalated
// pending entries are held in place instead of dropped, and once the slot
// frees the retry runs and unblocks the pending entry to merge.
func TestAsyncAutoMerge_PreflightRetryWaitingForSlotPreservesPendingEntries(t *testing.T) {
	t.Parallel()

	const escalatedID = "AM-PF-ESC"
	const normalID = "AM-PF-NORMAL"

	escEntered := make(chan struct{}, 1)
	escRelease := make(chan struct{})
	var escReleaseOnce sync.Once
	releaseEsc := func() { escReleaseOnce.Do(func() { close(escRelease) }) }
	t.Cleanup(releaseEsc)

	baseSCM := &controlledSCMAdapter{
		getMergeabilityFn: func(ctx context.Context, prNumber int, _, _ string) (domain.PRMergeStatus, error) {
			if prNumber == 101 {
				escEntered <- struct{}{}
				select {
				case <-escRelease:
					return domain.PRMergeStatus{Closed: true}, nil
				case <-ctx.Done():
					return domain.PRMergeStatus{}, ctx.Err()
				}
			}
			return domain.PRMergeStatus{Mergeability: domain.MergeabilityClean, HeadSHA: "sha-normal"}, nil
		},
		getReviewDecisionFn: func(_ context.Context, _ int, _, _ string) (domain.ReviewDecision, error) {
			return domain.ReviewDecisionApproved, nil
		},
		getCIStatusFn: func(_ context.Context, _ int, _, _ string) (string, error) {
			return "success", nil
		},
		mergePRFn: func(_ context.Context, _ int, _, _ string, _ domain.MergeStrategy, _, _, _ string) (domain.MergeResult, error) {
			return domain.MergeResult{SHA: "sha-merged-normal", Merged: true}, nil
		},
	}
	verifier := &blockingScopeVerifierAdapter{
		scopeVerifierAdapter: scopeVerifierAdapter{scm: baseSCM},
		verifyFn: func(context.Context) ([]string, []string, error) {
			return []string{"repo"}, nil, nil
		},
	}

	metrics := newAsyncAutoMergeMetrics()
	tracker := newAsyncAutoMergeTracker()
	o := newAsyncAutoMergeOrchestrator(t, verifier, tracker, discardLogger(), metrics, 1, 0, false)
	ctx := startAsyncOrchestrator(t, o)

	now := time.Now().UTC()
	escPending := newAutoMergePending(escalatedID, 101)
	escPending.CreatedAt = now
	escPending.EscalatedAt = now.Add(-time.Minute)
	escPending.EscalationTrigger = EscalationTriggerBudget

	// Start with preflight failed and no retry due yet; occupy the sole
	// worker slot with the escalated entry's mergeability read.
	if outcome := o.runOnLoop(ctx, func(context.Context) {
		o.state.AutoMergePreflightFailed = true
		o.state.PendingReactions[ReactionKey(escalatedID, ReactionKindAutoMerge)] = escPending
	}); outcome != loopRan {
		t.Fatalf("runOnLoop(setup escalated) = %v, want loopRan", outcome)
	}

	o.RefreshFunc()()
	waittest.Receive(t, escEntered, "escalated worker occupied the sole slot")

	// Now make the preflight retry due and add a non-escalated entry while
	// the worker pool is saturated.
	normalPending := newAutoMergePending(normalID, 102)
	normalPending.CreatedAt = now
	if outcome := o.runOnLoop(ctx, func(context.Context) {
		o.state.AutoMergePreflightRetryDueAt = now.Add(-time.Second)
		o.state.PendingReactions[ReactionKey(normalID, ReactionKindAutoMerge)] = normalPending
	}); outcome != loopRan {
		t.Fatalf("runOnLoop(setup normal) = %v, want loopRan", outcome)
	}

	// Run a tick while the slot is occupied: the due preflight retry cannot
	// start yet, and the non-escalated entry must NOT be dropped.
	triggerAndWaitForPoll(t, o, metrics)

	var normalPresent bool
	if outcome := o.runOnLoop(ctx, func(context.Context) {
		_, normalPresent = o.state.PendingReactions[ReactionKey(normalID, ReactionKindAutoMerge)]
	}); outcome != loopRan {
		t.Fatalf("runOnLoop(check) = %v, want loopRan", outcome)
	}
	if !normalPresent {
		t.Fatal("non-escalated entry was prematurely dropped while due preflight retry waited for a worker slot")
	}

	// Free the slot; the completing escalated worker wakes the loop, which
	// runs the preflight retry and then merges the preserved normal entry.
	releaseEsc()

	waittest.Until(t, func() error {
		if got := metrics.mergedCount(); got != 1 {
			return fmt.Errorf("merged count = %d, want 1", got)
		}
		var failed, normalStillPending bool
		if outcome := o.runOnLoop(ctx, func(context.Context) {
			failed = o.state.AutoMergePreflightFailed
			_, normalStillPending = o.state.PendingReactions[ReactionKey(normalID, ReactionKindAutoMerge)]
		}); outcome != loopRan {
			return fmt.Errorf("runOnLoop = %v", outcome)
		}
		if failed || normalStillPending {
			return fmt.Errorf("failed=%v normalStillPending=%v, want false, false", failed, normalStillPending)
		}
		return nil
	})
}

// TestAsyncAutoMerge_ReplacedOrRemovedDuringMergePRPreservesState proves
// that when an in-flight MergePR finishes after its pending entry was
// removed (with an already-merged conflict) or replaced by a newer entry
// (with a merge success), the result handler neither leaks an attempt
// counter nor deletes the replacement entry.
func TestAsyncAutoMerge_ReplacedOrRemovedDuringMergePRPreservesState(t *testing.T) {
	t.Parallel()

	t.Run("removed while MergePR in flight discards already-merged conflict", func(t *testing.T) {
		t.Parallel()

		const issueID = "AM-RM-CONFLICT"
		mergeEntered := make(chan struct{}, 1)
		mergeRelease := make(chan struct{})
		var releaseOnce sync.Once
		t.Cleanup(func() { releaseOnce.Do(func() { close(mergeRelease) }) })

		scm := &controlledSCMAdapter{
			getMergeabilityFn: func(_ context.Context, _ int, _, _ string) (domain.PRMergeStatus, error) {
				return domain.PRMergeStatus{Mergeability: domain.MergeabilityClean, HeadSHA: "sha-rm"}, nil
			},
			getReviewDecisionFn: func(_ context.Context, _ int, _, _ string) (domain.ReviewDecision, error) {
				return domain.ReviewDecisionApproved, nil
			},
			getCIStatusFn: func(_ context.Context, _ int, _, _ string) (string, error) {
				return "success", nil
			},
			mergePRFn: func(ctx context.Context, _ int, _, _ string, _ domain.MergeStrategy, _, _, _ string) (domain.MergeResult, error) {
				mergeEntered <- struct{}{}
				select {
				case <-mergeRelease:
					return domain.MergeResult{}, &domain.SCMError{Kind: domain.ErrSCMConflict, Message: "Pull Request is already merged"}
				case <-ctx.Done():
					return domain.MergeResult{}, ctx.Err()
				}
			},
		}

		metrics := newAsyncAutoMergeMetrics()
		tracker := newAsyncAutoMergeTracker()
		o := newAsyncAutoMergeOrchestrator(t, scm, tracker, discardLogger(), metrics, 2, 0, false)
		ctx := startAsyncOrchestrator(t, o)

		rkey := ReactionKey(issueID, ReactionKindAutoMerge)
		pending := newAutoMergePending(issueID, 110)
		pending.CreatedAt = time.Now().UTC()
		seedAutoMergeOnLoop(t, o, ctx, pending)

		o.RefreshFunc()()
		waittest.Receive(t, mergeEntered, "worker entered MergePR")

		if outcome := o.runOnLoop(ctx, func(context.Context) {
			delete(o.state.PendingReactions, rkey)
			delete(o.state.ReactionAttempts, rkey)
		}); outcome != loopRan {
			t.Fatalf("runOnLoop(remove) = %v, want loopRan", outcome)
		}

		releaseOnce.Do(func() { close(mergeRelease) })

		waittest.Until(t, func() error {
			var inFlight, pendingExists, attemptExists bool
			if outcome := o.runOnLoop(ctx, func(context.Context) {
				_, inFlight = o.state.AutoMergeInFlight[issueID]
				_, pendingExists = o.state.PendingReactions[rkey]
				_, attemptExists = o.state.ReactionAttempts[rkey]
			}); outcome != loopRan {
				return fmt.Errorf("runOnLoop = %v", outcome)
			}
			if inFlight {
				return fmt.Errorf("issue still in AutoMergeInFlight")
			}
			if pendingExists || attemptExists {
				return fmt.Errorf("pendingExists=%v attemptExists=%v, want false, false", pendingExists, attemptExists)
			}
			return nil
		})

		if got := metrics.mergedCount(); got != 0 {
			t.Fatalf("merged count = %d, want 0 for already-removed entry", got)
		}
	})

	t.Run("replaced while MergePR in flight keeps replacement entry intact", func(t *testing.T) {
		t.Parallel()

		const issueID = "AM-REPLACED"
		mergeEntered := make(chan struct{}, 1)
		mergeRelease := make(chan struct{})
		var releaseOnce sync.Once
		t.Cleanup(func() { releaseOnce.Do(func() { close(mergeRelease) }) })

		scm := &controlledSCMAdapter{
			getMergeabilityFn: func(_ context.Context, _ int, _, _ string) (domain.PRMergeStatus, error) {
				return domain.PRMergeStatus{Mergeability: domain.MergeabilityClean, HeadSHA: "sha-rep"}, nil
			},
			getReviewDecisionFn: func(_ context.Context, _ int, _, _ string) (domain.ReviewDecision, error) {
				return domain.ReviewDecisionApproved, nil
			},
			getCIStatusFn: func(_ context.Context, _ int, _, _ string) (string, error) {
				return "success", nil
			},
			mergePRFn: func(ctx context.Context, prNumber int, _, _ string, _ domain.MergeStrategy, _, _, _ string) (domain.MergeResult, error) {
				if prNumber == 111 {
					mergeEntered <- struct{}{}
					select {
					case <-mergeRelease:
						return domain.MergeResult{SHA: "sha-merged-111", Merged: true}, nil
					case <-ctx.Done():
						return domain.MergeResult{}, ctx.Err()
					}
				}
				return domain.MergeResult{SHA: "sha-merged-112", Merged: true}, nil
			},
		}

		metrics := newAsyncAutoMergeMetrics()
		tracker := newAsyncAutoMergeTracker()
		o := newAsyncAutoMergeOrchestrator(t, scm, tracker, discardLogger(), metrics, 2, 0, false)
		ctx := startAsyncOrchestrator(t, o)

		rkey := ReactionKey(issueID, ReactionKindAutoMerge)
		oldPending := newAutoMergePending(issueID, 111)
		oldPending.CreatedAt = time.Now().UTC()
		seedAutoMergeOnLoop(t, o, ctx, oldPending)

		o.RefreshFunc()()
		waittest.Receive(t, mergeEntered, "worker entered MergePR for PR 111")

		// Replace with a newer PR entry deferred in the future so it is not
		// immediately dispatched before we inspect state.
		replacement := newAutoMergePending(issueID, 112)
		replacement.CreatedAt = time.Now().UTC()
		replacement.PendingRetryAt = time.Now().UTC().Add(time.Hour)
		if outcome := o.runOnLoop(ctx, func(context.Context) {
			o.state.PendingReactions[rkey] = replacement
			delete(o.state.ReactionAttempts, rkey)
		}); outcome != loopRan {
			t.Fatalf("runOnLoop(replace) = %v, want loopRan", outcome)
		}

		releaseOnce.Do(func() { close(mergeRelease) })

		waittest.Until(t, func() error {
			if got := metrics.mergedCount(); got != 1 {
				return fmt.Errorf("merged count = %d, want 1", got)
			}
			var inFlight bool
			var cur *PendingReaction
			var attempts int
			if outcome := o.runOnLoop(ctx, func(context.Context) {
				_, inFlight = o.state.AutoMergeInFlight[issueID]
				cur = o.state.PendingReactions[rkey]
				attempts = o.state.ReactionAttempts[rkey]
			}); outcome != loopRan {
				return fmt.Errorf("runOnLoop = %v", outcome)
			}
			if inFlight {
				return fmt.Errorf("issue still in AutoMergeInFlight")
			}
			if cur != replacement {
				return fmt.Errorf("PendingReactions[%s] = %p, want replacement %p", rkey, cur, replacement)
			}
			if attempts != 0 {
				return fmt.Errorf("ReactionAttempts[%s] = %d, want 0 for replacement", rkey, attempts)
			}
			return nil
		})
	})
}

// TestAsyncAutoMerge_ReviewGateDeniesUnreadBeforeBudgetEscalation proves
// that an unread pending entry with spent ReactionAttempts is still
// evaluated by ReviewGate and dropped cleanly when ReviewGate denies it,
// rather than falsely escalating before classification.
func TestAsyncAutoMerge_ReviewGateDeniesUnreadBeforeBudgetEscalation(t *testing.T) {
	t.Parallel()

	const issueID = "AM-GATE-DENY"
	state := stateWithAutoMergePending(t, issueID, 113)
	rkey := ReactionKey(issueID, ReactionKindAutoMerge)
	state.PendingReactions[rkey].RuleName = "implement"
	state.ReactionAttempts[rkey] = 5 // equals default MaxRetries (5)

	metrics := newAutoMergeMetricsSpy()
	scm := &controlledSCMAdapter{}
	params := autoMergeParams(&reviewReconcileStore{}, scm, &reviewTrackerStub{})
	params.ReviewGate = planReviewGate(gateConfig(), &labelTracker{labels: []string{"sortie-review:human"}}, allMet{})

	reconcileAutoMerge(state, params, discardLogger(), context.Background(), metrics)
	state.TrackerOpsWg.Wait()

	if _, ok := state.PendingReactions[rkey]; ok {
		t.Fatal("PendingReactions entry kept after ReviewGate denial; want dropped")
	}
	if _, ok := state.ReactionAttempts[rkey]; ok {
		t.Fatal("ReactionAttempts kept after ReviewGate denial; want deleted")
	}
	if got := metrics.autoMerge["escalated"]; got != 0 {
		t.Fatalf("escalated metric = %d, want 0 when ReviewGate denies", got)
	}
}
