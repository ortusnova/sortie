package orchestrator

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/logging"
	"github.com/sortie-ai/sortie/internal/persistence"
)

// autoMergePendingBackoffBase is the base interval for auto-merge
// pending exponential backoff.
const autoMergePendingBackoffBase = 10 * time.Second

// autoMergePendingBackoffCap is the maximum interval between
// auto-merge precondition checks.
const autoMergePendingBackoffCap = 5 * time.Minute

// defaultAutoMergeMaxWorkers bounds concurrent asynchronous auto-merge
// worker goroutines when no explicit cap is configured.
const defaultAutoMergeMaxWorkers = 4

// defaultAutoMergeOpTimeout bounds each individual blocking network,
// SCM, review-gate, click-proofs, or merge operation executed off the
// event loop.
const defaultAutoMergeOpTimeout = 30 * time.Second

// autoMergeDocsURL is the operator-facing reference for GitHub merge
// scope and token guidance, surfaced in structured logs.
const autoMergeDocsURL = "https://docs.github.com/en/rest/pulls/pulls#merge-a-pull-request"

// autoMergeCheckOutcome classifies the result of off-loop auto-merge
// precondition evaluation before applying state changes on the event loop.
type autoMergeCheckOutcome int

const (
	autoMergeOutcomeReady autoMergeCheckOutcome = iota + 1
	autoMergeOutcomeReviewGateErr
	autoMergeOutcomeReviewGateDenied
	autoMergeOutcomeTTLExpired
	autoMergeOutcomeNotFoundEscalated
	autoMergeOutcomeMergeabilityErr
	autoMergeOutcomeAlreadyMergedRead
	autoMergeOutcomeClosedEscalated
	autoMergeOutcomeEscalatedDeferred
	autoMergeOutcomeClosedUIStory
	autoMergeOutcomeDraft
	autoMergeOutcomeMergeabilityUnknown
	autoMergeOutcomeNotMergeable
	autoMergeOutcomeReviewDecisionErr
	autoMergeOutcomeReviewNotApproved
	autoMergeOutcomeCIStatusErr
	autoMergeOutcomeCIPending
	autoMergeOutcomeCINotGreen
	autoMergeOutcomeMissingHeadSHA
	autoMergeOutcomeClickProofsErr
	autoMergeOutcomeClickProofsMissing
	autoMergeOutcomeHandoffDeferred
	autoMergeOutcomeBudgetExhausted
)

// autoMergeWorkItem captures an immutable snapshot of one eligible
// auto-merge pending entry for off-loop I/O evaluation. The live pending
// and autoMergeData pointers are never dereferenced off the event loop;
// they are used strictly on the event loop to verify entry identity and
// apply results.
type autoMergeWorkItem struct {
	key              string
	issueID          string
	identifier       string
	pending          *PendingReaction
	autoMergeData    *AutoMergeReactionData
	pendingCopy      PendingReaction
	dataCopy         AutoMergeReactionData
	escalationStands bool
	createdAt        time.Time
	now              time.Time
	pollInterval     time.Duration
	ttl              time.Duration
	opTimeout        time.Duration
	applyOpTimeout   bool
	deferHandoff     bool
	budgetSpent      bool
	entryLog         *slog.Logger
}

// autoMergePreconditionResult carries the outcome of off-loop
// precondition queries back to the event loop.
type autoMergePreconditionResult struct {
	outcome        autoMergeCheckOutcome
	story          reviewStory
	liveProof      bool
	reviewGateWhy  string
	mergeStatus    domain.PRMergeStatus
	reviewDecision domain.ReviewDecision
	ciConclusion   string
	missingRecord  string
	fingerprint    string
	err            error
}

// reconcileAutoMerge polls auto-merge preconditions for each merge-kind
// entry in state.PendingReactions and, when all preconditions are
// satisfied and the per-fingerprint dedup has not seen this attempt,
// executes the merge call.
//
// When params.AutoMergeRunOnLoop is set (the orchestrator event-loop
// path), all blocking network, SCM, review-gate, click-proofs, and merge
// I/O executes asynchronously off the event loop in bounded background
// goroutines tracked by state.TrackerOpsWg with per-operation timeouts
// and per-issue in-flight deduplication via state.AutoMergeInFlight.
// State transitions are serialized back onto the event loop through
// params.AutoMergeRunOnLoop. When params.AutoMergeRunOnLoop is nil, the
// pass executes inline on the caller's goroutine.
//
// Called from [ReconcileRunningIssues] after the CI, review, bot-review,
// and merge-conflict reconcile passes. Skipped entirely when
// params.SCMAdapter is nil or params.AutoMergeReactionConfigured is false.
func reconcileAutoMerge(state *State, params ReconcileParams, log *slog.Logger, ctx context.Context, metrics domain.Metrics) {
	if params.SCMAdapter == nil {
		return
	}
	if !params.AutoMergeReactionConfigured {
		return
	}

	if state.AutoMergeInFlight == nil {
		state.AutoMergeInFlight = make(map[string]struct{})
	}

	now := autoMergeNow(params.NowFunc)
	pollInterval := max(time.Duration(params.AutoMergeConfig.PollIntervalMS)*time.Millisecond, 30*time.Second)
	ttl := params.AutoMergePendingTTL
	async := params.AutoMergeRunOnLoop != nil
	var sem chan struct{}
	if async {
		sem = autoMergeSemaphore(state, params)
	}

	// Consume a scheduled preflight retry at the top of the function
	// so a successful retry restores merge processing promptly. The retry
	// runs at most once per orchestrator lifetime; clear the timestamp
	// eagerly once accepted so a verifier panic does not leave the retry
	// available on a future tick.
	if !state.AutoMergePreflightRetryDueAt.IsZero() && !now.Before(state.AutoMergePreflightRetryDueAt) && !state.AutoMergePreflightInFlight {
		if async {
			if tryAcquireAutoMergeSlot(sem) {
				state.AutoMergePreflightRetryDueAt = time.Time{}
				state.AutoMergePreflightInFlight = true
				startAsyncAutoMergePreflightRetry(ctx, state, params, log, sem)
			}
		} else {
			state.AutoMergePreflightRetryDueAt = time.Time{}
			opCtx, cancel := withAutoMergeTimeout(ctx, params.AutoMergeOpTimeout, false)
			passed, _, retryErr := RunAutoMergePreflightRetry(opCtx, params.SCMAdapter, params.AutoMergeConfig.DeleteBranch, log)
			cancel()
			applyAutoMergePreflightRetryResult(state, passed, retryErr)
		}
	}
	preflightRetryWaiting := !state.AutoMergePreflightRetryDueAt.IsZero() && !now.Before(state.AutoMergePreflightRetryDueAt)

	// Collect and sort auto-merge keys so bounded worker slots are
	// assigned deterministically across ticks.
	keys := make([]string, 0, len(state.PendingReactions))
	for key, pending := range state.PendingReactions {
		if pending.Kind == ReactionKindAutoMerge {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)

	for _, key := range keys {
		pending, exists := state.PendingReactions[key]
		if !exists || pending.Kind != ReactionKindAutoMerge {
			continue
		}

		autoMergeData, ok := pending.KindData.(*AutoMergeReactionData)
		if !ok {
			delete(state.PendingReactions, key)
			log.ErrorContext(ctx, "unexpected KindData type for auto_merge reaction",
				slog.String("issue_id", pending.IssueID),
				slog.String("type", fmt.Sprintf("%T", pending.KindData)),
			)
			continue
		}

		// Per-issue in-flight deduplication: skip launching another check
		// or merge while an async worker for this issue is already running.
		if _, inFlight := state.AutoMergeInFlight[pending.IssueID]; inFlight {
			continue
		}

		entryLog := logging.WithIssue(log, pending.IssueID, pending.Identifier)

		// While the one-shot preflight retry is due and waiting for a
		// worker slot or running off-loop, leave non-escalated entries
		// queued until the retry resolves rather than dropping them
		// prematurely.
		if (state.AutoMergePreflightInFlight || preflightRetryWaiting) && !pending.escalationStands() {
			continue
		}

		// A standing escalation outlives the preflight failure: it reads
		// the pull request to learn that it merged or closed, and
		// dispatches nothing.
		if state.AutoMergePreflightFailed && !pending.escalationStands() {
			delete(state.PendingReactions, key)
			entryLog.Warn("auto_merge skipped: preflight failed",
				slog.Int("pr_number", autoMergeData.PRNumber),
			)
			continue
		}

		// When ReviewGate is absent or has already classified whether
		// this story is a UI story, enforce the watch window, open
		// hand-off deferral, and count-based escalation cheaply on the
		// event loop before spawning any worker. When ReviewGate is set
		// and the story kind is unread, ReviewGate and the watch window
		// run first so a denied or expired entry is dropped rather than
		// escalated.
		rkey := ReactionKey(pending.IssueID, ReactionKindAutoMerge)
		gatePendingClassification := params.ReviewGate != nil && autoMergeData.story == storyUnread
		if !gatePendingClassification {
			if ttl > 0 && !pending.escalationStands() && !watchesUIStory(pending) && now.Sub(pending.CreatedAt) > ttl {
				delete(state.PendingReactions, key)
				delete(state.ReactionAttempts, rkey)
				entryLog.Warn("auto_merge watch window elapsed, dropping",
					slog.Int64("window_ms", int64(ttl/time.Millisecond)),
					slog.Int64("age_ms", int64(now.Sub(pending.CreatedAt)/time.Millisecond)),
				)
				continue
			}
		}

		if reactionWaits(pending, now) {
			continue
		}
		retryEscalationSave(ctx, state, params.Store, pending, entryLog)

		open := openHandoffParts(state, pending.IssueID)
		if !gatePendingClassification && len(open) > 0 && !pending.escalationStands() {
			pending.PendingRetryAt = now.Add(pollInterval)
			requeueReaction(state, key, pending, waitHandoffParts)
			entryLog.Debug("auto_merge deferred: a hand-off part is open",
				slog.Int("pr_number", autoMergeData.PRNumber),
				slog.String("handoff_part", open[0].ID),
				slog.Int("open_parts", len(open)),
			)
			continue
		}

		turnCount := state.ReactionAttempts[rkey]
		// A ceiling of 0 means no bound, so it never counts the tries as spent.
		spent := params.AutoMergeConfig.MaxRetries > 0 && turnCount >= params.AutoMergeConfig.MaxRetries
		endLiftedBudgetEscalation(ctx, params.Store, pending, spent, entryLog)
		if !gatePendingClassification && spent && !pending.escalationStands() {
			delete(state.PendingReactions, key)
			escalateAutoMergeFailure(state, params, pending, turnCount, EscalationTriggerBudget, "", autoMergeData, now, pollInterval, entryLog, ctx, metrics)
			continue
		}

		pendingCopy := *pending
		pendingCopy.LastCheck = nil
		pendingCopy.Triage = nil
		pendingCopy.IssueIdentity.Labels = slices.Clone(pending.IssueIdentity.Labels)

		item := autoMergeWorkItem{
			key:              key,
			issueID:          pending.IssueID,
			identifier:       pending.Identifier,
			pending:          pending,
			autoMergeData:    autoMergeData,
			pendingCopy:      pendingCopy,
			dataCopy:         *autoMergeData,
			escalationStands: pending.escalationStands(),
			createdAt:        pending.CreatedAt,
			now:              now,
			pollInterval:     pollInterval,
			ttl:              ttl,
			opTimeout:        params.AutoMergeOpTimeout,
			applyOpTimeout:   async || params.AutoMergeOpTimeout > 0,
			deferHandoff:     len(open) > 0,
			budgetSpent:      spent,
			entryLog:         entryLog,
		}

		if !async {
			runAutoMergeItemSync(ctx, state, params, item, metrics)
			continue
		}

		if !tryAcquireAutoMergeSlot(sem) {
			// Worker pool is at capacity; leave the entry due in
			// state.PendingReactions so a completing worker wakes the
			// loop to claim it.
			continue
		}
		state.AutoMergeInFlight[item.issueID] = struct{}{}
		startAsyncAutoMergeWorker(ctx, state, params, item, sem, metrics)
	}
}

// runAutoMergeItemSync executes one auto-merge work item inline on the
// caller's goroutine when no event-loop handoff callback is configured.
func runAutoMergeItemSync(ctx context.Context, state *State, params ReconcileParams, item autoMergeWorkItem, metrics domain.Metrics) {
	res := evalAutoMergePreconditions(ctx, item, params)
	proceed, _ := applyAutoMergePreconditions(ctx, state, params, item, res, metrics, false)
	if !proceed {
		return
	}

	opCtx, cancel := withAutoMergeTimeout(ctx, item.opTimeout, item.applyOpTimeout)
	mergeResult, mergeErr := params.SCMAdapter.MergePR(
		opCtx,
		item.dataCopy.PRNumber,
		item.dataCopy.Owner,
		item.dataCopy.Repo,
		params.AutoMergeConfig.Strategy,
		"",
		"",
		res.mergeStatus.HeadSHA,
	)
	cancel()

	applyAutoMergeCallResult(ctx, state, params, item, res, mergeResult, mergeErr, metrics, false)
}

// startAsyncAutoMergePreflightRetry runs the one-shot scope-verification
// retry off the event loop and applies the result back via
// params.AutoMergeRunOnLoop. The caller must have already acquired a slot
// from sem.
func startAsyncAutoMergePreflightRetry(ctx context.Context, state *State, params ReconcileParams, log *slog.Logger, sem chan struct{}) {
	adapter := params.SCMAdapter
	deleteBranch := params.AutoMergeConfig.DeleteBranch
	opTimeout := params.AutoMergeOpTimeout
	runOnLoop := params.AutoMergeRunOnLoop
	onWake := params.OnAutoMergeWake
	onApplied := params.OnAutoMergeApplied
	nowFn := params.NowFunc

	state.TrackerOpsWg.Go(func() {
		var releaseOnce sync.Once
		releaseSlot := func() { releaseOnce.Do(func() { <-sem }) }
		defer releaseSlot()

		opCtx, cancel := withAutoMergeTimeout(ctx, opTimeout, true)
		passed, _, retryErr := RunAutoMergePreflightRetry(opCtx, adapter, deleteBranch, log)
		cancel()

		var wake bool
		outcome := runOnLoop(ctx, func(context.Context) {
			state.AutoMergePreflightInFlight = false
			applyAutoMergePreflightRetryResult(state, passed, retryErr)
			if onApplied != nil {
				onApplied()
			}
			// Release the semaphore slot before runOnLoop unblocks so the
			// next event-loop tick cannot observe the slot still occupied.
			releaseSlot()
			applyNow := autoMergeNow(nowFn)
			wake = hasDueAutoMergeWork(state, applyNow) ||
				(state.AutoMergePreflightFailed && hasNonEscalatedAutoMergeEntry(state))
		})
		releaseSlot()
		if outcome == loopRan && wake && onWake != nil {
			onWake()
		}
	})
}

// startAsyncAutoMergeWorker executes blocking precondition checks and,
// when approved by the event-loop checkpoint, the PR merge call off the
// event loop on a bounded goroutine tracked by state.TrackerOpsWg. The
// caller must have already acquired a slot from sem and recorded
// item.issueID in state.AutoMergeInFlight.
func startAsyncAutoMergeWorker(ctx context.Context, state *State, params ReconcileParams, item autoMergeWorkItem, sem chan struct{}, metrics domain.Metrics) {
	runOnLoop := params.AutoMergeRunOnLoop
	onWake := params.OnAutoMergeWake

	state.TrackerOpsWg.Go(func() {
		var releaseOnce sync.Once
		releaseSlot := func() { releaseOnce.Do(func() { <-sem }) }
		defer releaseSlot()

		res := evalAutoMergePreconditions(ctx, item, params)

		var (
			proceed bool
			wake    bool
		)
		outcome := runOnLoop(ctx, func(loopCtx context.Context) {
			proceed, wake = applyAutoMergePreconditions(loopCtx, state, params, item, res, metrics, true)
			if !proceed {
				// Release the slot on the event loop before returning so a
				// concurrent tick immediately sees the freed worker slot.
				releaseSlot()
			}
		})
		if outcome != loopRan || !proceed {
			releaseSlot()
			if outcome == loopRan && wake && onWake != nil {
				onWake()
			}
			return
		}

		opCtx, cancel := withAutoMergeTimeout(ctx, item.opTimeout, true)
		mergeResult, mergeErr := params.SCMAdapter.MergePR(
			opCtx,
			item.dataCopy.PRNumber,
			item.dataCopy.Owner,
			item.dataCopy.Repo,
			params.AutoMergeConfig.Strategy,
			"",
			"",
			res.mergeStatus.HeadSHA,
		)
		cancel()

		wake = false
		outcome = runOnLoop(ctx, func(loopCtx context.Context) {
			wake = applyAutoMergeCallResult(loopCtx, state, params, item, res, mergeResult, mergeErr, metrics, true)
			releaseSlot()
		})
		releaseSlot()
		if outcome == loopRan && wake && onWake != nil {
			onWake()
		}
	})
}

// evalAutoMergePreconditions performs all blocking precondition reads
// (review gate, mergeability, review decision, CI status, and
// click-proofs) using only immutable copies so it is safe to run off the
// event loop.
func evalAutoMergePreconditions(ctx context.Context, item autoMergeWorkItem, params ReconcileParams) autoMergePreconditionResult {
	pendingCopy := item.pendingCopy
	dataCopy := item.dataCopy
	pendingCopy.KindData = &dataCopy

	res := autoMergePreconditionResult{
		story:     dataCopy.story,
		liveProof: dataCopy.liveProof,
	}

	if params.ReviewGate != nil {
		opCtx, cancel := withAutoMergeTimeout(ctx, item.opTimeout, item.applyOpTimeout)
		allowed, why, gateErr := params.ReviewGate(opCtx, &pendingCopy)
		cancel()
		res.story = dataCopy.story
		res.liveProof = dataCopy.liveProof
		if gateErr != nil {
			res.outcome = autoMergeOutcomeReviewGateErr
			res.err = gateErr
			return res
		}
		if !allowed {
			res.outcome = autoMergeOutcomeReviewGateDenied
			res.reviewGateWhy = why
			return res
		}
	}

	if item.ttl > 0 && !item.escalationStands && dataCopy.story != storyUI && item.now.Sub(item.createdAt) > item.ttl {
		res.outcome = autoMergeOutcomeTTLExpired
		return res
	}

	if item.deferHandoff && !item.escalationStands {
		res.outcome = autoMergeOutcomeHandoffDeferred
		return res
	}

	if item.budgetSpent && !item.escalationStands {
		res.outcome = autoMergeOutcomeBudgetExhausted
		return res
	}

	opCtx, cancel := withAutoMergeTimeout(ctx, item.opTimeout, item.applyOpTimeout)
	mergeStatus, err := params.SCMAdapter.GetMergeability(opCtx, dataCopy.PRNumber, dataCopy.Owner, dataCopy.Repo)
	cancel()
	res.mergeStatus = mergeStatus

	if item.escalationStands && isPullRequestNotFound(err) {
		res.outcome = autoMergeOutcomeNotFoundEscalated
		res.err = err
		return res
	}
	if err != nil {
		res.outcome = autoMergeOutcomeMergeabilityErr
		res.err = err
		return res
	}

	if mergeStatus.Merged {
		res.outcome = autoMergeOutcomeAlreadyMergedRead
		return res
	}

	if item.escalationStands {
		if mergeStatus.Closed {
			res.outcome = autoMergeOutcomeClosedEscalated
			return res
		}
		res.outcome = autoMergeOutcomeEscalatedDeferred
		return res
	}

	if mergeStatus.Closed && dataCopy.story == storyUI {
		res.outcome = autoMergeOutcomeClosedUIStory
		return res
	}

	if mergeStatus.Draft {
		res.outcome = autoMergeOutcomeDraft
		return res
	}

	if mergeStatus.Mergeability == domain.MergeabilityUnknown {
		res.outcome = autoMergeOutcomeMergeabilityUnknown
		return res
	}

	if mergeStatus.Mergeability != domain.MergeabilityClean && mergeStatus.Mergeability != domain.MergeabilityUnstable {
		res.outcome = autoMergeOutcomeNotMergeable
		return res
	}

	opCtx, cancel = withAutoMergeTimeout(ctx, item.opTimeout, item.applyOpTimeout)
	reviewDecision, err := params.SCMAdapter.GetReviewDecision(opCtx, dataCopy.PRNumber, dataCopy.Owner, dataCopy.Repo)
	cancel()
	res.reviewDecision = reviewDecision
	if err != nil {
		res.outcome = autoMergeOutcomeReviewDecisionErr
		res.err = err
		return res
	}

	if reviewDecision != domain.ReviewDecisionApproved && reviewDecision != domain.ReviewDecisionNotRequired {
		res.outcome = autoMergeOutcomeReviewNotApproved
		return res
	}

	if params.AutoMergeConfig.RequireCI {
		opCtx, cancel = withAutoMergeTimeout(ctx, item.opTimeout, item.applyOpTimeout)
		ciConclusion, ciErr := params.SCMAdapter.GetCIStatus(opCtx, dataCopy.PRNumber, dataCopy.Owner, dataCopy.Repo)
		cancel()
		res.ciConclusion = ciConclusion
		if ciErr != nil {
			res.outcome = autoMergeOutcomeCIStatusErr
			res.err = ciErr
			return res
		}
		if ciConclusion == "pending" {
			res.outcome = autoMergeOutcomeCIPending
			return res
		}
		if ciConclusion != "success" && ciConclusion != "" {
			res.outcome = autoMergeOutcomeCINotGreen
			return res
		}
	}

	if mergeStatus.HeadSHA == "" {
		res.outcome = autoMergeOutcomeMissingHeadSHA
		return res
	}

	if params.ClickProofs != nil || dataCopy.liveProof {
		recorded, missing, proofErr := false, LiveProofMarker, error(nil)
		if params.ClickProofs != nil {
			opCtx, cancel = withAutoMergeTimeout(ctx, item.opTimeout, item.applyOpTimeout)
			recorded, missing, proofErr = params.ClickProofs(opCtx, &pendingCopy, &dataCopy, mergeStatus.HeadSHA)
			cancel()
		}
		if proofErr != nil {
			res.outcome = autoMergeOutcomeClickProofsErr
			res.err = proofErr
			return res
		}
		if !recorded {
			res.outcome = autoMergeOutcomeClickProofsMissing
			res.missingRecord = missing
			return res
		}
	}

	res.fingerprint = buildAutoMergeFingerprint(mergeStatus.HeadSHA, reviewDecision)
	res.outcome = autoMergeOutcomeReady
	return res
}

// applyAutoMergePreconditions applies the result of
// [evalAutoMergePreconditions] on the event loop. When proceed is true,
// state.AutoMergeInFlight[item.issueID] remains set for the subsequent
// MergePR call; otherwise it is cleared here. wake reports whether the
// caller should request a follow-up tick after releasing its worker slot.
func applyAutoMergePreconditions(
	ctx context.Context,
	state *State,
	params ReconcileParams,
	item autoMergeWorkItem,
	res autoMergePreconditionResult,
	metrics domain.Metrics,
	async bool,
) (proceed bool, wake bool) {
	now := autoMergeNow(params.NowFunc)
	rkey := ReactionKey(item.issueID, ReactionKindAutoMerge)

	if state.PendingReactions[item.key] != item.pending {
		delete(state.AutoMergeInFlight, item.issueID)
		return false, async && hasDueAutoMergeWork(state, now)
	}

	item.autoMergeData.story = res.story
	item.autoMergeData.liveProof = res.liveProof
	notePullRequestURL(item.pending, res.mergeStatus)

	notify := func() {
		if async && params.OnAutoMergeApplied != nil {
			params.OnAutoMergeApplied()
		}
	}

	if res.outcome != autoMergeOutcomeReady {
		delete(state.AutoMergeInFlight, item.issueID)
		mergedRead := false

		switch res.outcome {
		case autoMergeOutcomeReviewGateErr:
			delay := applyAutoMergeBackoff(state, item.key, item.pending, now, item.pollInterval)
			item.entryLog.Warn("auto_merge review gate read failed",
				slog.Any("error", res.err),
				slog.Int64("retry_after_ms", int64(delay/time.Millisecond)),
			)

		case autoMergeOutcomeReviewGateDenied:
			delete(state.PendingReactions, item.key)
			delete(state.ReactionAttempts, rkey)
			item.entryLog.Info("auto_merge not allowed by the story's review gate, dropping",
				slog.Int("pr_number", item.autoMergeData.PRNumber),
				slog.String("reason", res.reviewGateWhy),
			)

		case autoMergeOutcomeTTLExpired:
			delete(state.PendingReactions, item.key)
			delete(state.ReactionAttempts, rkey)
			item.entryLog.Warn("auto_merge watch window elapsed, dropping",
				slog.Int64("window_ms", int64(item.ttl/time.Millisecond)),
				slog.Int64("age_ms", int64(item.now.Sub(item.createdAt)/time.Millisecond)),
			)

		case autoMergeOutcomeNotFoundEscalated:
			delete(state.PendingReactions, item.key)
			endEscalationAndCounter(ctx, state, params.Store, item.pending, item.entryLog)
			item.entryLog.Warn("auto_merge pull request not found, dropping escalated entry",
				slog.Int("pr_number", item.autoMergeData.PRNumber),
			)

		case autoMergeOutcomeMergeabilityErr:
			delay := applyAutoMergeBackoff(state, item.key, item.pending, now, item.pollInterval)
			item.entryLog.Warn("auto_merge mergeability fetch failed",
				slog.Any("error", res.err),
				slog.Int("pending_attempts", item.pending.PendingAttempts),
				slog.Int64("retry_after_ms", int64(delay/time.Millisecond)),
			)
			metrics.IncAutoMergeReactions(outcomeError)

		case autoMergeOutcomeAlreadyMergedRead:
			delete(state.PendingReactions, item.key)
			recordIssueOutcome(ctx, params.Store, mergedOutcome(item.issueID, ReactionKindAutoMerge, item.autoMergeData.PRNumber, item.autoMergeData.Owner, item.autoMergeData.Repo, now), item.entryLog)
			endEscalation(ctx, params.Store, item.pending, item.entryLog)
			delete(state.ReactionAttempts, rkey)
			delete(state.ClickProofsAsked, item.issueID)
			if err := params.Store.DeleteReactionFingerprint(ctx, item.issueID, ReactionKindAutoMerge); err != nil {
				item.entryLog.Warn("auto_merge fingerprint delete failed",
					slog.Any("error", err),
				)
			}
			item.entryLog.Info("auto_merge pr found merged, dropping",
				slog.Int("pr_number", item.autoMergeData.PRNumber),
			)
			if async {
				nudgeMergeCompletion(state, item.issueID, now)
				mergedRead = true
			}

		case autoMergeOutcomeClosedEscalated:
			delete(state.PendingReactions, item.key)
			endEscalationAndCounter(ctx, state, params.Store, item.pending, item.entryLog)
			item.entryLog.Info("auto_merge pr found closed, dropping escalated entry",
				slog.Int("pr_number", item.autoMergeData.PRNumber),
			)

		case autoMergeOutcomeEscalatedDeferred:
			item.pending.PendingRetryAt = now.Add(item.pollInterval)
			requeueReaction(state, item.key, item.pending, waitPollInterval)

		case autoMergeOutcomeClosedUIStory:
			delete(state.PendingReactions, item.key)
			delete(state.ReactionAttempts, rkey)
			delete(state.ClickProofsAsked, item.issueID)
			item.entryLog.Info("auto_merge pr found closed, dropping ui story entry",
				slog.Int("pr_number", item.autoMergeData.PRNumber),
			)

		case autoMergeOutcomeDraft:
			item.pending.PendingRetryAt = now.Add(item.pollInterval)
			requeueReaction(state, item.key, item.pending, waitPollInterval)
			item.entryLog.Debug("auto_merge skipped: PR is draft",
				slog.Int("pr_number", item.autoMergeData.PRNumber),
			)

		case autoMergeOutcomeMergeabilityUnknown:
			item.pending.PendingRetryAt = now.Add(item.pollInterval)
			requeueReaction(state, item.key, item.pending, waitPollInterval)
			item.entryLog.Debug("auto_merge deferred: mergeability unknown",
				slog.Int("pr_number", item.autoMergeData.PRNumber),
			)

		case autoMergeOutcomeNotMergeable:
			item.pending.PendingRetryAt = now.Add(item.pollInterval)
			requeueReaction(state, item.key, item.pending, waitPollInterval)
			item.entryLog.Debug("auto_merge deferred: PR not mergeable",
				slog.String("state", string(res.mergeStatus.Mergeability)),
				slog.Int("pr_number", item.autoMergeData.PRNumber),
			)

		case autoMergeOutcomeReviewDecisionErr:
			delay := applyAutoMergeBackoff(state, item.key, item.pending, now, item.pollInterval)
			item.entryLog.Warn("auto_merge review decision fetch failed",
				slog.Any("error", res.err),
				slog.Int("pending_attempts", item.pending.PendingAttempts),
				slog.Int64("retry_after_ms", int64(delay/time.Millisecond)),
			)
			metrics.IncAutoMergeReactions(outcomeError)

		case autoMergeOutcomeReviewNotApproved:
			item.pending.PendingRetryAt = now.Add(item.pollInterval)
			requeueReaction(state, item.key, item.pending, waitPollInterval)
			warnCriteriaNeedsReview(state, params, item.pending, res.reviewDecision, item.autoMergeData.PRNumber, item.entryLog)
			item.entryLog.Debug("auto_merge deferred: review decision not approved",
				slog.String("decision", string(res.reviewDecision)),
				slog.Int("pr_number", item.autoMergeData.PRNumber),
			)

		case autoMergeOutcomeCIStatusErr:
			delay := applyAutoMergeBackoff(state, item.key, item.pending, now, item.pollInterval)
			item.entryLog.Warn("auto_merge ci status fetch failed",
				slog.Any("error", res.err),
				slog.Int("pending_attempts", item.pending.PendingAttempts),
				slog.Int64("retry_after_ms", int64(delay/time.Millisecond)),
			)
			metrics.IncAutoMergeReactions(outcomeError)

		case autoMergeOutcomeCIPending:
			item.pending.PendingRetryAt = now.Add(item.pollInterval)
			requeueReaction(state, item.key, item.pending, waitPollInterval)
			item.entryLog.Debug("auto_merge deferred: CI pending",
				slog.Int("pr_number", item.autoMergeData.PRNumber),
			)

		case autoMergeOutcomeCINotGreen:
			item.pending.PendingRetryAt = now.Add(item.pollInterval)
			requeueReaction(state, item.key, item.pending, waitPollInterval)
			item.entryLog.Debug("auto_merge deferred: CI not green",
				slog.String("conclusion", res.ciConclusion),
				slog.Int("pr_number", item.autoMergeData.PRNumber),
			)

		case autoMergeOutcomeMissingHeadSHA:
			item.pending.PendingRetryAt = now.Add(item.pollInterval)
			requeueReaction(state, item.key, item.pending, waitBackoff)
			item.entryLog.Debug("auto_merge deferred: missing head sha",
				slog.Int("pr_number", item.autoMergeData.PRNumber),
			)

		case autoMergeOutcomeClickProofsErr:
			delay := applyAutoMergeBackoff(state, item.key, item.pending, now, item.pollInterval)
			item.entryLog.Warn("auto_merge click-proofs read failed",
				slog.Any("error", res.err),
				slog.Int("pending_attempts", item.pending.PendingAttempts),
				slog.Int64("retry_after_ms", int64(delay/time.Millisecond)),
			)
			metrics.IncAutoMergeReactions(outcomeError)

		case autoMergeOutcomeClickProofsMissing:
			item.pending.PendingRetryAt = now.Add(item.pollInterval)
			requeueReaction(state, item.key, item.pending, waitPollInterval)
			if res.missingRecord == ClickProofsMarker {
				askForClickProofs(state, params, item.pending, item.autoMergeData.PRNumber, res.mergeStatus.HeadSHA, item.entryLog, ctx)
			}
			item.entryLog.Debug("auto_merge deferred: a record is missing at the head",
				slog.Int("pr_number", item.autoMergeData.PRNumber),
				slog.String("head_sha", res.mergeStatus.HeadSHA),
				slog.String("record", res.missingRecord),
			)

		case autoMergeOutcomeHandoffDeferred:
			if open := openHandoffParts(state, item.issueID); len(open) > 0 && !item.pending.escalationStands() {
				item.pending.PendingRetryAt = now.Add(item.pollInterval)
				requeueReaction(state, item.key, item.pending, waitHandoffParts)
				item.entryLog.Debug("auto_merge deferred: a hand-off part is open",
					slog.Int("pr_number", item.autoMergeData.PRNumber),
					slog.String("handoff_part", open[0].ID),
					slog.Int("open_parts", len(open)),
				)
			} else {
				item.pending.PendingRetryAt = time.Time{}
				requeueReaction(state, item.key, item.pending, "")
			}

		case autoMergeOutcomeBudgetExhausted:
			turnCount := state.ReactionAttempts[rkey]
			spent := params.AutoMergeConfig.MaxRetries > 0 && turnCount >= params.AutoMergeConfig.MaxRetries
			endLiftedBudgetEscalation(ctx, params.Store, item.pending, spent, item.entryLog)
			if spent && !item.pending.escalationStands() {
				delete(state.PendingReactions, item.key)
				escalateAutoMergeFailure(state, params, item.pending, turnCount, EscalationTriggerBudget, "", item.autoMergeData, now, item.pollInterval, item.entryLog, ctx, metrics)
			} else {
				item.pending.PendingRetryAt = time.Time{}
				requeueReaction(state, item.key, item.pending, "")
			}
		}

		notify()
		return false, async && (mergedRead || hasDueAutoMergeWork(state, now))
	}

	// Re-check loop-owned gates before issuing the irreversible MergePR
	// call, since state may have changed while off-loop reads ran.
	if state.AutoMergePreflightFailed && !item.pending.escalationStands() {
		delete(state.AutoMergeInFlight, item.issueID)
		delete(state.PendingReactions, item.key)
		item.entryLog.Warn("auto_merge skipped: preflight failed",
			slog.Int("pr_number", item.autoMergeData.PRNumber),
		)
		notify()
		return false, async && hasDueAutoMergeWork(state, now)
	}
	if item.pending.escalationStands() {
		delete(state.AutoMergeInFlight, item.issueID)
		item.pending.PendingRetryAt = now.Add(item.pollInterval)
		requeueReaction(state, item.key, item.pending, waitPollInterval)
		notify()
		return false, async && hasDueAutoMergeWork(state, now)
	}
	if open := openHandoffParts(state, item.issueID); len(open) > 0 {
		delete(state.AutoMergeInFlight, item.issueID)
		item.pending.PendingRetryAt = now.Add(item.pollInterval)
		requeueReaction(state, item.key, item.pending, waitHandoffParts)
		item.entryLog.Debug("auto_merge deferred: a hand-off part is open",
			slog.Int("pr_number", item.autoMergeData.PRNumber),
			slog.String("handoff_part", open[0].ID),
			slog.Int("open_parts", len(open)),
		)
		notify()
		return false, async && hasDueAutoMergeWork(state, now)
	}
	turnCount := state.ReactionAttempts[rkey]
	if params.AutoMergeConfig.MaxRetries > 0 && turnCount >= params.AutoMergeConfig.MaxRetries {
		delete(state.AutoMergeInFlight, item.issueID)
		delete(state.PendingReactions, item.key)
		escalateAutoMergeFailure(state, params, item.pending, turnCount, EscalationTriggerBudget, "", item.autoMergeData, now, item.pollInterval, item.entryLog, ctx, metrics)
		notify()
		return false, async && hasDueAutoMergeWork(state, now)
	}

	if err := params.Store.UpsertReactionFingerprint(ctx, item.issueID, ReactionKindAutoMerge, res.fingerprint); err != nil {
		item.entryLog.Warn("failed to upsert auto_merge reaction fingerprint",
			slog.Any("error", err),
		)
	}
	storedFP, dispatched, fpErr := params.Store.GetReactionFingerprint(ctx, item.issueID, ReactionKindAutoMerge)
	if fpErr == nil && storedFP == res.fingerprint && dispatched {
		delete(state.AutoMergeInFlight, item.issueID)
		item.pending.PendingRetryAt = now.Add(item.pollInterval)
		requeueReaction(state, item.key, item.pending, waitPollInterval)
		item.entryLog.Debug("auto_merge already attempted for this fingerprint",
			slog.Int("pr_number", item.autoMergeData.PRNumber),
		)
		notify()
		return false, async && hasDueAutoMergeWork(state, now)
	}

	return true, false
}

// applyAutoMergeCallResult applies the result of SCMAdapter.MergePR back
// on the event loop, clears state.AutoMergeInFlight[item.issueID], and
// reports whether the caller should wake the loop for a follow-up tick.
func applyAutoMergeCallResult(
	ctx context.Context,
	state *State,
	params ReconcileParams,
	item autoMergeWorkItem,
	res autoMergePreconditionResult,
	mergeResult domain.MergeResult,
	mergeErr error,
	metrics domain.Metrics,
	async bool,
) (wake bool) {
	delete(state.AutoMergeInFlight, item.issueID)

	now := autoMergeNow(params.NowFunc)
	rkey := ReactionKey(item.issueID, ReactionKindAutoMerge)
	stillPending := state.PendingReactions[item.key] == item.pending

	notify := func() {
		if async && params.OnAutoMergeApplied != nil {
			params.OnAutoMergeApplied()
		}
	}

	if mergeErr != nil {
		// If the pending entry was already removed or replaced while
		// MergePR was in flight, do not mutate attempt counters,
		// re-insert a stale entry, or delete a replacement entry.
		if !stillPending {
			item.entryLog.Debug("auto_merge entry removed while merge was in flight, discarding error",
				slog.Int("pr_number", item.autoMergeData.PRNumber),
				slog.Any("error", mergeErr),
			)
			notify()
			return async && hasDueAutoMergeWork(state, now)
		}

		state.ReactionAttempts[rkey]++
		recordReactionActivity(ctx, params.Store, item.issueID, item.pending.StageLineage,
			persistence.ReactionActivityAction, []string{ReactionKindAutoMerge}, now, item.entryLog)
		delete(state.PendingReactions, item.key)

		merged := handleMergeError(state, params, item.key, item.pending, item.autoMergeData, res.fingerprint, mergeErr, now, item.pollInterval, item.entryLog, ctx, metrics)
		if merged && async {
			nudgeMergeCompletion(state, item.issueID, now)
		}
		notify()
		return async && (merged || hasDueAutoMergeWork(state, now))
	}

	if stillPending {
		state.ReactionAttempts[rkey]++
		recordReactionActivity(ctx, params.Store, item.issueID, item.pending.StageLineage,
			persistence.ReactionActivityAction, []string{ReactionKindAutoMerge}, now, item.entryLog)
	}

	// MarkReactionDispatched runs only on a successful merge so the
	// fingerprint dedup branch above does not short-circuit a retry
	// after a transient or transport-class failure. The duplicate
	// merge path inside handleMergeError marks the same fingerprint
	// dispatched before clearing it on idempotent success.
	if markErr := params.Store.MarkReactionDispatched(ctx, item.issueID, ReactionKindAutoMerge); markErr != nil {
		item.entryLog.Warn("failed to mark auto_merge dispatched",
			slog.Any("error", markErr),
		)
	}

	item.entryLog.Info("auto_merge merged PR",
		slog.Int("pr_number", item.autoMergeData.PRNumber),
		slog.String("strategy", string(params.AutoMergeConfig.Strategy)),
		slog.String("merge_sha", mergeResult.SHA),
	)
	metrics.IncAutoMergeReactions("merged")

	recordIssueOutcome(ctx, params.Store, mergedOutcome(item.issueID, ReactionKindAutoMerge, item.autoMergeData.PRNumber, item.autoMergeData.Owner, item.autoMergeData.Repo, now), item.entryLog)
	postAutoMergeSuccess(state, params, item.pending, item.autoMergeData, mergeResult, item.entryLog, ctx)
	if async {
		nudgeMergeCompletion(state, item.issueID, now)
	}
	notify()
	return async && (stillPending || hasDueAutoMergeWork(state, now))
}

// applyAutoMergePreflightRetryResult updates state.AutoMergePreflightFailed
// from the outcome of the one-shot preflight retry.
func applyAutoMergePreflightRetryResult(state *State, passed bool, retryErr error) {
	switch {
	case retryErr == nil && passed:
		state.AutoMergePreflightFailed = false
	default:
		// Auth-class scope failure and transport-class retry failure
		// both keep the sticky flag set. The verifier emitted the
		// appropriate ERROR or WARN log before returning; no further
		// re-scheduling occurs.
		state.AutoMergePreflightFailed = true
	}
}

// autoMergeNow returns the current UTC time from nowFunc or time.Now.
func autoMergeNow(nowFunc func() time.Time) time.Time {
	if nowFunc != nil {
		return nowFunc().UTC()
	}
	return time.Now().UTC()
}

// withAutoMergeTimeout returns a child context bounded by timeout when
// applyDefault is true or timeout > 0.
func withAutoMergeTimeout(ctx context.Context, timeout time.Duration, applyDefault bool) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		if !applyDefault {
			return ctx, func() {}
		}
		timeout = defaultAutoMergeOpTimeout
	}
	return context.WithTimeout(ctx, timeout)
}

// autoMergeSemaphore returns the bounded worker semaphore for async
// auto-merge reconciliation, lazily initializing state.autoMergeSem when
// params.AutoMergeSem is nil.
func autoMergeSemaphore(state *State, params ReconcileParams) chan struct{} {
	if params.AutoMergeSem != nil {
		return params.AutoMergeSem
	}
	if state.autoMergeSem == nil {
		limit := params.AutoMergeMaxWorkers
		if limit <= 0 {
			limit = defaultAutoMergeMaxWorkers
		}
		state.autoMergeSem = make(chan struct{}, limit)
	}
	return state.autoMergeSem
}

// tryAcquireAutoMergeSlot performs a non-blocking acquire on sem.
func tryAcquireAutoMergeSlot(sem chan struct{}) bool {
	select {
	case sem <- struct{}{}:
		return true
	default:
		return false
	}
}

// nudgeMergeCompletion brings the issue's pending merge-completion watch
// due so the follow-up refresh triggered after an asynchronous merge
// observes the merged pull request without waiting a full poll interval.
func nudgeMergeCompletion(state *State, issueID string, now time.Time) {
	mc, ok := state.PendingReactions[ReactionKey(issueID, ReactionKindMergeCompletion)]
	if ok && now.Before(mc.PendingRetryAt) {
		mc.PendingRetryAt = time.Time{}
	}
}

// hasDueAutoMergeWork reports whether any auto-merge work (preflight
// retry or a non-in-flight eligible entry) is immediately due on state.
func hasDueAutoMergeWork(state *State, now time.Time) bool {
	if !state.AutoMergePreflightRetryDueAt.IsZero() && !now.Before(state.AutoMergePreflightRetryDueAt) && !state.AutoMergePreflightInFlight {
		return true
	}
	for _, pending := range state.PendingReactions {
		if pending.Kind != ReactionKindAutoMerge {
			continue
		}
		if _, ok := pending.KindData.(*AutoMergeReactionData); !ok {
			continue
		}
		if _, inFlight := state.AutoMergeInFlight[pending.IssueID]; inFlight {
			continue
		}
		if state.AutoMergePreflightInFlight && !pending.escalationStands() {
			continue
		}
		if state.AutoMergePreflightFailed && !pending.escalationStands() {
			continue
		}
		if now.Before(pending.PendingRetryAt) {
			continue
		}
		if len(openHandoffParts(state, pending.IssueID)) > 0 && !pending.escalationStands() {
			continue
		}
		return true
	}
	return false
}

// hasNonEscalatedAutoMergeEntry reports whether state.PendingReactions
// contains any non-escalated auto-merge entry waiting to be dropped after
// a failed preflight retry.
func hasNonEscalatedAutoMergeEntry(state *State) bool {
	for _, pending := range state.PendingReactions {
		if pending.Kind == ReactionKindAutoMerge && !pending.escalationStands() {
			return true
		}
	}
	return false
}

// applyAutoMergeBackoff applies exponential-backoff delay and requeues the
// pending entry with the backoff reason on a transient failure.
// Returns the chosen delay so the caller can populate the structured
// log it emits at its own (stable, literal) message.
func applyAutoMergeBackoff(state *State, key string, pending *PendingReaction, now time.Time, pollInterval time.Duration) time.Duration {
	pending.PendingAttempts++
	delay := max(computeAutoMergePendingDelay(pending.PendingAttempts), pollInterval)
	pending.PendingRetryAt = now.Add(delay)
	requeueReaction(state, key, pending, waitBackoff)
	return delay
}

// computeAutoMergePendingDelay returns the backoff delay for a
// precondition recheck at the given attempt count. Attempt 0 returns
// zero (immediate). Each subsequent attempt returns
// autoMergePendingBackoffBase * 2^attempts, capped at
// autoMergePendingBackoffCap.
func computeAutoMergePendingDelay(attempts int) time.Duration {
	if attempts <= 0 {
		return 0
	}
	shift := uint(attempts)
	if shift > 30 {
		return autoMergePendingBackoffCap
	}
	delay := autoMergePendingBackoffBase * (1 << shift)
	if delay > autoMergePendingBackoffCap || delay < 0 {
		return autoMergePendingBackoffCap
	}
	return delay
}

// buildAutoMergeFingerprint computes the SHA-256 hex digest of
// headSHA + "\n" + reviewDecision. Empty headSHA returns the empty
// string; the caller treats that as "do not merge".
func buildAutoMergeFingerprint(headSHA string, decision domain.ReviewDecision) string {
	if headSHA == "" {
		return ""
	}
	input := headSHA + "\n" + string(decision)
	h := sha256.Sum256([]byte(input))
	return fmt.Sprintf("%x", h)
}

// postAutoMergeSuccess runs the after-merge cleanup: removes the
// pending entry, posts a tracker comment, deletes the source branch
// when configured, and clears the merge-kind fingerprint. Only the
// merge-kind state for this issue is touched; CI and review entries
// for the same issue are preserved.
func postAutoMergeSuccess(state *State, params ReconcileParams, pending *PendingReaction, autoMergeData *AutoMergeReactionData, mergeResult domain.MergeResult, log *slog.Logger, ctx context.Context) {
	rkey := ReactionKey(pending.IssueID, ReactionKindAutoMerge)
	if cur, exists := state.PendingReactions[rkey]; !exists || cur == pending {
		delete(state.PendingReactions, rkey)
		delete(state.ClickProofsAsked, pending.IssueID)
	}

	if params.AutoMergeConfig.DeleteBranch {
		owner := autoMergeData.Owner
		repo := autoMergeData.Repo
		branch := autoMergeData.Branch
		adapter := params.SCMAdapter
		branchLog := log

		state.TrackerOpsWg.Go(func() {
			dctx, cancel := context.WithTimeout(
				context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()

			if err := adapter.DeleteBranch(dctx, owner, repo, branch); err != nil {
				var scmErr *domain.SCMError
				if errors.As(err, &scmErr) && scmErr.Kind == domain.ErrSCMNotFound {
					branchLog.Debug("auto_merge branch already deleted",
						slog.String("branch", branch),
					)
					return
				}
				branchLog.Warn("auto_merge branch delete failed",
					slog.String("branch", branch),
					slog.Any("error", err),
				)
			}
		})
	}

	delivery := params.Router.Route(reactionNotification(domain.EventAutoMergeMerged, pending, domain.AutoMergedFacts{
		Owner:    autoMergeData.Owner,
		Repo:     autoMergeData.Repo,
		PRNumber: autoMergeData.PRNumber,
		Strategy: params.AutoMergeConfig.Strategy,
		SHA:      mergeResult.SHA,
	}))
	commentLog := log
	deliverDetached(ctx, &state.TrackerOpsWg, delivery, log, func(received bool, err error) {
		if received && err != nil {
			commentLog.Warn("auto_merge tracker comment failed",
				slog.Any("error", err),
			)
		}
	})

	if err := params.Store.DeleteReactionFingerprint(ctx, pending.IssueID, ReactionKindAutoMerge); err != nil {
		log.Warn("auto_merge fingerprint delete failed",
			slog.Any("error", err),
		)
	}
}

// handleMergeError routes a failing MergePR call to the disposition
// documented in the auto-merge error model: idempotent-on-duplicate
// merge as success, transport and API errors back off, auth and
// payload errors escalate immediately, conflict otherwise re-enqueues
// at poll interval. Reports true when the error was treated as an
// already-merged idempotent success.
func handleMergeError(state *State, params ReconcileParams, key string, pending *PendingReaction, autoMergeData *AutoMergeReactionData, fingerprint string, err error, now time.Time, pollInterval time.Duration, log *slog.Logger, ctx context.Context, metrics domain.Metrics) bool {
	var scmErr *domain.SCMError
	if !errors.As(err, &scmErr) {
		delay := applyAutoMergeBackoff(state, key, pending, now, pollInterval)
		log.Error("auto_merge unexpected error",
			slog.Any("error", err),
			slog.Int("pending_attempts", pending.PendingAttempts),
			slog.Int64("retry_after_ms", int64(delay/time.Millisecond)),
		)
		metrics.IncAutoMergeReactions(outcomeError)
		return false
	}

	switch scmErr.Kind {
	case domain.ErrSCMConflict:
		lower := strings.ToLower(scmErr.Message)
		if strings.Contains(lower, "already merged") {
			recordIssueOutcome(ctx, params.Store, mergedOutcome(pending.IssueID, ReactionKindAutoMerge, autoMergeData.PRNumber, autoMergeData.Owner, autoMergeData.Repo, now), log)
			log.Info("auto_merge pr already merged, treating as success",
				slog.Int("pr_number", autoMergeData.PRNumber),
			)
			metrics.IncAutoMergeReactions("merged")
			if markErr := params.Store.MarkReactionDispatched(ctx, pending.IssueID, ReactionKindAutoMerge); markErr != nil {
				log.Warn("failed to mark auto_merge dispatched",
					slog.Any("error", markErr),
				)
			}
			postAutoMergeSuccess(state, params, pending, autoMergeData, domain.MergeResult{}, log, ctx)
			return true
		}
		pending.PendingRetryAt = now.Add(pollInterval)
		requeueReaction(state, key, pending, waitPollInterval)
		log.Warn("auto_merge conflict, retrying after poll interval",
			slog.Any("error", scmErr),
			slog.Int("pr_number", autoMergeData.PRNumber),
		)
		metrics.IncAutoMergeReactions(outcomeError)
		return false

	case domain.ErrSCMAuth:
		if _, already := state.AutoMergeAuthLogged[pending.IssueID]; !already {
			log.Error("auto_merge runtime auth failure: token revoked or scope removed",
				slog.Any("error", scmErr),
				slog.Int("pr_number", autoMergeData.PRNumber),
				slog.String("docs_url", autoMergeDocsURL),
			)
			state.AutoMergeAuthLogged[pending.IssueID] = struct{}{}
		}
		escalateAutoMergeFailure(state, params, pending, state.ReactionAttempts[ReactionKey(pending.IssueID, ReactionKindAutoMerge)], EscalationTriggerRefused, fingerprint, autoMergeData, now, pollInterval, log, ctx, metrics)
		return false

	case domain.ErrSCMPayload:
		log.Error("auto_merge payload error, escalating",
			slog.Any("error", scmErr),
			slog.Int("pr_number", autoMergeData.PRNumber),
		)
		escalateAutoMergeFailure(state, params, pending, state.ReactionAttempts[ReactionKey(pending.IssueID, ReactionKindAutoMerge)], EscalationTriggerRefused, fingerprint, autoMergeData, now, pollInterval, log, ctx, metrics)
		return false

	case domain.ErrSCMTransport, domain.ErrSCMAPI:
		delay := applyAutoMergeBackoff(state, key, pending, now, pollInterval)
		log.Warn("auto_merge transient failure, retrying with backoff",
			slog.Any("error", scmErr),
			slog.Int("pending_attempts", pending.PendingAttempts),
			slog.Int64("retry_after_ms", int64(delay/time.Millisecond)),
		)
		metrics.IncAutoMergeReactions(outcomeError)
		return false

	default:
		delay := applyAutoMergeBackoff(state, key, pending, now, pollInterval)
		log.Warn("auto_merge unexpected scm error kind, retrying",
			slog.String("kind", string(scmErr.Kind)),
			slog.Any("error", scmErr),
			slog.Int("pending_attempts", pending.PendingAttempts),
			slog.Int64("retry_after_ms", int64(delay/time.Millisecond)),
		)
		metrics.IncAutoMergeReactions(outcomeError)
		return false
	}
}

// escalateAutoMergeFailure begins the escalation on the subject (the merge
// fingerprint of the call the forge refused, empty for the count check) and
// applies the configured escalation action (label, comment, or none) unless
// that subject was escalated before. It clears the fingerprint. The entry
// and its counter stay, and the entry re-enqueues at the poll interval,
// until the escalation ends. MUST NOT touch state.Claimed or any other
// reaction kind's entries.
func escalateAutoMergeFailure(
	state *State,
	params ReconcileParams,
	pending *PendingReaction,
	turnCount int,
	trigger ReactionEscalationTrigger,
	subject string,
	autoMergeData *AutoMergeReactionData,
	now time.Time,
	pollInterval time.Duration,
	log *slog.Logger,
	ctx context.Context,
	metrics domain.Metrics,
) {
	if beginEscalation(ctx, state, params.Store, pending, trigger, subject, now, log) {
		applyAutoMergeEscalation(state, params, pending, turnCount, autoMergeData, log, ctx, metrics)
	}

	if err := params.Store.DeleteReactionFingerprint(ctx, pending.IssueID, ReactionKindAutoMerge); err != nil {
		log.Warn("auto_merge fingerprint delete failed during escalation",
			slog.Any("error", err),
		)
	}

	pending.PendingRetryAt = now.Add(pollInterval)
	requeueReaction(state, ReactionKey(pending.IssueID, ReactionKindAutoMerge), pending, waitPollInterval)
}

// applyAutoMergeEscalation applies the configured escalation action of the
// auto-merge reaction: the event, and the label when so configured.
func applyAutoMergeEscalation(
	state *State,
	params ReconcileParams,
	pending *PendingReaction,
	turnCount int,
	autoMergeData *AutoMergeReactionData,
	log *slog.Logger,
	ctx context.Context,
	metrics domain.Metrics,
) {
	log.Warn("auto_merge attempts exhausted, escalating",
		slog.Int("turn_count", turnCount),
		slog.Int("max_retries", params.AutoMergeConfig.MaxRetries),
		slog.Int("pr_number", autoMergeData.PRNumber),
	)

	delivery := params.Router.Route(reactionNotification(domain.EventEscalationAutoMerge, pending, domain.AutoMergeEscalationFacts{
		PRNumber: autoMergeData.PRNumber,
		Turns:    turnCount,
	}))

	if params.AutoMergeConfig.Escalation == "label" {
		label := params.AutoMergeConfig.EscalationLabel
		if label == "" {
			label = "needs-human"
		}
		if params.TrackerAdapter != nil {
			issueID := pending.IssueID
			tracker := params.TrackerAdapter
			escalLog := log

			state.TrackerOpsWg.Go(func() {
				dctx, cancel := context.WithTimeout(
					context.WithoutCancel(ctx), 30*time.Second)
				defer cancel()

				if err := tracker.AddLabel(dctx, issueID, label); err != nil {
					escalLog.Warn("auto_merge escalation label failed",
						slog.Any("error", err),
					)
				}
			})
		}
	}
	publishEscalation(ctx, &state.TrackerOpsWg, delivery, log, nil, func(err error) {
		log.Warn("auto_merge escalation comment failed", slog.Any("error", err))
	})

	metrics.IncAutoMergeReactions("escalated")
}
