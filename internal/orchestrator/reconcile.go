package orchestrator

import (
	"context"
	"log/slog"
	"path/filepath"
	"strings"
	"time"

	"github.com/sortie-ai/sortie/internal/config"
	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/environment"
	"github.com/sortie-ai/sortie/internal/logging"
	"github.com/sortie-ai/sortie/internal/notify/route"
	"github.com/sortie-ai/sortie/internal/persistence"
	"github.com/sortie-ai/sortie/internal/workspace"
)

// ReconcileStore is the persistence interface required by
// [ReconcileRunningIssues]. Satisfied by [persistence.Store] in production
// and by test doubles in unit tests.
type ReconcileStore interface {
	SaveRetryEntry(ctx context.Context, entry persistence.RetryEntry) error
	DeleteRetryEntry(ctx context.Context, issueID string) error
	AppendRunHistory(ctx context.Context, run persistence.RunHistory) (persistence.RunHistory, error)
	UpsertReactionFingerprint(ctx context.Context, issueID, kind, fingerprint string) error
	GetReactionFingerprint(ctx context.Context, issueID, kind string) (fingerprint string, dispatched bool, err error)
	GetReactionDispatches(ctx context.Context, issueID, kind string) (fingerprint string, dispatches int, err error)
	MarkReactionDispatched(ctx context.Context, issueID, kind string) error
	DeleteReactionFingerprint(ctx context.Context, issueID, kind string) error
	AddReactionHandedOffComments(ctx context.Context, issueID, kind string, commentIDs []string) error
	ListReactionHandedOffComments(ctx context.Context, issueID, kind string) ([]string, error)
	UpsertReactionObservation(
		ctx context.Context,
		issueID, kind, fingerprint string,
		observedAt time.Time,
	) (persistence.ReactionObservation, error)
	MarkReactionObservationDispatched(ctx context.Context, issueID, kind, fingerprint string) error
	CountWorkerRunsCompletedSince(ctx context.Context, issueID string, since time.Time) (int, error)
	DeleteStageHop(ctx context.Context, issueID string) error
	RecordIssueOutcome(ctx context.Context, outcome persistence.IssueOutcome) error
	GetReactionEscalation(ctx context.Context, issueID, kind string) (persistence.ReactionEscalation, bool, error)
	SaveReactionEscalation(ctx context.Context, rec persistence.ReactionEscalation) error
	EndReactionEscalation(ctx context.Context, issueID, kind string) error
	DeleteReactionEscalations(ctx context.Context, issueID string) error
	RecordReactionActivity(ctx context.Context, records []persistence.ReactionActivity) error
	RecordReactionTriageOutcome(ctx context.Context, outcome persistence.ReactionTriageOutcome) error
	LatestReactionTriageDisposition(ctx context.Context, issueID, kind, fingerprint string) (disposition string, found bool, err error)
}

var _ ReconcileStore = (*persistence.Store)(nil)

// ReconcileParams holds the dependencies for [ReconcileRunningIssues] that
// are not part of the core [State]. This separates pure state mutation from
// I/O side effects (tracker API, SQLite persistence).
type ReconcileParams struct {
	// ReviewGate, when non-nil, decides whether auto-merge may merge the
	// pull request of a pending entry. Plan control sets it. Nil lets
	// auto-merge merge as without plan control.
	ReviewGate ReviewGateFunc

	// OperatorComments, when non-nil, reads the operator's conversation
	// comments on the pull request of a review entry whose story takes
	// them as review feedback. Plan control sets it for a forge that can
	// read them.
	OperatorComments OperatorCommentsFunc

	// ClickProofs, when non-nil, holds auto-merge of a ui story until its
	// pull request records the click-proofs on its preview. Plan control
	// sets it.
	ClickProofs ClickProofsFunc

	// TrackerAdapter fetches current issue states for running issues.
	TrackerAdapter domain.TrackerAdapter

	// Router selects the destinations of the events the reaction
	// escalations publish. Nil routes nothing.
	Router *route.Router

	// ActiveStates is the current list of configured active issue states.
	ActiveStates []string

	// TerminalStates is the current list of configured terminal issue states.
	TerminalStates []string

	// HandoffState is treated as a keep-running state only for running
	// reaction continuations of any known reaction kind. Does not
	// affect fresh dispatch eligibility in ShouldDispatch.
	HandoffState string

	// StallTimeoutMS is the configured stall detection threshold.
	// If <= 0, stall detection is skipped entirely.
	StallTimeoutMS int

	// ToolCallTimeoutMS is the stall threshold of a run inside a tool call
	// whose worker shows it alive (State.WorkerLive). It applies only when
	// longer than StallTimeoutMS.
	ToolCallTimeoutMS int

	// MaxRetryBackoffMS is the configured cap for exponential backoff
	// delay (from config.Agent.MaxRetryBackoffMS). Used when scheduling
	// stall-detection retries.
	MaxRetryBackoffMS int

	// Store is the SQLite persistence layer for retry entry operations.
	Store ReconcileStore

	// OnRetryFire is the callback invoked when a stall-detection retry
	// timer expires. Routes back into the event loop.
	OnRetryFire func(issueID string)

	// NowFunc returns the current UTC time. Injected for testability.
	// If nil, time.Now().UTC() is used.
	NowFunc func() time.Time

	// Ctx is the context for tracker API calls and persistence operations.
	Ctx context.Context

	// Logger is the structured logger with orchestrator context.
	Logger *slog.Logger

	// Metrics records instrumentation counters for reconciliation events.
	// If nil, defaults to [domain.NoopMetrics].
	Metrics domain.Metrics

	// CIProvider is the CI status provider. When non-nil, the reconcile
	// loop polls CI status for issues in state.PendingReactions.
	CIProvider domain.CIStatusProvider

	// CIFeedback holds CI feedback tuning (max retries, escalation mode).
	// Only read when CIProvider is non-nil.
	CIFeedback config.CIFeedbackConfig

	// CIWatchWindow bounds the age of a CI PendingReaction entry, measured
	// from the last recorded head and falling back to the entry's
	// creation time before any head is recorded. Zero or negative
	// disables the bound. Supplied from reactions.ci_failure.watch_window_ms.
	CIWatchWindow time.Duration

	// SCMAdapter provides review comment fetching. When non-nil, the
	// reconcile loop polls review comments for issues with PR metadata.
	SCMAdapter domain.SCMAdapter

	// ReviewConfig holds review reaction configuration. Only read when
	// SCMAdapter is non-nil.
	ReviewConfig ReviewReactionConfig

	// ReviewPendingTTL bounds the age of a review PendingReaction entry,
	// measured from the entry's creation, except while its latest check
	// awaits approval. Zero or negative disables the bound. Supplied from
	// reactions.review_comments.watch_window_ms.
	ReviewPendingTTL time.Duration

	// AutoMergeConfig holds auto-merge reaction configuration. Only
	// read when AutoMergeReactionConfigured is true.
	AutoMergeConfig AutoMergeReactionConfig

	// AutoMergePendingTTL bounds the age of an auto-merge PendingReaction
	// entry, measured from the entry's creation. Zero or negative
	// disables the bound. Supplied from reactions.auto_merge.watch_window_ms.
	AutoMergePendingTTL time.Duration

	// AutoMergeReactionConfigured marks whether the auto-merge feature
	// is active for the current process. Reconcile, enqueue, and
	// recovery paths gate on this flag.
	AutoMergeReactionConfigured bool

	// AutoMergeRunOnLoop, when non-nil, executes blocking auto-merge I/O
	// off the event loop in bounded background goroutines tracked by
	// state.TrackerOpsWg and applies state transitions back on the event
	// loop through this callback. When nil, reconcileAutoMerge runs
	// inline on the caller's goroutine.
	AutoMergeRunOnLoop func(ctx context.Context, apply func(loopCtx context.Context)) loopOutcome

	// AutoMergeSem bounds concurrent asynchronous auto-merge workers when
	// AutoMergeRunOnLoop is non-nil. When nil, a semaphore bounded by
	// AutoMergeMaxWorkers (or defaultAutoMergeMaxWorkers) is lazily
	// initialized on State.
	AutoMergeSem chan struct{}

	// AutoMergeMaxWorkers configures the worker concurrency cap when
	// AutoMergeRunOnLoop is non-nil and AutoMergeSem is nil. Values <= 0
	// default to defaultAutoMergeMaxWorkers.
	AutoMergeMaxWorkers int

	// AutoMergeOpTimeout bounds each blocking network, SCM, review-gate,
	// click-proofs, or merge operation performed by an asynchronous
	// auto-merge worker. Values <= 0 default to defaultAutoMergeOpTimeout.
	AutoMergeOpTimeout time.Duration

	// OnAutoMergeWake, when non-nil, is called after an asynchronous
	// auto-merge worker releases its slot and either completed a merge
	// (for merge_completion follow-up) or left eligible due auto-merge
	// work waiting on a worker slot or preflight retry.
	OnAutoMergeWake func()

	// OnAutoMergeApplied, when non-nil, is called on the event loop after
	// an asynchronous auto-merge worker applies a state update.
	OnAutoMergeApplied func()

	// BotReviewConfig holds bot-review reaction configuration. Only read
	// when BotReviewConfigured is true.
	BotReviewConfig BotReviewReactionConfig

	// BotReviewPendingTTL bounds the age of a bot-review PendingReaction
	// entry, measured from the entry's creation. Zero or negative
	// disables the bound. Supplied from reactions.bot_review.watch_window_ms.
	BotReviewPendingTTL time.Duration

	// BotReviewConfigured marks whether the bot-review feature is active
	// for the current process. The reconcile pass gates on this flag
	// independently of SCMAdapter presence, since a single SCM adapter
	// may be shared with the review and auto-merge kinds.
	BotReviewConfigured bool

	// MergeConflictConfig holds merge-conflict reaction configuration.
	// Only read when MergeConflictReactionConfigured is true.
	MergeConflictConfig MergeConflictReactionConfig

	// MergeConflictPendingTTL bounds the age of a merge-conflict
	// PendingReaction entry, measured from the entry's creation. Zero or
	// negative disables the bound. Supplied from
	// reactions.merge_conflicts.watch_window_ms.
	MergeConflictPendingTTL time.Duration

	// MergeConflictReactionConfigured marks whether the merge-conflict
	// feature is active for the current process. Reconcile, enqueue, and
	// recovery paths gate on this flag.
	MergeConflictReactionConfigured bool

	// LabelReviewConfig holds label-review reaction configuration. Only
	// read when LabelReviewReactionConfigured is true. Unlike every
	// sibling kind there is no accompanying LabelReviewPendingTTL: a human
	// label gesture stays actionable regardless of age, so the label-review
	// pending entry has no drop-on-age branch.
	LabelReviewConfig LabelReviewReactionConfig

	// LabelReviewReactionConfigured marks whether the label-review feature
	// is active for the current process. Reconcile, enqueue, and recovery
	// paths gate on this flag.
	LabelReviewReactionConfigured bool

	// LabelFixConfig holds label-fix reaction configuration. Only read
	// when LabelFixReactionConfigured is true. Like label-review and unlike
	// every sibling kind there is no accompanying LabelFixPendingTTL: a
	// human label gesture stays actionable regardless of age, so the
	// label-fix pending entry has no drop-on-age branch.
	LabelFixConfig LabelFixReactionConfig

	// LabelFixReactionConfigured marks whether the label-fix feature is
	// active for the current process. Reconcile, enqueue, and recovery
	// paths gate on this flag.
	LabelFixReactionConfigured bool

	// MergeCompletionConfig holds merge-completion reaction
	// configuration. Only read when MergeCompletionReactionConfigured
	// is true. Unlike every expiring sibling kind there is no
	// accompanying MergeCompletionPendingTTL: a pending entry carries no
	// general expiry, so a merge can wait on human review for days. Only
	// the post-merge missing-identifier condition is bounded, by a fixed
	// thirty-minute grace period.
	MergeCompletionConfig MergeCompletionReactionConfig

	// MergeCompletionReactionConfigured marks whether the
	// merge-completion feature is active for the current process.
	// Reconcile, enqueue, and recovery paths gate on this flag.
	MergeCompletionReactionConfigured bool

	// WorkspaceRoot is the configured workspace root, used to derive a
	// pending reaction's workspace path through [workspace.ComputePath].
	// Empty disables every triage command.
	WorkspaceRoot string

	// Environment is the execution environment of the current
	// configuration, which every triage command runs in. Nil runs them
	// on the host.
	Environment environment.Environment

	// CITriage is the frozen ci_failure triage configuration, copied
	// from the orchestrator's construction-time capture. The CI pass
	// reads this field and never CIFeedback.Triage, which the poll
	// tick refreshes from the reloaded configuration.
	CITriage config.ReactionTriageConfig

	// SkipReactions stops reconciliation after the stall, overdue-retry,
	// and tracker-state passes, so no reaction or label-command pass runs.
	SkipReactions bool

	// Phase, when set, is told the name of each pass as it starts, so the
	// event loop can say which pass holds it.
	Phase func(name string)
}

// ReconcileRunningIssues detects stalled workers and refreshes tracker
// state for all running issues. Intended to be called from the poll tick
// before dispatch; wiring into the event loop is done by the caller.
//
// Stall detection cancels workers that have exceeded the configured stall
// timeout and schedules exponential-backoff retries. Tracker state refresh
// queries the tracker for current issue states: terminal issues are marked
// for workspace cleanup, active issues get their in-memory snapshot updated,
// and non-active/non-terminal issues are cancelled without cleanup.
//
// Running entries are never removed by reconciliation. Cancelled workers
// exit asynchronously and are processed by [HandleWorkerExit].
func ReconcileRunningIssues(state *State, params ReconcileParams) {
	log := params.Logger
	if log == nil {
		log = slog.Default()
	}

	metrics := params.Metrics
	if metrics == nil {
		metrics = &domain.NoopMetrics{}
	}

	ctx := params.Ctx
	if ctx == nil {
		ctx = context.Background()
	}

	now := time.Now().UTC()
	if params.NowFunc != nil {
		now = params.NowFunc().UTC()
	}

	phase := params.Phase
	if phase == nil {
		phase = func(string) {}
	}

	// Re-arm retry entries whose timer event was dropped by the retry
	// timer channel's non-blocking send, so an undeliverable incumbent
	// cannot hold the retry slot for the process lifetime.
	phase("reconcile.overdue_retries")
	reconcileOverdueRetries(state, params, log, now)

	// Cancel stalled workers and schedule exponential-backoff retries.
	phase("reconcile.stalled")
	reconcileStalled(state, params, log, ctx, now, metrics)

	// Refresh issue states from the tracker and stop workers for
	// terminal or non-active issues.
	phase("reconcile.tracker_state")
	reconcileTrackerState(state, params, log, ctx, now, metrics)

	if params.SkipReactions {
		return
	}

	// Poll CI status for issues with pending CI checks.
	phase("reconcile.ci_status")
	reconcileCIStatus(state, params, log, ctx, metrics)

	// Poll review comments for issues with pending review reactions.
	phase("reconcile.review_comments")
	reconcileReviewComments(state, params, log, ctx, metrics)

	// Poll bot-authored review comments for issues with pending
	// bot-review reactions. Runs after the human review pass and before
	// auto-merge.
	phase("reconcile.bot_review")
	reconcileBotReviewComments(state, params, log, ctx, metrics)

	// Detect merge conflicts on managed open PRs. Runs before auto-merge
	// so a freshly observed conflict is acted on (a rebase continuation
	// scheduled) before auto-merge re-confirms its existing dirty
	// deferral on the same tick.
	phase("reconcile.merge_conflicts")
	reconcileMergeConflicts(state, params, log, ctx, metrics)

	// Poll auto-merge preconditions for issues with pending merge
	// reactions. Runs after the CI, review, bot-review, and
	// merge-conflict passes so those passes have updated their state
	// first. When AutoMergeRunOnLoop is set, blocking I/O executes
	// asynchronously off the event loop in bounded background workers.
	phase("reconcile.auto_merge")
	reconcileAutoMerge(state, params, log, ctx, metrics)

	// Detect review-label commands on managed PRs and dispatch read-only
	// review sessions. Ordering does not affect correctness: the pass is
	// fully cross-kind isolated. Placed last as the newest reaction added.
	phase("reconcile.label_review")
	reconcileLabelReviewCommands(state, params, log, ctx, metrics)

	// Detect fix-label commands on managed PRs and dispatch full read-write
	// fix sessions. Ordering does not affect correctness: the pass is fully
	// cross-kind isolated, mutating only label-fix state.
	phase("reconcile.label_fix")
	reconcileLabelFixCommands(state, params, log, ctx, metrics)

	// Observe the merge state of managed pull requests and transition
	// the linked issue to the configured terminal state exactly once.
	// Placed last so a merge the orchestrator performed earlier in the
	// same tick can be observed on this pass.
	phase("reconcile.merge_completion")
	reconcileMergeCompletion(state, params, log, ctx, metrics)
}

// overdueRetryGrace bounds how long a retry entry's DueAtMS may lag the
// current tick before [reconcileOverdueRetries] treats its timer event
// as dropped and re-arms the entry with a zero delay.
const overdueRetryGrace = 60 * time.Second

// reconcileOverdueRetries re-arms retry entries whose timer event was
// never delivered, so an undeliverable incumbent cannot hold the retry
// slot for the process lifetime. Entries whose timer was never armed,
// which are the startup reconstructions still awaiting activation, are
// skipped.
func reconcileOverdueRetries(state *State, params ReconcileParams, log *slog.Logger, now time.Time) {
	graceMS := overdueRetryGrace.Milliseconds()

	var overdueIDs []string
	for issueID, entry := range state.RetryAttempts {
		if entry.TimerHandle == nil {
			continue
		}
		if now.UnixMilli()-entry.DueAtMS > graceMS {
			overdueIDs = append(overdueIDs, issueID)
		}
	}

	for _, issueID := range overdueIDs {
		entry, ok := state.RetryAttempts[issueID]
		if !ok {
			continue
		}

		overdueMS := now.UnixMilli() - entry.DueAtMS
		pausedSinceMS := entry.pausedSinceMS
		dueBeforeRequestMS := entry.dueBeforeRequestMS
		entryLog := logging.WithIssue(log, issueID, entry.Identifier)

		CancelRetry(state, issueID)
		ScheduleRetry(state, ScheduleRetryParams{
			IssueID:             issueID,
			Identifier:          entry.Identifier,
			DisplayID:           entry.DisplayID,
			IssueIdentity:       entry.IssueIdentity,
			Attempt:             entry.Attempt,
			Error:               entry.Error,
			LastSSHHost:         entry.LastSSHHost,
			SessionID:           entry.SessionID,
			ContinuationContext: entry.ContinuationContext,
			JobProfile:          entry.JobProfile,
			ReactionKind:        entry.ReactionKind,
			Continuation:        entry.Continuation,
			AgentKind:           entry.AgentKind,
			ConfiguredModel:     entry.ConfiguredModel,
			RuleName:            entry.RuleName,
			StageLineage:        entry.StageLineage,
			RuleSettingsApplied: entry.RuleSettingsApplied,
			TemplateID:          entry.TemplateID,
			Logger:              entryLog,
			Trigger:             entry.Trigger,
			OriginTrigger:       entry.OriginTrigger,
			UsageLimitNotified:  entry.UsageLimitNotified,
			Failure:             entry.Failure,
		}, params.OnRetryFire)

		if rearmed, ok := state.RetryAttempts[issueID]; ok {
			rearmed.pausedSinceMS = pausedSinceMS
			rearmed.dueBeforeRequestMS = dueBeforeRequestMS
		}

		entryLog.Warn("overdue retry re-armed",
			slog.String("kind", entry.ReactionKind),
			slog.Int("attempt", entry.Attempt),
			slog.Int64("overdue_ms", overdueMS),
		)
	}
}

// reconcileStalled cancels running entries whose last activity exceeds the
// stall timeout and schedules an exponential-backoff retry for each. A run
// inside a tool call whose worker shows it alive is measured against the
// tool-call timeout instead.
func reconcileStalled(state *State, params ReconcileParams, log *slog.Logger, ctx context.Context, now time.Time, metrics domain.Metrics) {
	if params.StallTimeoutMS <= 0 {
		return
	}

	for issueID, entry := range state.Running {
		// A held run is silent because a person is working in it, and
		// one whose job waits for a worker has no agent yet.
		if !entry.HeldSince.IsZero() || entry.WorkerQueued {
			continue
		}

		entryLog := logging.WithIssue(log, issueID, entry.Identifier)

		timeoutMS, toolCallBound := stallTimeout(entry, params.StallTimeoutMS, params.ToolCallTimeoutMS,
			workerLive(state, issueID, now))
		elapsedMS := now.Sub(stallReference(entry)).Milliseconds()
		if elapsedMS <= int64(timeoutMS) {
			continue
		}

		attrs := []any{
			slog.Int64("elapsed_ms", elapsedMS),
			slog.Int("stall_timeout_ms", params.StallTimeoutMS),
		}
		if since, open := inToolCallSince(entry); open {
			attrs = append(attrs,
				slog.Int64("in_tool_call_ms", now.Sub(since).Milliseconds()),
				slog.Bool("tool_call_bound", toolCallBound),
			)
			if toolCallBound {
				attrs = append(attrs, slog.Int("tool_call_timeout_ms", timeoutMS))
			}
		}
		entryLog.Warn("stall detected, cancelling worker", attrs...)
		stallRunningEntry(ctx, state, issueID, entry, params, log, metrics, "")
	}
}

// stallRunningEntry cancels the run of a stalled entry and schedules its
// exponential-backoff retry, as stall detection does. A non-empty why is
// logged as the reason the run counts as stalled.
func stallRunningEntry(ctx context.Context, state *State, issueID string, entry *RunningEntry, params ReconcileParams, log *slog.Logger, metrics domain.Metrics, why string) {
	entryLog := logging.WithIssue(log, issueID, entry.Identifier)
	if why != "" {
		entryLog.Warn("run stalled, cancelling worker", slog.String("reason", why))
	}
	entry.cancelRun(errCancelStall)

	if incumbent := retrySlotIncumbent(state, issueID); incumbent != nil {
		logRetrySlotDeferral(entryLog, "stall", incumbent)
		return
	}

	nextAttempt := NextAttempt(entry.RetryAttempt)
	delayMS := computeBackoffDelay(nextAttempt, params.MaxRetryBackoffMS)

	ScheduleRetry(state, ScheduleRetryParams{
		IssueID:             issueID,
		Identifier:          entry.Identifier,
		DisplayID:           entry.Issue.DisplayID,
		IssueIdentity:       issueIdentityOf(entry.Issue),
		Attempt:             nextAttempt,
		DelayMS:             delayMS,
		Error:               StallCancelError,
		LastSSHHost:         entry.SSHHost,
		SessionID:           entry.SessionID,
		ContinuationContext: entry.ContinuationContext,
		JobProfile:          entry.JobProfile,
		ReactionKind:        entry.ReactionKind,
		Continuation:        entry.Continuation,
		AgentKind:           entry.AgentKind,
		ConfiguredModel:     entry.ConfiguredModel,
		RuleName:            entry.RuleName,
		StageLineage:        entry.StageLineage,
		RuleSettingsApplied: entry.RuleSettingsApplied,
		TemplateID:          entry.TemplateID,
		Logger:              entryLog,
		Trigger:             triggerStall,
	}, params.OnRetryFire)
	metrics.IncRetries(triggerStall)

	if retryEntry, ok := state.RetryAttempts[issueID]; ok {
		if isKnownReactionKind(retryEntry.ReactionKind) {
			if err := params.Store.DeleteRetryEntry(ctx, issueID); err != nil {
				entryLog.Error("failed to delete persisted reaction retry entry",
					slog.Any("error", err),
				)
			}
			return
		}

		pEntry := retryEntryRow(retryEntry)
		pEntry.SessionID = nil
		if err := params.Store.SaveRetryEntry(ctx, pEntry); err != nil {
			entryLog.Error("failed to persist stall retry entry",
				slog.Any("error", err),
			)
		}
	}
}

// trackerObservationIDs returns the deduplicated issue ids whose tracker
// state [reconcileTrackerState] must refresh: every id in state.Running,
// every issue id carried by an entry in state.PendingReactions, and every
// id holding a stage hop record.
//
// Returns an empty slice when all inputs are empty; callers must treat
// that as "make no tracker call".
func trackerObservationIDs(state *State) []string {
	seen := make(map[string]struct{}, len(state.Running)+len(state.PendingReactions)+len(state.StageHops))
	for id := range state.Running {
		seen[id] = struct{}{}
	}
	for _, entry := range state.PendingReactions {
		seen[entry.IssueID] = struct{}{}
	}
	for id := range state.StageHops {
		seen[id] = struct{}{}
	}

	ids := make([]string, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	return ids
}

// pendingReactionIdentifier returns the Identifier field of any
// state.PendingReactions entry whose IssueID equals issueID, or the empty
// string when none exists. Every pending entry for one issue carries the
// same identifier, so the first match found is sufficient.
func pendingReactionIdentifier(state *State, issueID string) string {
	for _, entry := range state.PendingReactions {
		if entry.IssueID == issueID {
			return entry.Identifier
		}
	}
	return ""
}

// issueReleaseCounts reports one [releaseIssueRuntimeState] call's
// outcome, so the caller can log a single record and suppress it when
// nothing was released.
type issueReleaseCounts struct {
	PendingReleased  int
	AttemptsReleased int
	ClaimReleased    bool
	RetryCancelled   bool
}

// retryEntryDeleter is the pair of store methods [releaseIssueRuntimeState]
// needs: the issue's persisted retry and its escalation records.
type retryEntryDeleter interface {
	DeleteRetryEntry(ctx context.Context, issueID string) error
	DeleteReactionEscalations(ctx context.Context, issueID string) error
}

// releaseIssueRuntimeState drops one issue's runtime reaction bookkeeping
// and its dispatch claim: every pending reaction entry, every reaction
// attempt counter, every cached handed-off and reported comment set, the
// pending retry, the escalation records, and the claim. The stored
// handed-off rows stay. It
// performs no tracker call, no source-control call, no reaction-fingerprint
// read or write, and no workspace removal.
//
// entryLog must already carry issue_id and issue_identifier, derived by
// the caller before this function deletes the entries that hold the
// identifier. Calling releaseIssueRuntimeState twice for the same issue
// is safe: the second call returns a zero-valued [issueReleaseCounts].
func releaseIssueRuntimeState(ctx context.Context, state *State, store retryEntryDeleter, issueID string, entryLog *slog.Logger) issueReleaseCounts {
	prefix := issueID + ":"

	var counts issueReleaseCounts
	for key, entry := range state.PendingReactions {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		// An entry that leaves without being re-inserted takes its
		// triage subprocess with it rather than orphaning it.
		cancelReactionTriage(entry)
		delete(state.PendingReactions, key)
		counts.PendingReleased++
	}
	for key := range state.ReactionAttempts {
		if strings.HasPrefix(key, prefix) {
			delete(state.ReactionAttempts, key)
			counts.AttemptsReleased++
		}
	}
	for key := range state.ReactionHandedOffComments {
		if strings.HasPrefix(key, prefix) {
			delete(state.ReactionHandedOffComments, key)
		}
	}
	for key := range state.ReactionReportedComments {
		if strings.HasPrefix(key, prefix) {
			delete(state.ReactionReportedComments, key)
		}
	}

	if _, exists := state.RetryAttempts[issueID]; exists {
		CancelRetry(state, issueID)
		counts.RetryCancelled = true
	}
	// Deleted unconditionally: a persisted row can outlive its in-memory
	// entry across a restart.
	if err := store.DeleteRetryEntry(ctx, issueID); err != nil {
		entryLog.Error("failed to delete retry entry from store",
			slog.Any("error", err),
		)
	}
	// Deleted unconditionally, like the retry row: a record can outlive its
	// entry across a restart.
	if err := store.DeleteReactionEscalations(ctx, issueID); err != nil {
		entryLog.Warn("failed to delete reaction escalation records",
			slog.Any("error", err),
		)
	}
	if _, exists := state.Claimed[issueID]; exists {
		delete(state.Claimed, issueID)
		counts.ClaimReleased = true
	}

	return counts
}

// reconcileTrackerState fetches current issue states for every running
// issue, every issue holding a pending reaction entry, and every issue
// holding a stage hop record, cancels workers whose issues are terminal or
// no longer active, and releases the runtime reaction bookkeeping of any
// issue the tracker reports terminal, whether or not that issue has a
// running worker. An issue the tracker reports outside the active states
// loses its stage hop record.
//
// An issue reported in no state (an empty state name) is acted on only at
// its second consecutive such reading, because a person's label edit can
// pass through zero state labels for a moment.
//
// An issue with no worker that the tracker reports outside the handoff
// state, and that holds a standing escalation, is not left untouched: a
// person's move has answered the escalation, and [endOutsideHandoff] ends it
// once a direct read confirms the reading.
func reconcileTrackerState(state *State, params ReconcileParams, log *slog.Logger, ctx context.Context, now time.Time, metrics domain.Metrics) {
	if params.TrackerAdapter == nil {
		return
	}

	ids := trackerObservationIDs(state)
	if len(ids) == 0 {
		return
	}

	readStartedAt := time.Now()
	refreshed, err := params.TrackerAdapter.FetchIssueStatesAndLabelsByIDs(ctx, ids)
	if err != nil {
		log.Warn("tracker state refresh failed, keeping workers running",
			slog.Any("error", err),
		)
		return
	}

	activeSet := stateSet(params.ActiveStates)
	terminalSet := stateSet(params.TerminalStates)

	for issueID, read := range refreshed {
		stateName := read.State
		entry := state.Running[issueID]
		hop := state.StageHops[issueID]

		hasNoState := stateName == ""
		if !hasNoState {
			clearNoStateObserved(entry, hop)
		}

		normalized := strings.ToLower(stateName)
		_, isTerminal := terminalSet[normalized]
		_, isActive := activeSet[normalized]

		if hop != nil {
			hopLog := logging.WithIssue(log, issueID, hop.Identifier)
			switch {
			case isTerminal:
				resetStageHop(ctx, state, params.Store, issueID, stageResetTerminal, hopLog)
			case hasNoState:
				if confirmNoState(&hop.NoStateObserved) {
					resetStageHop(ctx, state, params.Store, issueID, stageResetNotActive, hopLog)
				}
			case !isActive:
				resetStageHop(ctx, state, params.Store, issueID, stageResetNotActive, hopLog)
			}
		}

		if isTerminal {
			identifier := pendingReactionIdentifier(state, issueID)
			if entry != nil {
				identifier = entry.Identifier
			}
			entryLog := logging.WithIssue(log, issueID, identifier)

			if entry != nil && entry.PendingCleanup {
				continue
			}

			watch, _ := pendingMergeWatch(state, issueID)
			recordIssueOutcome(ctx, params.Store, releaseReadOutcome(ctx, params.SCMAdapter, watch, issueID, stateName, now, entryLog), entryLog)

			var counts issueReleaseCounts
			if entry != nil {
				entry.cancelRun(terminalCancelCause(stateName))
				endHoldRecorded(entry, time.Now().UTC(), metrics)
				counts = releaseIssueRuntimeState(ctx, state, params.Store, issueID, entryLog)
				entry.PendingCleanup = true
				entry.ObservedTerminalState = stateName
				metrics.IncReconciliationActions(actionCleanup)
				entryLog.Info("stopping worker for terminal issue",
					slog.String("state", stateName),
				)
			} else {
				counts = releaseIssueRuntimeState(ctx, state, params.Store, issueID, entryLog)
			}

			if counts.PendingReleased > 0 || counts.AttemptsReleased > 0 || counts.ClaimReleased || counts.RetryCancelled {
				entryLog.Info("released reaction state for terminal issue",
					slog.String("state", stateName),
					slog.Int("pending_released", counts.PendingReleased),
					slog.Int("attempts_released", counts.AttemptsReleased),
					slog.Bool("claim_released", counts.ClaimReleased),
					slog.Bool("retry_cancelled", counts.RetryCancelled),
				)
			}
			continue
		}

		endOutsideHandoff(ctx, state, params.Store, params.TrackerAdapter, issueID, stateName, params.HandoffState, params.TerminalStates, log)

		if entry == nil {
			continue
		}

		entryLog := logging.WithIssue(log, issueID, entry.Identifier)

		if hasNoState && !confirmNoState(&entry.NoStateObserved) {
			metrics.IncReconciliationActions(actionKeep)
			entryLog.Info("deferred stop for issue without a state label")
			continue
		}

		keepsRun := readKeepsRun(entry, stateName, params.ActiveStates, params.HandoffState)
		if keepsRun && isActive {
			recordIssueRead(entry, read, readStartedAt)
			metrics.IncReconciliationActions(actionKeep)
			entryLog.Debug("refreshed issue state",
				slog.String("state", stateName),
			)
			continue
		}

		if keepsRun {
			recordIssueRead(entry, read, readStartedAt)
			metrics.IncReconciliationActions(actionKeep)
			entryLog.Debug("keeping reaction worker running in handoff state",
				slog.String("state", stateName),
				slog.String("kind", entry.ReactionKind),
			)
			continue
		}

		// Non-active, non-terminal: cancel without workspace cleanup.
		entry.cancelRun(inactiveCancelCause(stateName))
		endHoldRecorded(entry, time.Now().UTC(), metrics)
		if incumbent := retrySlotIncumbent(state, issueID); incumbent != nil {
			// Skipping only one of CancelRetry or DeleteRetryEntry would
			// leave the in-memory entry and the persisted row disagreeing,
			// so both are skipped together to protect the incumbent.
			logRetrySlotDeferral(entryLog, "tracker-state", incumbent)
		} else {
			CancelRetry(state, issueID)
			if err := params.Store.DeleteRetryEntry(ctx, issueID); err != nil {
				entryLog.Error("failed to delete retry entry for non-active issue",
					slog.Any("error", err),
				)
			}
		}
		metrics.IncReconciliationActions(actionStop)
		entryLog.Info("stopping worker for non-active issue",
			slog.String("state", stateName),
		)
	}
}

// confirmNoState records a no-state reading in flag and reports whether
// the previous reading of the same record was also a no-state one. The
// first reading sets the flag and returns false.
func confirmNoState(flag *bool) bool {
	if *flag {
		return true
	}
	*flag = true
	return false
}

// clearNoStateObserved resets the no-state flags of the records an issue
// holds, after a reading in a state. Either record may be nil.
func clearNoStateObserved(entry *RunningEntry, hop *StageHopEntry) {
	if entry != nil {
		entry.NoStateObserved = false
	}
	if hop != nil {
		hop.NoStateObserved = false
	}
}

// sweepEveryNTicks is the number of poll ticks between workspace sweeps.
// Running this sweep every 60 ticks is frequent enough for eventual
// consistency while avoiding unbounded tracker API load from orphaned
// non-terminal workspaces.
const sweepEveryNTicks = 60

// SweepStore is the persistence interface required by [SweepWorkspaces].
type SweepStore interface {
	LatestRunCompletionByIdentifier(ctx context.Context, identifiers []string) (map[string]string, error)
}

// sweepSummary accumulates the per-pass outcome counts reported by
// [emitSweepSummary]. The nine counters after candidates partition the
// candidate set: candidates equals their sum on every pass.
type sweepSummary struct {
	candidates           int
	excludedRunning      int
	excludedRetry        int
	excludedReaction     int
	removedTerminal      int
	removedAge           int
	retainedInWindow     int
	retainedNoActivity   int
	retainedNotEvaluated int
	failed               int
	retentionDays        int
	agePass              string // "on", "off", or "unavailable"
	trackerRead          string // "ok" or "failed"
}

// emitSweepSummary logs the per-pass sweep outcome as a single Info
// record. It is called unconditionally at the end of every pass that
// produced a candidate set, including one that removed nothing.
func emitSweepSummary(log *slog.Logger, summary sweepSummary) {
	log.Info("sweep: pass complete",
		slog.Int("candidates", summary.candidates),
		slog.Int("excluded_running", summary.excludedRunning),
		slog.Int("excluded_retry", summary.excludedRetry),
		slog.Int("excluded_reaction", summary.excludedReaction),
		slog.Int("removed_terminal", summary.removedTerminal),
		slog.Int("removed_age", summary.removedAge),
		slog.Int("retained_in_window", summary.retainedInWindow),
		slog.Int("retained_no_activity", summary.retainedNoActivity),
		slog.Int("retained_not_evaluated", summary.retainedNotEvaluated),
		slog.Int("failed", summary.failed),
		slog.Int("retention_days", summary.retentionDays),
		slog.String("age_pass", summary.agePass),
		slog.String("tracker_read", summary.trackerRead),
	)
}

// activityAnchor returns the later of the two RFC3339 timestamps and
// whether either parsed.
//
// An unparseable or empty value contributes nothing. A workspace whose
// only timestamps are unparseable therefore has no anchor, the same
// outcome as having no timestamps at all.
func activityAnchor(completedAt, pushedAt string) (time.Time, bool) {
	var best time.Time
	found := false
	for _, value := range [2]string{completedAt, pushedAt} {
		if value == "" {
			continue
		}
		parsed, err := time.Parse(time.RFC3339, value)
		if err != nil {
			continue
		}
		parsed = parsed.UTC()
		if !found || parsed.After(best) {
			best = parsed
			found = true
		}
	}
	return best, found
}

// buildSweepExclusions returns the map of workspace key to the reason it
// is excluded from sweep candidacy: "running", "retry", or "reaction".
//
// Precedence is running, then retry, then reaction, so a key present in
// more than one source is reported exactly once and the sweep's outcome
// counters partition the candidate set.
func buildSweepExclusions(state *State, log *slog.Logger) map[string]string {
	out := make(map[string]string)

	for _, entry := range state.Running {
		key, err := workspace.SanitizeKey(entry.Identifier)
		if err != nil {
			log.Warn("sweep: failed to sanitize running identifier",
				slog.String("identifier", entry.Identifier),
				slog.Any("error", err),
			)
			continue
		}
		out[key] = "running"
	}

	for _, entry := range state.RetryAttempts {
		key, err := workspace.SanitizeKey(entry.Identifier)
		if err != nil {
			log.Warn("sweep: failed to sanitize retry identifier",
				slog.String("identifier", entry.Identifier),
				slog.Any("error", err),
			)
			continue
		}
		if _, exists := out[key]; !exists {
			out[key] = "retry"
		}
	}

	for _, entry := range state.PendingReactions {
		if !reactionKindPinsWorkspace(entry.Kind) {
			continue
		}
		key, err := workspace.SanitizeKey(entry.Identifier)
		if err != nil {
			log.Warn("sweep: failed to sanitize pending reaction identifier",
				slog.String("identifier", entry.Identifier),
				slog.Any("error", err),
			)
			continue
		}
		if _, exists := out[key]; !exists {
			out[key] = "reaction"
		}
	}

	return out
}

// runAgePass evaluates every key in ageKeys against params.RetentionDays
// and removes those whose latest recorded activity is older than that
// window. Each early return credits every key in ageKeys to
// summary.retainedNotEvaluated, so the pass never leaves a candidate
// unaccounted for in the outcome partition.
func runAgePass(params SweepWorkspacesParams, summary *sweepSummary, ageKeys []string, now time.Time, log *slog.Logger, metrics domain.Metrics) {
	if params.RetentionDays < config.WorkspaceRetentionMinDays {
		summary.retainedNotEvaluated += len(ageKeys)
		return
	}
	if params.Store == nil {
		summary.agePass = "unavailable"
		summary.retainedNotEvaluated += len(ageKeys)
		return
	}

	summary.agePass = "on"
	retentionCutoff := now.UTC().Add(-time.Duration(params.RetentionDays) * 24 * time.Hour)

	completions, err := params.Store.LatestRunCompletionByIdentifier(params.Ctx, ageKeys)
	if err != nil {
		log.Warn("sweep: failed to read run history activity",
			slog.Any("error", err),
		)
		summary.agePass = "unavailable"
		summary.retainedNotEvaluated += len(ageKeys)
		return
	}

	for _, key := range ageKeys {
		pathResult, pathErr := workspace.ComputePath(params.WorkspaceRoot, key)
		if pathErr != nil {
			log.Warn("sweep: failed to resolve workspace path",
				slog.String("workspace_key", key),
				slog.Any("error", pathErr),
			)
			summary.failed++
			continue
		}

		meta := params.SCMMetadata.Read(pathResult.Path, log)
		anchor, hasAnchor := activityAnchor(completions[key], meta.PushedAt)

		if !hasAnchor {
			summary.retainedNoActivity++
			continue
		}
		if !anchor.Before(retentionCutoff) {
			summary.retainedInWindow++
			continue
		}

		cleanupErr := workspace.Cleanup(params.Ctx, workspace.CleanupParams{
			Root:               params.WorkspaceRoot,
			Identifier:         key,
			IssueID:            key,
			BeforeRemove:       params.BeforeRemoveHook,
			HookTimeoutMS:      params.HookTimeoutMS,
			Logger:             log,
			Environment:        params.Environment,
			EnvironmentForKind: params.EnvironmentForKind,
		})
		if cleanupErr != nil {
			log.Warn("sweep: failed to remove expired workspace",
				slog.String("workspace_key", key),
				slog.Any("error", cleanupErr),
			)
			summary.failed++
			continue
		}

		log.Info("sweep: removed expired workspace",
			slog.String("workspace_key", key),
			slog.String("last_activity", anchor.Format(time.RFC3339)),
			slog.Int("age_days", int(now.UTC().Sub(anchor).Hours()/24)),
		)
		summary.removedAge++
		metrics.IncReconciliationActions(actionSweepExpired)
	}
}

// SweepWorkspacesParams holds the dependencies for [SweepWorkspaces]. All
// fields except Logger and Metrics are required; nil Logger defaults to
// [slog.Default] and nil Metrics defaults to [domain.NoopMetrics].
type SweepWorkspacesParams struct {
	WorkspaceRoot    string
	TrackerAdapter   domain.TrackerAdapter
	TerminalStates   []string
	BeforeRemoveHook string
	HookTimeoutMS    int

	// Environment is the execution environment of the current
	// configuration. Each removed workspace's before_remove hook runs in
	// it, and its environment is removed with it. Nil runs the hooks on
	// the host.
	Environment environment.Environment

	// EnvironmentForKind builds the environment of another kind, which
	// removes a workspace its record names that kind as the creator of.
	// Nil removes every workspace with Environment.
	EnvironmentForKind func(kind string) (environment.Environment, error)

	// RetentionDays is the configured workspace.retention_days window.
	// A value below [config.WorkspaceRetentionMinDays] disables the age
	// pass, reported as agePass "off".
	RetentionDays int

	// Store resolves each age candidate's latest recorded activity. A
	// nil Store disables the age pass, reported as agePass
	// "unavailable".
	Store SweepStore

	// SCMMetadata reads each age candidate's SCM metadata, whose push
	// time counts as activity; see [SCMMetadataSource]. Nil reads the
	// agent's .sortie/scm.json.
	SCMMetadata SCMMetadataReader

	// NowFunc returns the current time. If nil, time.Now is used.
	NowFunc func() time.Time

	Ctx     context.Context
	Logger  *slog.Logger
	Metrics domain.Metrics
}

// SweepWorkspaces removes workspace directories on two independent
// grounds: the issue reached a terminal tracker state, or the
// workspace's latest recorded activity is older than the configured
// retention window. It lists workspace keys on disk, excludes any that
// belong to in-flight work, queries the tracker for the state of the
// rest, cleans up those reported terminal, and evaluates whatever
// remains against the retention window.
//
// One summary record is emitted per pass that produced a candidate set,
// whether or not anything was removed.
func SweepWorkspaces(state *State, params SweepWorkspacesParams) {
	log := params.Logger
	if log == nil {
		log = slog.Default()
	}

	metrics := params.Metrics
	if metrics == nil {
		metrics = &domain.NoopMetrics{}
	}

	now := time.Now()
	if params.NowFunc != nil {
		now = params.NowFunc()
	}

	keys, err := workspace.ListWorkspaceKeys(params.WorkspaceRoot)
	if err != nil {
		log.Warn("sweep: failed to list workspace keys",
			slog.Any("error", err),
		)
		return
	}

	summary := sweepSummary{
		candidates:    len(keys),
		retentionDays: params.RetentionDays,
		trackerRead:   "ok",
		agePass:       "off",
	}

	exclusions := buildSweepExclusions(state, log)
	remaining := make([]string, 0, len(keys))
	for _, key := range keys {
		switch exclusions[key] {
		case "running":
			summary.excludedRunning++
		case "retry":
			summary.excludedRetry++
		case "reaction":
			summary.excludedReaction++
		default:
			remaining = append(remaining, key)
		}
	}

	statesByKey := map[string]string{}
	if len(remaining) > 0 {
		statesByKey, err = params.TrackerAdapter.FetchIssueStatesByIdentifiers(params.Ctx, remaining)
		if err != nil {
			log.Warn("sweep: failed to fetch issue states",
				slog.Any("error", err),
			)
			statesByKey = map[string]string{}
			summary.trackerRead = "failed"
		}
	}

	terminalSet := make(map[string]struct{}, len(params.TerminalStates))
	for _, s := range params.TerminalStates {
		terminalSet[strings.ToLower(s)] = struct{}{}
	}

	terminalKeys := make([]string, 0, len(remaining))
	ageKeys := make([]string, 0, len(remaining))
	for _, key := range remaining {
		stateName, known := statesByKey[key]
		_, terminal := terminalSet[strings.ToLower(stateName)]
		if known && terminal {
			terminalKeys = append(terminalKeys, key)
			continue
		}
		ageKeys = append(ageKeys, key)
	}

	if len(terminalKeys) > 0 {
		log.Info("sweep: cleaning terminal workspaces",
			slog.Int("count", len(terminalKeys)),
		)

		result := workspace.CleanupTerminal(params.Ctx, workspace.CleanupTerminalParams{
			Root:               params.WorkspaceRoot,
			Identifiers:        terminalKeys,
			BeforeRemove:       params.BeforeRemoveHook,
			HookTimeoutMS:      params.HookTimeoutMS,
			Logger:             log,
			Environment:        params.Environment,
			EnvironmentForKind: params.EnvironmentForKind,
		})
		summary.removedTerminal += len(result.Removed)
		summary.failed += len(result.Errors)
		for range result.Removed {
			metrics.IncReconciliationActions(actionSweepCleanup)
		}
	}

	runAgePass(params, &summary, ageKeys, now, log, metrics)
	emitSweepSummary(log, summary)
}

// SweepEnvironmentsParams holds the inputs for [SweepEnvironments].
type SweepEnvironmentsParams struct {
	// WorkspaceRoot is the workspace root directory. A relative root
	// resolves against the working directory, as workspace paths do.
	WorkspaceRoot string

	// Environment is the execution environment of the current
	// configuration. Nil sweeps nothing of the selected kind.
	Environment environment.Environment

	// SweepUnselected sweeps the kinds the configuration does not
	// select, so instances left from when it selected another kind are
	// deleted too. Nil skips them.
	SweepUnselected func(ctx context.Context, p environment.SweepParams) error

	// Running holds the workspace keys that have a running worker.
	// Their instances are never deleted.
	Running map[string]bool

	Ctx    context.Context
	Logger *slog.Logger
}

// SweepEnvironments deletes leftover execution environment instances:
// those whose workspace directory under the workspace root no longer
// exists and whose workspace has no running worker. It runs at startup,
// before dispatch, and on each periodic workspace sweep. A failure is
// logged, never fatal.
func SweepEnvironments(params SweepEnvironmentsParams) {
	log := params.Logger
	if log == nil {
		log = slog.Default()
	}
	root, err := filepath.Abs(params.WorkspaceRoot)
	if err != nil || params.WorkspaceRoot == "" {
		log.Warn("environment sweep: workspace root cannot be resolved, skipping",
			slog.String("workspace_root", params.WorkspaceRoot), slog.Any("error", err))
		return
	}
	p := environment.SweepParams{WorkspaceRoot: root, Running: params.Running}
	if params.Environment != nil {
		if err := params.Environment.Sweep(params.Ctx, p); err != nil {
			log.Warn("environment sweep failed",
				slog.String("environment", params.Environment.Kind()), slog.Any("error", err))
		}
	}
	if params.SweepUnselected != nil {
		if err := params.SweepUnselected(params.Ctx, p); err != nil {
			log.Warn("environment sweep of unselected kinds failed", slog.Any("error", err))
		}
	}
}

// RunningWorkspaceKeys returns the workspace keys of the issues with a
// running worker.
func RunningWorkspaceKeys(state *State, log *slog.Logger) map[string]bool {
	keys := make(map[string]bool, len(state.Running))
	for _, entry := range state.Running {
		key, err := workspace.SanitizeKey(entry.Identifier)
		if err != nil {
			log.Warn("environment sweep: failed to sanitize running identifier",
				slog.String("identifier", entry.Identifier), slog.Any("error", err))
			continue
		}
		keys[key] = true
	}
	return keys
}
