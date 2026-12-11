package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/sortie-ai/sortie/internal/agent/agentcore"
	"github.com/sortie-ai/sortie/internal/agent/procutil"
	"github.com/sortie-ai/sortie/internal/config"
	"github.com/sortie-ai/sortie/internal/dataplane"
	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/environment"
	"github.com/sortie-ai/sortie/internal/logging"
	"github.com/sortie-ai/sortie/internal/notify/route"
	"github.com/sortie-ai/sortie/internal/prompt"
	"github.com/sortie-ai/sortie/internal/redact"
	"github.com/sortie-ai/sortie/internal/registry"
	"github.com/sortie-ai/sortie/internal/workspace"
	"github.com/sortie-ai/sortie/internal/workspacekit"
)

// WorkerExitKind classifies how the worker attempt terminated.
type WorkerExitKind string

const (
	// WorkerExitNormal indicates the turn loop completed without error.
	// The issue may still be active (max_turns reached) or transitioned to
	// a non-active state.
	WorkerExitNormal WorkerExitKind = "normal"

	// WorkerExitError indicates a fatal error during workspace prep, prompt
	// rendering, session lifecycle, or tracker refresh.
	WorkerExitError WorkerExitKind = "error"

	// WorkerExitCancelled indicates the worker's context was cancelled
	// (reconciliation kill, stall timeout, or graceful shutdown).
	WorkerExitCancelled WorkerExitKind = "cancelled"
)

// workerState is the .sortie/state.json shape the running agent reads back
// through its status tool. The five token members are nil together,
// exactly when TokensMeasured is false, and a nil member serializes as JSON
// null rather than being omitted, so the agent cannot mistake an unmeasured
// session for one that spent nothing. The session-start write states a
// measured zero: no turn has begun, so nothing has been spent.
type workerState struct {
	TurnNumber       int    `json:"turn_number"`
	MaxTurns         int    `json:"max_turns"`
	Attempt          *int   `json:"attempt"`
	StartedAt        string `json:"started_at"`
	InputTokens      *int64 `json:"input_tokens"`
	OutputTokens     *int64 `json:"output_tokens"`
	TotalTokens      *int64 `json:"total_tokens"`
	CacheReadTokens  *int64 `json:"cache_read_tokens"`
	CacheWriteTokens *int64 `json:"cache_write_tokens"`
	TokensMeasured   bool   `json:"tokens_measured"`
}

// withTokens returns s carrying the measurement mirror and, when measured,
// the five figures folded so far. Every state-file write passes through it.
func (s workerState) withTokens(usage domain.TokenUsage, measured bool) workerState {
	s.TokensMeasured = measured
	if !measured {
		return s
	}
	s.InputTokens = &usage.InputTokens
	s.OutputTokens = &usage.OutputTokens
	s.TotalTokens = &usage.TotalTokens
	s.CacheReadTokens = &usage.CacheReadTokens
	s.CacheWriteTokens = &usage.CacheWriteTokens
	return s
}

// writeWorkerState writes session runtime state to .sortie/state.json.
func writeWorkerState(workspacePath string, state workerState) error {
	data, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("marshal worker state: %w", err)
	}
	return workspacekit.WriteSortieFile(workspacePath, "state.json", data)
}

// WorkerResult is the terminal outcome of a single worker attempt,
// delivered to the orchestrator via [WorkerDeps.OnExit].
type WorkerResult struct {
	// NoChange is the check of a no-change claim's evidence under plan
	// control. Zero when no claim was checked.
	NoChange NoChangeVerdict

	IssueID string

	Identifier string

	// ExitKind classifies the exit as normal, error, or cancelled.
	ExitKind WorkerExitKind

	// Error is the cause of an abnormal exit. Nil for normal exits and
	// for a cancellation that interrupted no failing operation.
	Error error

	// StartupError is what credential verification or StartSession
	// returned when the worker exits on it; else nil.
	StartupError error

	// CancelCause is the worker context's cancellation cause on a cancelled
	// exit; nil otherwise.
	CancelCause error

	// StoppedByCeiling is true when the worker context's cancellation
	// cause is a budget ceiling's own in-flight stop request.
	StoppedByCeiling bool

	// TurnsCompleted is the number of turns that received a TurnResult
	// before exit.
	TurnsCompleted int

	// TurnsStarted counts turns the worker began (self-review included),
	// counted at start, so a turn that errored or was cancelled still
	// counts. Deciding whether the session ever ran needs this rather than
	// TurnsCompleted.
	TurnsStarted int

	// SessionID is the accepted session identifier at the moment report
	// hands this result to [WorkerDeps.OnExit]. It is empty when the
	// working session never started, or started with an empty identifier
	// that no later report replaced. Enables session continuity on
	// continuation retries.
	SessionID string

	// ResumeUsage is the ResumeUsage of the last TurnResult the working
	// session returned, nil when that turn reported none. When the working
	// session returned no TurnResult it is WorkerDeps.ResumeUsage. A later
	// run resuming SessionID starts from it.
	ResumeUsage *domain.TokenUsage

	// ResumeUsageByModel is the per-model split of ResumeUsage, set by the
	// same rule.
	ResumeUsageByModel map[string]domain.TokenUsage

	// UsageByModel is the worker mirror's per-model totals, which sum to
	// Usage in every class.
	UsageByModel map[string]domain.TokenUsage

	// WorkspacePath is the workspace directory for this attempt, empty if
	// preparation failed.
	WorkspacePath string

	// EnvironmentInstance describes the execution environment instance
	// the attempt's workspace was prepared in, with the image digest its
	// preparation reported. Zero when preparation failed and for an
	// environment that names no instance.
	EnvironmentInstance environment.Instance

	// HandoffEvidencePolicy is frozen from the run's initial config
	// snapshot; reloads during the run cannot change it.
	HandoffEvidencePolicy config.HandoffEvidencePolicy

	// HandoffEvidenceBaseline is the Git state captured after workspace prep
	// and pre-run hooks, before StartSession. Nil when capture failed or the
	// frozen policy is off.
	HandoffEvidenceBaseline *workspace.HandoffEvidenceBaseline

	// HandoffEvidenceBaselineError records why baseline capture failed. Nil
	// when capture succeeded or the frozen policy is off.
	HandoffEvidenceBaselineError error

	// AgentAdapter is the agent adapter kind used to dispatch this attempt:
	// the rule-resolved kind, else the workflow-wide default.
	AgentAdapter string

	Attempt *int

	// SSHHost is the SSH host the worker executed on, empty for local.
	SSHHost string

	// SoftStop is true when the worker exited on a recognized A2O status
	// signal, which suppresses continuation retry scheduling.
	SoftStop bool

	// SoftStopReason is the status token that triggered the soft stop, empty
	// when SoftStop is false.
	SoftStopReason string

	// SoftStopStatement is the text the agent wrote after the status token
	// that produced SoftStopReason, zero whenever SoftStop is false.
	SoftStopStatement workspace.StatusStatement

	// HandoffParts are the parts of the story the session recorded in
	// .sortie/handoff.json because it could not do them, read once the
	// run's work left the environment. Nil when it recorded none.
	HandoffParts []HandoffPartSpec

	// ReviewMetadata summarizes the self-review outcome. Nil when self-review
	// is disabled or the worker exited before the phase.
	ReviewMetadata *domain.ReviewMetadata

	// StartedAt is populated by the exit handler from the running entry, not
	// by the worker.
	StartedAt time.Time

	// ObservedIssueState is the most recent tracker state a worker refresh
	// returned. Empty when no refresh returned a state (a posture that does
	// not drive issue state, or an exit before the first refresh). On a
	// soft-stop exit it is the previous turn's observation, because the
	// status-file check precedes that turn's refresh. Tested for a terminal
	// state ahead of the dispatch-time snapshot; not used for active-state
	// classification.
	ObservedIssueState string

	// Usage is the run-cumulative token usage as of exit, folded from every
	// usage-bearing event and TurnResult.Usage; zero before the first turn
	// returns. Excludes figures the run's arrival rejects.
	Usage domain.TokenUsage

	// UnaccountedTurns counts turns that spent tokens no figure was proven to
	// cover, making Usage a lower bound when non-zero. Orthogonal to
	// UsageMeasured, which reports only whether any figure exists.
	UnaccountedTurns int

	// UsageMeasured is true when the run's spend is known: either no turn was
	// entered (a zero spend is exact) or an admitted measurement arrived
	// since the first turn began. False means a turn ran and no admitted
	// measurement arrived, so spend is unknown rather than zero.
	UsageMeasured bool

	// ModelName is the model from the last admitted token_usage event that
	// carried one. Empty when none did.
	ModelName string

	// APIRequestCount is the number of admitted token_usage events the worker
	// relayed this run. Zero before the first turn began.
	APIRequestCount int

	// HandedOffComments maps a reaction kind to the IDs of the comments the
	// run's first prompt presented under that kind's template variable.
	// Set only on [WorkerExitNormal].
	HandedOffComments map[string][]string

	// ExportedCommit is the commit the run's export pushed to the
	// upstream's issue branch. Empty when the run configures no
	// repository, or its export pushed nothing.
	ExportedCommit string

	// ExportAttempted is true when the run configured a repository and
	// ran exportIssueBranch at exit.
	ExportAttempted bool

	// CriteriaFile is the .sortie/criteria.json the run left (see
	// [CriteriaFile]); nil when it left none. Set only on
	// [WorkerExitNormal].
	CriteriaFile []byte

	// Worker is the ID of the worker that held the run's lease under
	// environment.kind remote. Empty when no worker took the run, and
	// under any other kind.
	Worker string
}

// SessionToolRegistryFunc builds the first-turn tool advertisement.
type SessionToolRegistryFunc func(ctx context.Context, issueID, workspacePath string) (*domain.ToolRegistry, error)

// AgentToolChannelFunc reports whether a session of the given kind can
// execute the registry's tools. A nil [WorkerDeps.AgentToolChannelFunc]
// means the answer is unknown, not that no channel exists.
type AgentToolChannelFunc func(kind string) bool

// SSHEnvNamesFunc returns the env var names to carry into a remote session
// of the given kind: the kind's declared credential names plus the
// operator-listed names, less the operator-disallowed names. A nil
// [WorkerDeps.SSHEnvNamesFunc] means no name is carried.
type SSHEnvNamesFunc func(kind string) []string

// DispatchPosture selects the worker behavior for a dispatch. Exactly one
// posture applies per dispatch; the type makes the invariant representable.
type DispatchPosture int

const (
	// PostureNormal is the default work dispatch: full clone via operator
	// hooks, and it drives the linked issue's state.
	PostureNormal DispatchPosture = iota

	// PostureReview is the read-only, no-clone review dispatch
	// (label-review): scratch workspace, no hooks, no issue-work side
	// effects, fresh session.
	PostureReview

	// PostureFix is the read-write fix dispatch (label-fix, and a parked
	// story's live-proof job): full clone via operator hooks so the agent
	// can check out the PR head branch and push, a fresh session, and every
	// issue-work side effect suppressed.
	PostureFix
)

// RunsSetupHooks reports whether the posture runs the operator setup and
// teardown hooks. True for PostureNormal and PostureFix.
func (p DispatchPosture) RunsSetupHooks() bool {
	return p == PostureNormal || p == PostureFix
}

// DrivesIssueState reports whether the posture claims and drives the linked
// issue's tracker state. True only for PostureNormal.
func (p DispatchPosture) DrivesIssueState() bool {
	return p == PostureNormal
}

// dispatchPostureForReactionKind maps a dispatch reaction kind to its worker
// posture. It is the single source of truth for posture selection, shared by
// the dispatch builder and the exit handler so the two never disagree.
func dispatchPostureForReactionKind(kind string) DispatchPosture {
	switch kind {
	case ReactionKindLabelReview:
		return PostureReview
	case ReactionKindLabelFix, ReactionKindLiveProof:
		return PostureFix
	default:
		return PostureNormal
	}
}

// WorkerDeps holds the collaborators injected into the worker attempt
// function. Constructed once and shared across all workers. All fields are
// required unless documented as optional.
type WorkerDeps struct {
	// TrackerAdapter fetches issue states for mid-turn re-checks.
	TrackerAdapter domain.TrackerAdapter

	// Router selects the destinations of the session.started event. Nil
	// routes nothing.
	Router *route.Router

	// TrackerOpsWg counts the detached part of the session.started
	// delivery, so shutdown drains it with the other tracker writes. Nil
	// leaves that delivery untracked.
	TrackerOpsWg *sync.WaitGroup

	// AgentAdapter manages agent session lifecycle.
	AgentAdapter domain.AgentAdapter

	// ConfigFunc returns the current effective config, called at each
	// attempt's start so reloaded values take effect for new attempts.
	ConfigFunc func() config.ServiceConfig

	// PromptTemplateByIDFunc returns the parsed template for the given ID;
	// the empty-string key selects the WORKFLOW.md body template.
	PromptTemplateByIDFunc func(id string) *prompt.Template

	// TemplateID is the resolved template key frozen at dispatch. Empty
	// selects the body template.
	TemplateID string

	// AgentKind is the rule-resolved kind frozen at dispatch. Empty falls
	// back to the workflow-wide default.
	AgentKind string

	// UsageArrival is the arrival frozen on the run's entry. The zero value
	// admits every figure.
	UsageArrival registry.UsageArrival

	// AgentSettings is the settings block resolved for this attempt.
	AgentSettings config.AgentSettings

	// UsageLimitNotified reports that the dispatch is a retry after a provider
	// usage-limit refusal, which publishes no session.started event.
	UsageLimitNotified bool

	// OnEvent relays agent events to the serialized event loop. Called from
	// the worker goroutine; must be concurrency-safe.
	OnEvent func(issueID string, event domain.AgentEvent)

	// OnExit reports the terminal outcome. Called exactly once, last, before
	// the goroutine returns. Must be concurrency-safe.
	OnExit func(issueID string, result WorkerResult)

	// OnWorkspaceReady reports the prepared workspace path, and the name of
	// the repository it was seeded from (empty for none or an unnamed one),
	// before the agent starts. Called from the worker goroutine; must be concurrency-safe.
	// Nil disables it.
	OnWorkspaceReady func(issueID, path, repository string)

	// OnTurnStarted reports turnsStarted before each turn runs. Called from
	// the worker goroutine; must be concurrency-safe. Nil disables it.
	OnTurnStarted func(issueID string, turnsStarted int)

	// OnIssueRead reports the state and labels read right after the
	// in-progress transition, with the instant the read started. Called from
	// the worker goroutine; must be concurrency-safe. Nil disables the read.
	OnIssueRead func(issueID string, read domain.IssueStateAndLabels, startedAt time.Time)

	// OnUnaccountedTurns reports the run's cumulative count of turns that
	// spent tokens no figure was proven to cover, each time a turn changes it.
	// Called from the worker goroutine; must be concurrency-safe. Nil
	// disables it.
	OnUnaccountedTurns func(issueID string, unaccountedTurns int)

	// ResumeSessionID is the previous attempt's session ID, non-empty on
	// continuation retries so the adapter can resume the conversation.
	ResumeSessionID string

	// Adopted, when set, is a run a previous process left with a worker:
	// it is the same run, so the issue is not moved again nor its session
	// announced, and the turns continue after those it completed.
	Adopted *AdoptedRun

	// ResumeUsage is the figure the previous run recorded for
	// ResumeSessionID's session, passed to StartSession unchanged. Nil
	// when ResumeSessionID is empty or that run recorded none.
	ResumeUsage *domain.TokenUsage

	// ResumeUsageByModel is the per-model split of ResumeUsage, passed to
	// StartSession unchanged.
	ResumeUsageByModel map[string]domain.TokenUsage

	// DispatchID fences session identity to this worker attempt.
	DispatchID string

	// SessionAPIURL is the base URL of the HTTP server, passed to the
	// agent process as SORTIE_API_URL. Empty when the server is off.
	SessionAPIURL string

	// ToolRegistry holds the tools available to agent sessions. May be nil.
	// Read-only after construction.
	ToolRegistry *domain.ToolRegistry

	// SessionToolRegistryFunc builds the per-session tool registry so the
	// advertised set matches what the MCP sidecar serves. When nil, the
	// worker falls back to ToolRegistry. Optional.
	SessionToolRegistryFunc SessionToolRegistryFunc

	// AgentToolChannelFunc reports whether the session's kind can reach
	// the tools the advertisement would name. Nil means unknown, and
	// the worker withholds the advertisement rather than name uncallable
	// tools. Optional.
	AgentToolChannelFunc AgentToolChannelFunc

	// Logger is the structured logger with issue-scoped context attached.
	Logger *slog.Logger

	// SSHHost is the SSH destination for this worker's sessions. Empty for
	// local execution.
	SSHHost string

	// SSHStrictHostKeyChecking is the OpenSSH StrictHostKeyChecking value.
	// Empty means "accept-new".
	SSHStrictHostKeyChecking string

	// SSHEnvNamesFunc returns the env var names to carry into a remote
	// session. Nil means no name is carried.
	SSHEnvNamesFunc SSHEnvNamesFunc

	// Metrics records dispatch-time counters. Always non-nil:
	// NewOrchestrator falls back to NoopMetrics.
	Metrics domain.Metrics

	// EnvironmentFunc returns the execution environment for the
	// attempt-start config's environment block. The workspace hooks,
	// handoff evidence, and self-review commands of the attempt run in
	// it. Nil builds it through [environment.New]. Optional.
	EnvironmentFunc EnvironmentFunc

	// RepositoryFunc returns the repository the attempt-start config's
	// environment block configures, called only when it configures one
	// and the dispatch runs the setup hooks. The repository is seeded or
	// refreshed in the workspace's environment during preparation and
	// exported from it when the run ends normally. Nil builds it through
	// gitsync. Optional.
	RepositoryFunc RepositoryFunc

	// PullRequestOpenerFunc returns the opener of the pull request for
	// the issue branch the export pushes, called only when the
	// attempt-start config's repository names a provider. Nil fails
	// such an export. Optional.
	PullRequestOpenerFunc PullRequestOpenerFunc

	// WorkflowPath is the absolute WORKFLOW.md path, passed to MCP config
	// generation. Empty disables MCP config generation.
	WorkflowPath string

	// DBPath is the absolute SQLite database path, passed to the MCP server.
	DBPath string

	// MCPServerBinary is the absolute path to the sortie binary spawned as
	// the tool server. Empty resolves to the running executable.
	MCPServerBinary string

	// ContinuationContext carries reaction continuation data to inject into
	// the first-turn prompt. Non-nil only for reaction continuations.
	ContinuationContext map[string]any

	// ReactionKind is the reaction kind that caused this dispatch, empty for
	// a fresh run. A fresh run accepts a seeded continuation only when it
	// leaves the template's own text intact.
	ReactionKind string

	// Posture selects the worker behavior for this dispatch. The predicate
	// methods [DispatchPosture.RunsSetupHooks] and
	// [DispatchPosture.DrivesIssueState] gate the worker guards. Derived from
	// the dispatch reaction kind via [dispatchPostureForReactionKind].
	Posture DispatchPosture

	// OnProgress relays self-review progress to the event loop. Called from
	// the worker goroutine; must be concurrency-safe. May be nil when
	// self-review is not configured.
	OnProgress func(selfReviewProgressMsg)

	// VerificationCache holds the credential proofs shared by the runs of one
	// orchestrator. Nil verifies the credential on every run.
	VerificationCache *verificationCache
}

// normalizeAttempt converts the nullable attempt to a plain integer; nil
// returns 0.
func normalizeAttempt(attempt *int) int {
	if attempt == nil {
		return 0
	}
	return *attempt
}

// isActiveState case-insensitively reports whether state is in
// activeStates.
func isActiveState(state string, activeStates []string) bool {
	return slices.ContainsFunc(activeStates, func(s string) bool {
		return strings.EqualFold(s, state)
	})
}

// isTerminalState case-insensitively reports whether state is in
// terminalStates. False for an empty list.
func isTerminalState(state string, terminalStates []string) bool {
	return slices.ContainsFunc(terminalStates, func(s string) bool {
		return strings.EqualFold(s, state)
	})
}

// isTurnSuccess reports whether the turn's exit reason lets the worker
// continue to the next turn.
func isTurnSuccess(reason domain.AgentEventType) bool {
	return reason == domain.EventTurnCompleted
}

// toDomainAgentConfig builds the domain-layer agent configuration a
// session of kind starts with. kind comes from the caller rather than
// cfg.Agent.Kind because the dispatch-frozen kind and the configuration's
// default can differ, and so does the command: it is the one written for
// kind in the session's own launch mode, remote or local.
func toDomainAgentConfig(cfg config.ServiceConfig, kind string, remote bool) domain.AgentConfig {
	command := cfg.AgentCommand(kind, remote)
	return domain.AgentConfig{
		Kind:           kind,
		Command:        command.Line,
		CommandArgv:    command.Argv,
		TurnTimeoutMS:  cfg.Agent.TurnTimeoutMS,
		ReadTimeoutMS:  cfg.Agent.ReadTimeoutMS,
		StallTimeoutMS: cfg.Agent.StallTimeoutMS,
		StopGraceMS:    cfg.Agent.StopGraceMS,
	}
}

// stopSessionDeadline returns the duration a session stop may spend:
// agent.stop_grace_ms plus three graceful teardown periods, one per bounded
// drain wait the teardown can spend.
func stopSessionDeadline(cfg config.ServiceConfig) time.Duration {
	return procutil.StopGrace(cfg.Agent.StopGraceMS) + 3*procutil.DefaultDrainGrace
}

// stopSessionBestEffort terminates the session using a detached context so
// teardown proceeds even when the worker's ctx is cancelled. Errors are
// logged and swallowed.
func stopSessionBestEffort(
	ctx context.Context,
	adapter domain.AgentAdapter,
	session domain.Session,
	cfg config.ServiceConfig,
	logger *slog.Logger,
) {
	detachedCtx := context.WithoutCancel(ctx)

	stopCtx, cancel := context.WithTimeout(detachedCtx, stopSessionDeadline(cfg))
	defer cancel()

	if err := adapter.StopSession(stopCtx, session); err != nil {
		logger.Warn("stop session failed", slog.Any("error", err))
	}
}

// exitKindAtEnding classifies a worker's exit as observed when the run
// ended. cancelledAtEnding always yields WorkerExitCancelled; otherwise a
// live context yields WorkerExitError, and a done context yields
// WorkerExitError only for the ceiling's own stop cause, so a stop
// landing during teardown never retroactively cancels a finished run.
func exitKindAtEnding(ctx context.Context, cancelledAtEnding bool) WorkerExitKind {
	if cancelledAtEnding {
		return WorkerExitCancelled
	}
	if ctx.Err() == nil {
		return WorkerExitError
	}
	if errors.Is(context.Cause(ctx), errCeilingStop) {
		return WorkerExitError
	}
	return WorkerExitCancelled
}

// defaultTurnTimeoutMS is the fallback bound runBoundedTurn applies for a
// non-positive turnTimeoutMS. Unreachable from a parsed configuration (the
// config layer rejects a non-positive value); it exists so an AgentConfig
// assembled in code cannot leave a turn unbounded.
const defaultTurnTimeoutMS = 3_600_000

func effectiveTurnTimeoutMS(turnTimeoutMS int) int {
	if turnTimeoutMS > 0 {
		return turnTimeoutMS
	}
	return defaultTurnTimeoutMS
}

// runBoundedTurn calls adapter.RunTurn under a deadline derived from
// turnTimeoutMS, kept by the run's turn clock so time the run spends held
// extends it and a held run never reaches it. A parent ctx already done takes priority over the deadline,
// so stall detection, reconciliation, and shutdown keep reporting their own
// cancellation; only an outcome the adapter reports as cancelled, from a
// turn context that expired while ctx stayed live, is reported as
// [domain.ErrTurnTimeout]. Every other outcome, a turn that completed or
// failed after the deadline among them, is returned unchanged. ctx is never replaced for the caller; identity carries the
// caller's attributes naming the turn in any log record produced.
func runBoundedTurn(
	ctx context.Context,
	adapter domain.AgentAdapter,
	session domain.Session,
	params domain.RunTurnParams,
	turnTimeoutMS int,
	logger *slog.Logger,
	identity ...slog.Attr,
) (domain.TurnResult, error) {
	effectiveMS := effectiveTurnTimeoutMS(turnTimeoutMS)
	if turnTimeoutMS <= 0 {
		attrs := append([]slog.Attr{slog.Int("configured_turn_timeout_ms", turnTimeoutMS)}, identity...)
		logger.LogAttrs(ctx, slog.LevelWarn, "non-positive turn timeout, applying default", attrs...)
	}

	clock := sessionIdentityFrom(ctx).TurnClock
	if clock == nil {
		clock = newTurnClock()
	}
	turnCtx, endTurn := newTurnContext(ctx, clock, time.Duration(effectiveMS)*time.Millisecond)
	defer endTurn()

	result, err := adapter.RunTurn(turnCtx, session, params)

	if ctx.Err() != nil {
		return result, err
	}
	if agentcore.CancelledOutcome(result, err) && errors.Is(turnCtx.Err(), context.DeadlineExceeded) {
		attrs := append([]slog.Attr{slog.Int("turn_timeout_ms", effectiveMS)}, identity...)
		logger.LogAttrs(ctx, slog.LevelWarn, "turn timeout exceeded", attrs...)
		cause := err
		if cause == nil {
			cause = context.DeadlineExceeded
		}
		return result, &domain.AgentError{
			Kind:    domain.ErrTurnTimeout,
			Message: fmt.Sprintf("turn exceeded the configured %d ms bound; the adapter's own report follows", effectiveMS),
			Err:     cause,
		}
	}
	return result, err
}

// foldLocalUsage applies the clamped-delta rule to the worker's token
// mirror: each component's delta against lastUsage, clamped to zero, is
// added to cumulative, lastUsage is raised to the componentwise max, and
// the per-model credits are added to a copy of totals.
// Confined to the worker goroutine; never touches orchestrator state.
func foldLocalUsage(usage domain.TokenUsage, byModel map[string]domain.TokenUsage, current string, cumulative, lastUsage domain.TokenUsage, totals map[string]domain.TokenUsage) (newCumulative, newLastUsage domain.TokenUsage, newTotals map[string]domain.TokenUsage) {
	delta, newLastUsage, credits := foldUsage(usage, byModel, current, lastUsage, totals)
	newCumulative = domain.TokenUsage{
		InputTokens:      cumulative.InputTokens + delta.InputTokens,
		OutputTokens:     cumulative.OutputTokens + delta.OutputTokens,
		TotalTokens:      cumulative.TotalTokens + delta.TotalTokens,
		CacheReadTokens:  cumulative.CacheReadTokens + delta.CacheReadTokens,
		CacheWriteTokens: cumulative.CacheWriteTokens + delta.CacheWriteTokens,
	}
	return newCumulative, newLastUsage, agentcore.AddUsageByModel(totals, credits)
}

// applyUsageOffset adds offset to a measured usage. A working session
// counts from its own start, so the verification spend that preceded it
// must be added explicitly.
func applyUsageOffset(usage, offset domain.TokenUsage) domain.TokenUsage {
	if !hasUsage(usage) {
		return usage
	}
	return domain.TokenUsage{
		InputTokens:      usage.InputTokens + offset.InputTokens,
		OutputTokens:     usage.OutputTokens + offset.OutputTokens,
		TotalTokens:      usage.TotalTokens + offset.TotalTokens,
		CacheReadTokens:  usage.CacheReadTokens + offset.CacheReadTokens,
		CacheWriteTokens: usage.CacheWriteTokens + offset.CacheWriteTokens,
	}
}

// RunWorkerAttempt executes a single worker attempt: it prepares the
// workspace, starts a session, runs the multi-turn loop, and tears down.
// deps.OnExit is called exactly once before returning, even on panic.
// Conforms to [WorkerFunc] when partially applied via closure over deps.
func RunWorkerAttempt(ctx context.Context, issue domain.Issue, attempt *int, deps WorkerDeps) {
	cfg := deps.ConfigFunc()
	handoffEvidencePolicy := cfg.Tracker.HandoffEvidence.Effective()
	tmpl := deps.PromptTemplateByIDFunc(deps.TemplateID)
	attemptInt := normalizeAttempt(attempt)
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}

	// The rule-resolved kind is authoritative for run-history and
	// dispatch-comment text; callers without routing fall back to the
	// workflow-wide default.
	agentKind := deps.AgentKind
	if agentKind == "" {
		agentKind = cfg.Agent.Kind
	}

	if deps.Metrics == nil {
		deps.Metrics = &domain.NoopMetrics{}
	}

	issue = withDescription(ctx, issue, deps.TrackerAdapter, logger)

	// localMeasured mirrors the run's measurement state on the worker
	// goroutine. It starts true (a run that never enters a turn spent
	// exactly zero), flips false before the first RunTurn, and back true on
	// the first admitted measurement. localUsage/localLastUsage mirror the
	// run-cumulative counters and their watermarks; localModelName and
	// localRequestCount mirror the last relayed token_usage event's model
	// and count. This mirror never touches orchestrator state.
	// localUnaccounted is summed, not latched: each turn carries its own
	// spend-unaccounted verdict. localCoverable counts the trailing run of
	// coverable marks within one session, which a later session total of
	// that session clears.
	localMeasured := true
	localUnaccounted := 0
	localCoverable := 0
	previousSessionID := ""
	discardWarned := false
	var (
		localUsage        domain.TokenUsage
		localLastUsage    domain.TokenUsage
		localUsageByModel = map[string]domain.TokenUsage{}
		localModelName    string
		localRequestCount int
	)

	// localCurrentModel is metricModel for the worker's local mirror.
	localCurrentModel := func(carrier string) string {
		return coalesce(carrier, localModelName, deps.AgentSettings.Model)
	}

	// admitMeasurement reports whether the run's arrival admits a figure,
	// warning on the first rejection only.
	admitMeasurement := func() bool {
		if admitsUsageFigures(deps.UsageArrival) {
			return true
		}
		if !discardWarned {
			logger.Warn("token usage discarded: agent kind declares this session reports none",
				slog.String("agent_kind", agentKind),
			)
			discardWarned = true
		}
		return false
	}

	// foldRelayedEvent is the only code that folds a relayed event into the
	// worker mirror. A rejected measurement reports false so the caller
	// skips the state-file write.
	foldRelayedEvent := func(event domain.AgentEvent) (measurementArrived bool) {
		measurementArrived = event.Type == domain.EventTokenUsage || hasUsage(event.Usage)
		if measurementArrived && !admitMeasurement() {
			return false
		}
		if measurementArrived {
			localMeasured = true
		}
		if hasUsage(event.Usage) {
			carrier := tokenUsageModel(event)
			localUsage, localLastUsage, localUsageByModel = foldLocalUsage(event.Usage, event.UsageByModel, localCurrentModel(carrier), localUsage, localLastUsage, localUsageByModel)
		}
		if event.Type == domain.EventTokenUsage {
			localRequestCount++
		}
		if model := tokenUsageModel(event); model != "" {
			localModelName = model
		}
		return measurementArrived
	}

	foldTurnResult := func(result domain.TurnResult) (carriesMeasurement bool) {
		if result.SessionID != previousSessionID {
			localCoverable = 0
		}
		previousSessionID = result.SessionID
		unaccountedChanged := false
		if result.SpendUnaccounted {
			localUnaccounted++
			unaccountedChanged = true
			if result.SpendCoverable {
				localCoverable++
			} else {
				localCoverable = 0
			}
		}
		if result.CoversSession && localCoverable > 0 {
			localUnaccounted -= localCoverable
			localCoverable = 0
			unaccountedChanged = true
		}
		if unaccountedChanged && deps.OnUnaccountedTurns != nil {
			deps.OnUnaccountedTurns(issue.ID, localUnaccounted)
		}
		carriesMeasurement = hasUsage(result.Usage) || result.UsageMeasured
		if carriesMeasurement && !admitMeasurement() {
			carriesMeasurement = false
		} else if hasUsage(result.Usage) {
			localUsage, localLastUsage, localUsageByModel = foldLocalUsage(result.Usage, nil, localCurrentModel(""), localUsage, localLastUsage, localUsageByModel)
		}
		if carriesMeasurement {
			localMeasured = true
		}
		return carriesMeasurement
	}

	// reported guards against double-reporting from the panic recovery.
	reported := false

	// Every working TurnResult replaces resumeUsage, nil included: a turn
	// that ended without a reading must not hand its predecessor's figure
	// on, because the runtime may have saved calls that figure omits.
	resumeUsage := deps.ResumeUsage
	resumeUsageByModel := deps.ResumeUsageByModel

	var acceptedSessionID string

	// cancelledAtEnding is read right after the call that last ended a run attempt.
	var cancelledAtEnding bool

	// releaseTarget is the workspace whose execution environment the
	// worker releases as its last step, set once the environment is
	// resolved. Nil releases nothing.
	var releaseTarget *workspace.Target

	// workspaceInstance describes the instance the workspace was
	// prepared in, set once preparation succeeds.
	var workspaceInstance environment.Instance
	var cacheKey verificationKey
	var cacheKeyed bool
	var workingTurnProven bool

	credentialProofVoided := func(result WorkerResult) bool {
		return result.ExitKind == WorkerExitError && (!workingTurnProven || refusesCredential(result.Error))
	}

	report := func(result WorkerResult) {
		if cacheKeyed && credentialProofVoided(result) {
			deps.VerificationCache.evict(cacheKey)
		}
		result.StoppedByCeiling = result.ExitKind == WorkerExitCancelled && errors.Is(context.Cause(ctx), errCeilingStop)
		if result.ExitKind == WorkerExitCancelled {
			result.CancelCause = context.Cause(ctx)
		}
		result.SessionID = acceptedSessionID
		result.ResumeUsage = resumeUsage
		result.ResumeUsageByModel = resumeUsageByModel
		result.UsageByModel = maps.Clone(localUsageByModel)
		result.EnvironmentInstance = workspaceInstance
		reported = true
		// The release follows every other step of the worker, the
		// session's end and after_run included, and precedes the exit
		// report, so no cleanup the exit triggers races it.
		releaseEnvironment(ctx, releaseTarget, logger)
		deps.OnExit(issue.ID, result)
	}

	if tmpl == nil {
		logger.Error("prompt template lookup returned nil",
			slog.String("template_id", deps.TemplateID),
		)
		report(WorkerResult{
			IssueID:          issue.ID,
			Identifier:       issue.Identifier,
			ExitKind:         WorkerExitError,
			Error:            fmt.Errorf("prompt template %q is not registered", deps.TemplateID),
			AgentAdapter:     agentKind,
			Attempt:          attempt,
			SSHHost:          deps.SSHHost,
			Usage:            localUsage,
			UsageMeasured:    localMeasured,
			UnaccountedTurns: localUnaccounted,
			ModelName:        localModelName,
			APIRequestCount:  localRequestCount,
		})
		return
	}

	// Move the issue to the in-progress state before workspace prep.
	// Failure is non-fatal. A dispatch that does not drive issue state
	// changes none, so it is suppressed there.
	if cfg.Tracker.InProgressState != "" && deps.Posture.DrivesIssueState() && deps.Adopted == nil {
		if strings.EqualFold(issue.State, cfg.Tracker.InProgressState) {
			logger.Debug("skipped in-progress transition, issue already in target state",
				slog.String("issue_state", issue.State),
				slog.String("in_progress_state", cfg.Tracker.InProgressState),
			)
			deps.Metrics.IncDispatchTransitions(outcomeSkipped)
		} else {
			transitionErr := deps.TrackerAdapter.TransitionIssue(ctx, issue.ID, cfg.Tracker.InProgressState)
			if transitionErr != nil {
				logger.Warn("dispatch in-progress transition failed",
					slog.String("in_progress_state", cfg.Tracker.InProgressState),
					slog.Any("error", transitionErr),
				)
				deps.Metrics.IncDispatchTransitions(outcomeError)
			} else {
				logger.Info("dispatch in-progress transition succeeded",
					slog.String("in_progress_state", cfg.Tracker.InProgressState),
				)
				deps.Metrics.IncDispatchTransitions(outcomeSuccess)
				if deps.OnIssueRead != nil {
					readStartedAt := time.Now()
					reads, readErr := deps.TrackerAdapter.FetchIssueStatesAndLabelsByIDs(ctx, []string{issue.ID})
					if readErr != nil {
						logger.Warn("issue read after in-progress transition failed",
							slog.Any("error", readErr),
						)
					} else if read, ok := reads[issue.ID]; ok {
						deps.OnIssueRead(issue.ID, read, readStartedAt)
					}
				}
			}
		}
	}

	// A dispatch that does not drive issue state is not a work claim, so
	// it publishes no session.started event.
	if deps.Posture.DrivesIssueState() && deps.Adopted == nil {
		publishSessionStarted(ctx, issue, attempt, agentKind, deps, logger)
	}

	// Pre-declared so the panic recovery defer can access them.
	var workspacePath string
	var turnsCompleted int
	var turnsStarted int
	var observedIssueState string
	var session domain.Session
	var sessionStarted bool
	var mcpConfigPath string
	var sessionStartedAt time.Time
	var handoffEvidenceBaseline *workspace.HandoffEvidenceBaseline
	var handoffEvidenceBaselineErr error
	var workspaceEnv environment.Environment

	defer func() {
		if r := recover(); r != nil {
			panicErr := fmt.Errorf("worker panic: %v", r)
			if sessionStarted {
				stopSessionBestEffort(ctx, deps.AgentAdapter, session, cfg, logger)
			}
			// A dispatch that runs no operator setup hook has no operator
			// teardown hook to run on its scratch workspace, even on panic.
			if workspacePath != "" && deps.Posture.RunsSetupHooks() {
				workspace.Finish(ctx, workspace.FinishParams{
					Path:          workspacePath,
					Identifier:    issue.Identifier,
					IssueID:       issue.ID,
					Attempt:       attemptInt,
					AfterRun:      cfg.Hooks.AfterRun,
					HookTimeoutMS: cfg.Hooks.TimeoutMS,
					Logger:        logger,
					SSHHost:       deps.SSHHost,
					RunOutcome:    string(workerRunOutcome(ctx, WorkerExitError, panicErr, "")),
					Environment:   workspaceEnv,
				})
			}
			if !reported {
				report(WorkerResult{
					IssueID:            issue.ID,
					Identifier:         issue.Identifier,
					ExitKind:           WorkerExitError,
					Error:              panicErr,
					TurnsCompleted:     turnsCompleted,
					TurnsStarted:       turnsStarted,
					WorkspacePath:      workspacePath,
					AgentAdapter:       agentKind,
					Attempt:            attempt,
					SSHHost:            deps.SSHHost,
					ObservedIssueState: observedIssueState,
					Usage:              localUsage,
					UsageMeasured:      localMeasured,
					UnaccountedTurns:   localUnaccounted,
					ModelName:          localModelName,
					APIRequestCount:    localRequestCount,
				})
			}
		}
	}()

	// The attempt's workspace code runs in the environment its
	// attempt-start config selects. One that cannot be built fails the
	// preparation: nothing falls back to the host.
	stateDir := ""
	if deps.DBPath != "" {
		stateDir = filepath.Dir(deps.DBPath)
	}
	buildEnvironment := func(envCfg config.EnvironmentConfig) (environment.Environment, error) {
		return environment.New(environment.Params{
			Config: envCfg, StateDir: stateDir, WorkflowPath: deps.WorkflowPath, Logger: logger,
		})
	}
	resolveEnvironment := deps.EnvironmentFunc
	if resolveEnvironment == nil {
		resolveEnvironment = buildEnvironment
	}
	// The environment instance is shared by every repository: it is
	// resolved from the block as written.
	envBlock := cfg.Environment
	// The attempt runs in the issue's repository: the one its workspace
	// was seeded from, or the one the issue names.
	var repoName string
	var issueRepoErr error
	if pathResult, pathErr := workspace.ComputePath(cfg.Workspace.Root, issue.Identifier); pathErr == nil {
		cfg.Environment, repoName, issueRepoErr = issueRepository(cfg.Environment, pathResult.Path, issue.Labels)
	} else {
		cfg.Environment, repoName, issueRepoErr = issueRepository(cfg.Environment, "", issue.Labels)
	}
	if issueRepoErr != nil {
		cancelledAtEnding = ctx.Err() != nil
		report(WorkerResult{
			IssueID:          issue.ID,
			Identifier:       issue.Identifier,
			ExitKind:         exitKindAtEnding(ctx, cancelledAtEnding),
			Error:            fmt.Errorf("workspace preparation: repository: %w", issueRepoErr),
			AgentAdapter:     agentKind,
			Attempt:          attempt,
			SSHHost:          deps.SSHHost,
			Usage:            localUsage,
			UsageMeasured:    localMeasured,
			UnaccountedTurns: localUnaccounted,
			ModelName:        localModelName,
			APIRequestCount:  localRequestCount,
		})
		return
	}
	resolvedEnv, envErr := resolveEnvironment(envBlock)
	if envErr != nil {
		cancelledAtEnding = ctx.Err() != nil
		report(WorkerResult{
			IssueID:          issue.ID,
			Identifier:       issue.Identifier,
			ExitKind:         exitKindAtEnding(ctx, cancelledAtEnding),
			Error:            fmt.Errorf("workspace preparation: execution environment: %w", envErr),
			AgentAdapter:     agentKind,
			Attempt:          attempt,
			SSHHost:          deps.SSHHost,
			Usage:            localUsage,
			UsageMeasured:    localMeasured,
			UnaccountedTurns: localUnaccounted,
			ModelName:        localModelName,
			APIRequestCount:  localRequestCount,
		})
		return
	}
	// The workspace's environment is released on every exit from here
	// on, a failed preparation included: it may have started an
	// instance before failing.
	if pathResult, pathErr := workspace.ComputePath(cfg.Workspace.Root, issue.Identifier); pathErr == nil {
		target := workspace.NewTarget(resolvedEnv, pathResult.Key, pathResult.Path, issue.ID, issue.Identifier)
		releaseTarget = &target
	}

	// A dispatch with no setup hooks gets a scratch directory: no clone,
	// no build. It is prepared like any other, so its execution
	// environment is ready for the session, with the operator's setup
	// hooks left out. A hook-running dispatch runs the full lifecycle.
	afterCreate, beforeRun := cfg.Hooks.AfterCreate, cfg.Hooks.BeforeRun
	// The configured repository is placed in the environment by the same
	// rule: a scratch dispatch gets none.
	var repo Repository
	var repoErr error
	if deps.Posture.RunsSetupHooks() {
		if configuresRepository(cfg.Environment) {
			newRepository := deps.RepositoryFunc
			if newRepository == nil {
				newRepository = repositorySync
			}
			repo, repoErr = newRepository(cfg.Environment, stateDir, logger)
		}
	} else {
		afterCreate, beforeRun = "", ""
	}
	var repoSync workspace.RepositorySync
	if repo != nil {
		repoSync = repo
	}
	if repoErr != nil {
		cancelledAtEnding = ctx.Err() != nil
		report(WorkerResult{
			IssueID:          issue.ID,
			Identifier:       issue.Identifier,
			ExitKind:         exitKindAtEnding(ctx, cancelledAtEnding),
			Error:            fmt.Errorf("workspace preparation: repository: %w", repoErr),
			AgentAdapter:     agentKind,
			Attempt:          attempt,
			SSHHost:          deps.SSHHost,
			Usage:            localUsage,
			UsageMeasured:    localMeasured,
			UnaccountedTurns: localUnaccounted,
			ModelName:        localModelName,
			APIRequestCount:  localRequestCount,
		})
		return
	}
	wsResult, err := workspace.Prepare(ctx, workspace.PrepareParams{
		Root:          cfg.Workspace.Root,
		Identifier:    issue.Identifier,
		IssueID:       issue.ID,
		Attempt:       attemptInt,
		AfterCreate:   afterCreate,
		BeforeRun:     beforeRun,
		HookTimeoutMS: cfg.Hooks.TimeoutMS,
		Logger:        logger,
		SSHHost:       deps.SSHHost,
		Environment:   resolvedEnv,
		Repository:    repoSync,
		// A workspace another kind created is removed by that kind,
		// built from the attempt's environment block with only the
		// kind changed. It is built apart from the shared instance,
		// which keeps serving the configured kind.
		EnvironmentForKind: func(kind string) (environment.Environment, error) {
			envCfg := cfg.Environment
			envCfg.Kind = kind
			return buildEnvironment(envCfg)
		},
		// A reused per-issue directory may hold a stale
		// .sortie/status; clearing it keeps a stale recognized status
		// from ending the run on turn one.
		PreRunFunc: func(wsPath string) {
			workspace.CleanupStatusFile(wsPath, logger)
			workspace.CleanupEvidenceFile(wsPath, logger)
			clearCriteriaFile(wsPath, logger)
		},
	})
	cancelledAtEnding = ctx.Err() != nil
	if err != nil {
		report(WorkerResult{
			IssueID:          issue.ID,
			Identifier:       issue.Identifier,
			ExitKind:         exitKindAtEnding(ctx, cancelledAtEnding),
			Error:            fmt.Errorf("workspace preparation: %w", err),
			AgentAdapter:     agentKind,
			Attempt:          attempt,
			SSHHost:          deps.SSHHost,
			Usage:            localUsage,
			UsageMeasured:    localMeasured,
			UnaccountedTurns: localUnaccounted,
			ModelName:        localModelName,
			APIRequestCount:  localRequestCount,
		})
		return
	}

	workspacePath = wsResult.Path
	workspaceEnv = resolvedEnv
	workspaceInstance = wsResult.Instance
	wsTarget := workspace.NewTarget(workspaceEnv, wsResult.Key, wsResult.Path, issue.ID, issue.Identifier)
	// A named repository is recorded, so the workspace keeps it; the
	// unnamed single repository is the only one there can be.
	if repo != nil && repoName != "" {
		if _, recorded, _ := workspace.ReadRepositoryRecord(wsResult.Path); !recorded {
			if err := workspace.WriteRepositoryRecord(wsResult.Path, workspace.RepositoryRecord{Name: repoName}); err != nil {
				logger.Warn("failed to record the workspace's repository", slog.Any("error", err))
			}
		}
	}
	if repo == nil {
		repoName = ""
	}
	logger.Info("workspace prepared", slog.String("workspace", wsResult.Path), slog.String("repository", repoName))
	if deps.OnWorkspaceReady != nil {
		deps.OnWorkspaceReady(issue.ID, wsResult.Path, repoName)
	}

	// finishWorkspace runs the after_run hook best-effort on every exit path
	// after successful preparation.
	finishWorkspace := func(outcome RunOutcome) {
		// A dispatch with no setup hook has no teardown hook to run.
		if !deps.Posture.RunsSetupHooks() {
			return
		}
		workspace.Finish(ctx, workspace.FinishParams{
			Path:          wsResult.Path,
			Identifier:    issue.Identifier,
			IssueID:       issue.ID,
			Attempt:       attemptInt,
			AfterRun:      cfg.Hooks.AfterRun,
			HookTimeoutMS: cfg.Hooks.TimeoutMS,
			Logger:        logger,
			SSHHost:       deps.SSHHost,
			RunOutcome:    string(outcome),
			Environment:   workspaceEnv,
		})
	}

	if deps.WorkflowPath == "" {
		logger.Debug("skipped mcp config generation, workflow path empty")
	} else {
		execPath, execErr := resolveToolServerBinary(deps.MCPServerBinary)
		if execErr != nil {
			mcpErr := fmt.Errorf("mcp config generation: %w", execErr)
			finishWorkspace(workerRunOutcome(ctx, WorkerExitError, mcpErr, ""))
			report(WorkerResult{
				IssueID:          issue.ID,
				Identifier:       issue.Identifier,
				ExitKind:         WorkerExitError,
				Error:            mcpErr,
				WorkspacePath:    wsResult.Path,
				AgentAdapter:     agentKind,
				Attempt:          attempt,
				SSHHost:          deps.SSHHost,
				Usage:            localUsage,
				UsageMeasured:    localMeasured,
				UnaccountedTurns: localUnaccounted,
				ModelName:        localModelName,
				APIRequestCount:  localRequestCount,
			})
			return
		}

		mcpParams := MCPConfigParams{
			BinaryPath:            execPath,
			WorkflowPath:          deps.WorkflowPath,
			WorkspacePath:         wsResult.Path,
			IssueID:               issue.ID,
			Identifier:            issue.Identifier,
			DBPath:                deps.DBPath,
			DispatchID:            deps.DispatchID,
			Attempt:               attempt,
			AgentKind:             agentKind,
			OperatorMCPConfigPath: deps.AgentSettings.MCPConfigPath,
			HostOnly:              environment.RunsElsewhere(workspaceEnv),
			ProcessEnv:            CollectSortieEnv(),
		}
		generatedPath, genErr := GenerateMCPConfig(mcpParams)
		if genErr != nil {
			mcpErr := fmt.Errorf("mcp config generation: %w", genErr)
			finishWorkspace(workerRunOutcome(ctx, WorkerExitError, mcpErr, ""))
			report(WorkerResult{
				IssueID:          issue.ID,
				Identifier:       issue.Identifier,
				ExitKind:         WorkerExitError,
				Error:            mcpErr,
				WorkspacePath:    wsResult.Path,
				AgentAdapter:     agentKind,
				Attempt:          attempt,
				SSHHost:          deps.SSHHost,
				Usage:            localUsage,
				UsageMeasured:    localMeasured,
				UnaccountedTurns: localUnaccounted,
				ModelName:        localModelName,
				APIRequestCount:  localRequestCount,
			})
			return
		}

		mcpConfigPath = generatedPath
		logger.Info("mcp config written",
			slog.String("mcp_config_path", generatedPath),
			slog.String("agent_kind", agentKind),
			slog.String("operator_mcp_config_path", deps.AgentSettings.MCPConfigPath))
	}

	writeDispatchIdentity := func(sessionID string) {
		if mcpConfigPath == "" || deps.DispatchID == "" {
			return
		}
		if err := workspace.WriteDispatchIdentity(wsResult.Path, workspace.DispatchIdentity{
			DispatchID: deps.DispatchID,
			SessionID:  sessionID,
		}); err != nil {
			logger.Warn("failed to write dispatch identity record", slog.Any("error", err))
		}
	}

	if ctx.Err() != nil {
		finishWorkspace(workerRunOutcome(ctx, WorkerExitCancelled, nil, ""))
		report(WorkerResult{
			IssueID:          issue.ID,
			Identifier:       issue.Identifier,
			ExitKind:         WorkerExitCancelled,
			WorkspacePath:    wsResult.Path,
			AgentAdapter:     agentKind,
			Attempt:          attempt,
			SSHHost:          deps.SSHHost,
			Usage:            localUsage,
			UsageMeasured:    localMeasured,
			UnaccountedTurns: localUnaccounted,
			ModelName:        localModelName,
			APIRequestCount:  localRequestCount,
		})
		return
	}

	remote := strings.TrimSpace(deps.SSHHost) != ""
	var sshEnvNames []string
	if remote && deps.SSHEnvNamesFunc != nil {
		sshEnvNames = deps.SSHEnvNamesFunc(agentKind)
	}

	sessionEnv := sessionEnvParams{
		Issue:         issue,
		DispatchID:    deps.DispatchID,
		Attempt:       attempt,
		Identity:      sessionIdentityFrom(ctx),
		WorkspacePath: wsResult.Path,
		APIURL:        deps.SessionAPIURL,
		Purpose:       sessionPurposeWork,
	}
	params := domain.StartSessionParams{
		WorkspacePath:            wsResult.Path,
		AgentConfig:              toDomainAgentConfig(cfg, agentKind, remote),
		ResumeSessionID:          deps.ResumeSessionID,
		ResumeUsage:              deps.ResumeUsage,
		ResumeUsageByModel:       deps.ResumeUsageByModel,
		SSHHost:                  deps.SSHHost,
		SSHStrictHostKeyChecking: deps.SSHStrictHostKeyChecking,
		SSHEnvNames:              sshEnvNames,
		MCPConfigPath:            mcpConfigPath,
		Settings:                 deps.AgentSettings.Passthrough,
		SessionEnv:               buildSessionEnv(sessionEnv),
		// An environment that runs the workspace elsewhere carries the
		// session there; the credential check below shares it.
		Carrier: wsTarget.LaunchCarrier(),
		// The host prefix wraps the session launch and the credential
		// check on this host; hooks, verification, triage, and git
		// inspection run without it.
		HostPrefix: slices.Clone(cfg.Environment.HostPrefix),
	}
	verificationParams := params
	sessionEnv.Purpose = sessionPurposeCredentialCheck
	verificationParams.SessionEnv = buildSessionEnv(sessionEnv)

	cacheKey, cacheKeyed = verificationKeyFor(agentKind, params)
	var provenAt time.Time
	var verificationSkipped bool
	// A remote job's stdio flow carries the one session of its attempt,
	// so no credential check runs ahead of it.
	oneSession := isRemoteKind(cfg.Environment)
	if oneSession {
		cacheKeyed = false
		verificationSkipped = true
	} else if cacheKeyed {
		provenAt, verificationSkipped = deps.VerificationCache.fresh(cacheKey, time.Now())
	}

	if !verificationSkipped {
		deps.OnEvent(issue.ID, domain.AgentEvent{
			Type:      domain.EventNotification,
			Timestamp: time.Now().UTC(),
			Message:   "verifying the agent credential",
		})
	}

	relayVerificationEvent := func(event domain.AgentEvent) {
		foldRelayedEvent(event)
		relayType := domain.EventNotification
		var model string
		if event.Type == domain.EventTokenUsage {
			relayType = domain.EventTokenUsage
			model = event.Model
		}
		deps.OnEvent(issue.ID, domain.AgentEvent{
			Type:         relayType,
			Timestamp:    event.Timestamp,
			Message:      "verifying the agent credential",
			Usage:        event.Usage,
			UsageByModel: maps.Clone(event.UsageByModel),
			Model:        model,
		})
	}

	if handoffEvidencePolicy != config.HandoffEvidenceOff {
		baseline, baselineErr := wsTarget.CaptureHandoffEvidenceBaseline(ctx)
		if baselineErr != nil {
			handoffEvidenceBaselineErr = baselineErr
		} else {
			handoffEvidenceBaseline = &baseline
		}
	}

	redact.AddEnviron(config.DotEnvEntries())

	var verificationSpend domain.TokenUsage
	var verificationUsageByModel map[string]domain.TokenUsage
	if oneSession {
		logger.Info("agent credential verification skipped: the remote job carries one session")
	} else if verificationSkipped {
		logger.Info("agent credential verification skipped", slog.Time("proven_at", provenAt.UTC()))
	} else {
		verificationStarted := time.Now()
		verificationResult, verificationErr := agentcore.VerifyCredential(ctx, deps.AgentAdapter, agentcore.CredentialVerification{
			Session:   verificationParams,
			Issue:     issue,
			TurnBound: time.Duration(effectiveTurnTimeoutMS(cfg.Agent.TurnTimeoutMS)) * time.Millisecond,
			StopBound: stopSessionDeadline(cfg),
			OnRequest: func() { localMeasured = false },
			OnEvent:   relayVerificationEvent,
			Logger:    logger,
		})
		cancelledAtEnding = ctx.Err() != nil

		foldTurnResult(verificationResult)

		verificationSpend = localLastUsage
		verificationUsageByModel = maps.Clone(localUsageByModel)

		if verificationErr != nil {
			startErr := fmt.Errorf("agent session start: %w", verificationErr)
			finishWorkspace(workerRunOutcome(ctx, exitKindAtEnding(ctx, cancelledAtEnding), startErr, ""))
			report(WorkerResult{
				IssueID:          issue.ID,
				Identifier:       issue.Identifier,
				ExitKind:         exitKindAtEnding(ctx, cancelledAtEnding),
				Error:            startErr,
				StartupError:     verificationErr,
				WorkspacePath:    wsResult.Path,
				AgentAdapter:     agentKind,
				Attempt:          attempt,
				SSHHost:          deps.SSHHost,
				Usage:            localUsage,
				UsageMeasured:    localMeasured,
				UnaccountedTurns: localUnaccounted,
				ModelName:        localModelName,
				APIRequestCount:  localRequestCount,
			})
			return
		}

		logger.Info("agent credential verified", slog.Int64("duration_ms", time.Since(verificationStarted).Milliseconds()))
		if cacheKeyed && !cancelledAtEnding {
			deps.VerificationCache.record(cacheKey, time.Now())
		}
	}

	session, err = deps.AgentAdapter.StartSession(ctx, params)
	cancelledAtEnding = ctx.Err() != nil
	if err != nil {
		startErr := fmt.Errorf("agent session start: %w", err)
		finishWorkspace(workerRunOutcome(ctx, exitKindAtEnding(ctx, cancelledAtEnding), startErr, ""))
		report(WorkerResult{
			IssueID:          issue.ID,
			Identifier:       issue.Identifier,
			ExitKind:         exitKindAtEnding(ctx, cancelledAtEnding),
			Error:            startErr,
			StartupError:     err,
			WorkspacePath:    wsResult.Path,
			AgentAdapter:     agentKind,
			Attempt:          attempt,
			SSHHost:          deps.SSHHost,
			Usage:            localUsage,
			UsageMeasured:    localMeasured,
			UnaccountedTurns: localUnaccounted,
			ModelName:        localModelName,
			APIRequestCount:  localRequestCount,
		})
		return
	}

	sessionStarted = true
	logger = logging.WithSession(logger, session.ID)
	logger.Info("agent session started")

	acceptedSessionID = session.ID
	writeDispatchIdentity(acceptedSessionID)

	sessionStartedAt = time.Now().UTC()

	maxTurns := cfg.Agent.TurnLimit()
	if cfg.Agent.MaxTurns < 1 {
		logger.Warn("clamped agent max_turns to 1", slog.Int("configured_max_turns", cfg.Agent.MaxTurns))
	}
	maxNoOpTurns := cfg.Agent.MaxConsecutiveNoOpTurns
	turnNumber := 1
	activeStates := cfg.Tracker.ActiveStates
	stageCtx := stageRenderFrom(ctx)
	stageOption := prompt.WithStage(stageCtx)
	firstTurnOptions := []prompt.RenderOption{stageOption}
	if parkContext, ok := parkRenderFrom(ctx); ok {
		firstTurnOptions = append(firstTurnOptions, prompt.WithPark(parkContext))
	}

	ruleName := sessionIdentityFrom(ctx).RuleName
	if ruleName == "" {
		ruleName = stageCtx.Current
	}
	var baseBranch string
	if repoCfg := cfg.Environment.RepositorySet().Repository; repoCfg != nil {
		baseBranch = repoCfg.Base
	}
	var remoteProbe func(context.Context) (dataplane.WorkspaceProbe, bool)
	var seedCommit string
	if ra, ok := workspaceEnv.(*remoteAttempt); ok {
		remoteProbe = ra.probeWorkspace
		seedCommit = ra.seedCommit()
	}
	contMonitor := newContinuationMonitor(continuationMonitorParams{
		Target:           wsTarget,
		WorkspacePath:    wsResult.Path,
		BaseBranch:       baseBranch,
		IsCriteriaReview: deps.ReactionKind == "" && isGateRule(cfg.Dispatch, ruleName),
		RemoteProbe:      remoteProbe,
		SeedCommit:       seedCommit,
		Logger:           logger,
	})

	publishWorkerState := func(turn int) error {
		if mcpConfigPath == "" {
			return nil
		}
		return writeWorkerState(wsResult.Path, workerState{
			TurnNumber: turn,
			MaxTurns:   maxTurns,
			Attempt:    attempt,
			StartedAt:  sessionStartedAt.Format(time.RFC3339Nano),
		}.withTokens(localUsage, localMeasured))
	}

	acceptSessionID := func(id string) bool {
		if id == "" || id == acceptedSessionID {
			return false
		}
		previous := acceptedSessionID
		logger.Info("agent session id accepted",
			slog.String("previous_session_id", previous),
			slog.String("accepted_session_id", id),
		)
		acceptedSessionID = id
		return true
	}

	relayTurnEvent := func(event domain.AgentEvent) {
		contMonitor.observeEvent(event)
		event.Usage = applyUsageOffset(event.Usage, verificationSpend)
		if event.UsageByModel != nil {
			event.UsageByModel = agentcore.AddUsageByModel(event.UsageByModel, verificationUsageByModel)
		}
		if foldRelayedEvent(event) {
			if err := publishWorkerState(turnNumber); err != nil {
				logger.Warn("failed to write status state file on token event", slog.Any("error", err))
			}
		}
		if event.Type == domain.EventSessionStarted && event.SessionID != "" {
			acceptSessionID(event.SessionID)
			writeDispatchIdentity(acceptedSessionID)
		}
		deps.OnEvent(issue.ID, event)
	}

	// An adapter may report a session's only measurement here rather than
	// through an event; on the last turn no later write would carry it, so
	// the file would keep denying a measurement that exists.
	handleTurnResult := func(result domain.TurnResult) {
		resumeUsage = result.ResumeUsage
		resumeUsageByModel = result.ResumeUsageByModel
		result.Usage = applyUsageOffset(result.Usage, verificationSpend)
		if foldTurnResult(result) {
			if err := publishWorkerState(turnNumber); err != nil {
				logger.Warn("failed to write status state file after turn result", slog.Any("error", err))
			}
		}
		if acceptSessionID(result.SessionID) {
			writeDispatchIdentity(acceptedSessionID)
		}
	}

	// pendingSoftStopReason holds the recognized status token once a
	// post-turn read admits one, so the single post-loop teardown can report
	// it after self-review has had a chance to run.
	var pendingSoftStopReason string

	// pendingSoftStopStatement is the statement of the read that produced
	// pendingSoftStopReason, and is zero whenever that reason is empty.
	var pendingSoftStopStatement workspace.StatusStatement

	if err := publishWorkerState(0); err != nil {
		logger.Warn("failed to write status state file at session start", slog.Any("error", err))
	}

	var presentedComments map[string][]string

	continuation := deps.ContinuationContext
	if continuation == nil {
		continuation = ContinuationFromContext(ctx)
	}

	skipTurns := false
	if deps.Adopted != nil {
		turnNumber, skipTurns = deps.Adopted.resume(&turnsCompleted, &turnsStarted, maxTurns)
		presentedComments = adoptedPresentedComments(deps.ReactionKind, tmpl, issue.ToTemplateMap(), attemptInt, maxTurns, continuation, firstTurnOptions)
	}

	// A pull request suggestion already in the workspace, as a reused
	// directory may hold, is not this run's: only one the run writes, or
	// changes, ends it.
	suggestionBefore := pullRequestSuggestion(wsResult.Path)

	if !skipTurns && (maxTurns > 1 || maxNoOpTurns == 1) {
		contMonitor.captureBaseline(ctx)
	}
	var lastContinuation *prompt.ContinuationState

	for !skipTurns {
		if ctx.Err() != nil {
			stopSessionBestEffort(ctx, deps.AgentAdapter, session, cfg, logger)
			finishWorkspace(workerRunOutcome(ctx, WorkerExitCancelled, nil, ""))
			report(WorkerResult{
				IssueID:            issue.ID,
				Identifier:         issue.Identifier,
				ExitKind:           WorkerExitCancelled,
				TurnsCompleted:     turnsCompleted,
				TurnsStarted:       turnsStarted,
				WorkspacePath:      wsResult.Path,
				AgentAdapter:       agentKind,
				Attempt:            attempt,
				SSHHost:            deps.SSHHost,
				ObservedIssueState: observedIssueState,
				Usage:              localUsage,
				UsageMeasured:      localMeasured,
				UnaccountedTurns:   localUnaccounted,
				ModelName:          localModelName,
				APIRequestCount:    localRequestCount,
			})
			return
		}

		issueMap := issue.ToTemplateMap()
		var rendered string
		var err error
		switch {
		case deps.ReactionKind != "":
			rendered, err = prompt.BuildReactionTurnPrompt(tmpl, issueMap, attemptInt, turnNumber, maxTurns, continuation, stageOption)
			if turnNumber == 1 {
				presentedComments = carriedCommentIDs(continuation)
			}
		case turnNumber == 1:
			rendered, presentedComments, err = renderFirstTurnPrompt(tmpl, issueMap, attemptInt, maxTurns, continuation, firstTurnOptions...)
		default:
			rendered, err = prompt.BuildTurnPromptWithContinuation(tmpl, issueMap, attemptInt, turnNumber, maxTurns, lastContinuation, stageOption)
		}
		cancelledAtEnding = ctx.Err() != nil
		if err != nil {
			renderErr := fmt.Errorf("prompt render (turn %d): %w", turnNumber, err)
			stopSessionBestEffort(ctx, deps.AgentAdapter, session, cfg, logger)
			finishWorkspace(workerRunOutcome(ctx, exitKindAtEnding(ctx, cancelledAtEnding), renderErr, ""))
			report(WorkerResult{
				IssueID:            issue.ID,
				Identifier:         issue.Identifier,
				ExitKind:           exitKindAtEnding(ctx, cancelledAtEnding),
				Error:              renderErr,
				TurnsCompleted:     turnsCompleted,
				TurnsStarted:       turnsStarted,
				WorkspacePath:      wsResult.Path,
				AgentAdapter:       agentKind,
				Attempt:            attempt,
				SSHHost:            deps.SSHHost,
				ObservedIssueState: observedIssueState,
				Usage:              localUsage,
				UsageMeasured:      localMeasured,
				UnaccountedTurns:   localUnaccounted,
				ModelName:          localModelName,
				APIRequestCount:    localRequestCount,
			})
			return
		}

		if turnNumber == 1 {
			if failure, ok := failureRenderFrom(ctx); ok {
				rendered += "\n\n" + failure.Section()
			}
			switch {
			case deps.AgentToolChannelFunc == nil:
				logger.Warn("tool channel unknown for agent kind, withholding tool advertisement",
					slog.String("agent_kind", agentKind))
			case !deps.AgentToolChannelFunc(agentKind) || session.NoToolChannel:
				logger.Info("no tool execution channel for this session, withholding tool advertisement",
					slog.String("agent_kind", agentKind))
			default:
				if deps.SessionToolRegistryFunc != nil {
					sessionReg, err := deps.SessionToolRegistryFunc(ctx, issue.ID, wsResult.Path)
					if err != nil {
						logger.Warn("failed to build session tool advertisement", slog.Any("error", err))
					} else if sessionReg != nil && sessionReg.Len() > 0 {
						rendered += "\n\n" + buildToolAdvertisement(sessionReg, cfg.Tracker.Project)
					}
				} else if deps.ToolRegistry != nil && deps.ToolRegistry.Len() > 0 {
					rendered += "\n\n" + buildToolAdvertisement(deps.ToolRegistry, cfg.Tracker.Project)
				}
			}
			rendered += "\n\n" + prompt.RuntimeStatusSuffix
		}

		// A skipped verification never flipped the mark, and a run under
		// arrival none would otherwise report a measured zero.
		if verificationSkipped && turnNumber == 1 {
			localMeasured = false
		}

		logger.Info("turn started", slog.Int("turn_number", turnNumber), slog.Int("max_turns", maxTurns))
		turnsStarted++
		if deps.OnTurnStarted != nil {
			deps.OnTurnStarted(issue.ID, turnsStarted)
		}

		writeDispatchIdentity(acceptedSessionID)

		if err := publishWorkerState(turnNumber); err != nil {
			logger.Warn("failed to write status state file at turn start",
				slog.Int("turn_number", turnNumber),
				slog.Any("error", err),
			)
		}

		contMonitor.beginTurn()
		turnResult, err := runBoundedTurn(ctx, deps.AgentAdapter, session, domain.RunTurnParams{
			Prompt:  rendered,
			Issue:   issue,
			OnEvent: relayTurnEvent,
		}, cfg.Agent.TurnTimeoutMS, logger, slog.Int("turn_number", turnNumber))
		cancelledAtEnding = ctx.Err() != nil

		handleTurnResult(turnResult)

		if err != nil {
			turnErr := fmt.Errorf("agent turn %d: %w", turnNumber, err)
			stopSessionBestEffort(ctx, deps.AgentAdapter, session, cfg, logger)
			finishWorkspace(workerRunOutcome(ctx, exitKindAtEnding(ctx, cancelledAtEnding), turnErr, ""))
			report(WorkerResult{
				IssueID:            issue.ID,
				Identifier:         issue.Identifier,
				ExitKind:           exitKindAtEnding(ctx, cancelledAtEnding),
				Error:              turnErr,
				TurnsCompleted:     turnsCompleted,
				TurnsStarted:       turnsStarted,
				WorkspacePath:      wsResult.Path,
				AgentAdapter:       agentKind,
				Attempt:            attempt,
				SSHHost:            deps.SSHHost,
				ObservedIssueState: observedIssueState,
				Usage:              localUsage,
				UsageMeasured:      localMeasured,
				UnaccountedTurns:   localUnaccounted,
				ModelName:          localModelName,
				APIRequestCount:    localRequestCount,
			})
			return
		}

		if isTurnSuccess(turnResult.ExitReason) && !cancelledAtEnding {
			workingTurnProven = true
			if cacheKeyed {
				deps.VerificationCache.record(cacheKey, time.Now())
			}
		}

		turnsCompleted++
		logger.Info("turn completed", slog.Int("turn_number", turnNumber), slog.Int("max_turns", maxTurns))

		// Non-success exit reasons (timeout, max_tokens, etc.) are terminal.
		if !isTurnSuccess(turnResult.ExitReason) {
			turnErr := fmt.Errorf("agent turn %d ended: %s", turnNumber, turnResult.ExitReason)
			stopSessionBestEffort(ctx, deps.AgentAdapter, session, cfg, logger)
			finishWorkspace(workerRunOutcome(ctx, exitKindAtEnding(ctx, cancelledAtEnding), turnErr, ""))
			logger.Warn("turn exit reason indicates failure",
				slog.Int("turn_number", turnNumber),
				slog.Any("exit_reason", turnResult.ExitReason),
			)
			report(WorkerResult{
				IssueID:            issue.ID,
				Identifier:         issue.Identifier,
				ExitKind:           exitKindAtEnding(ctx, cancelledAtEnding),
				Error:              turnErr,
				TurnsCompleted:     turnsCompleted,
				TurnsStarted:       turnsStarted,
				WorkspacePath:      wsResult.Path,
				AgentAdapter:       agentKind,
				Attempt:            attempt,
				SSHHost:            deps.SSHHost,
				ObservedIssueState: observedIssueState,
				Usage:              localUsage,
				UsageMeasured:      localMeasured,
				UnaccountedTurns:   localUnaccounted,
				ModelName:          localModelName,
				APIRequestCount:    localRequestCount,
			})
			return
		}

		// A remote run's agent writes its files in the worker's machine:
		// they are brought here before the turn's files are read.
		if remote, ok := repo.(*remoteRepository); ok {
			remote.syncSortieFiles(runContextFrom(ctx), wsResult.Path)
		}

		// Read the A2O status file to detect agent-reported blockage before
		// a wasted tracker call. A recognized signal leaves the loop so the
		// single post-loop teardown is the only exit path.
		statusFile := workspace.ReadStatusFile(wsResult.Path, logger)
		if statusFile.Signal.IsRecognized() {
			pendingSoftStopReason = string(statusFile.Signal)
			pendingSoftStopStatement = statusFile.Statement
			break
		}

		// A criteria verdict is the review's last word: the turn that
		// recorded it ends the run, which hands the verdict to the review
		// gate instead of sending the same prompt again.
		if criteriaRecorded(wsResult.Path) {
			logger.Info("agent recorded its criteria verdict, exiting worker", slog.Int("turns_completed", turnsCompleted))
			break
		}

		// The agent writes its pull request suggestion when it has
		// finished: the turn that wrote it ends the run.
		if s := pullRequestSuggestion(wsResult.Path); s != nil && !bytes.Equal(s, suggestionBefore) {
			logger.Info("agent wrote its pull request suggestion, exiting worker", slog.Int("turns_completed", turnsCompleted))
			break
		}

		// A dispatch that does not drive issue state skips the per-turn
		// refresh and its active-state gate, resting only on max_turns or the
		// agent's own .sortie/status signal.
		if deps.Posture.DrivesIssueState() {
			refreshed, err := deps.TrackerAdapter.FetchIssueStatesByIDs(runContextFrom(ctx), []string{issue.ID})
			cancelledAtEnding = ctx.Err() != nil
			if err != nil {
				refreshErr := fmt.Errorf("issue state refresh (turn %d): %w", turnNumber, err)
				stopSessionBestEffort(ctx, deps.AgentAdapter, session, cfg, logger)
				finishWorkspace(workerRunOutcome(ctx, exitKindAtEnding(ctx, cancelledAtEnding), refreshErr, ""))
				report(WorkerResult{
					IssueID:            issue.ID,
					Identifier:         issue.Identifier,
					ExitKind:           exitKindAtEnding(ctx, cancelledAtEnding),
					Error:              refreshErr,
					TurnsCompleted:     turnsCompleted,
					TurnsStarted:       turnsStarted,
					WorkspacePath:      wsResult.Path,
					AgentAdapter:       agentKind,
					Attempt:            attempt,
					SSHHost:            deps.SSHHost,
					ObservedIssueState: observedIssueState,
					Usage:              localUsage,
					UsageMeasured:      localMeasured,
					UnaccountedTurns:   localUnaccounted,
					ModelName:          localModelName,
					APIRequestCount:    localRequestCount,
				})
				return
			}

			// An empty state may be a label edit in flight; reconcile alone
			// stops a run whose issue lost its state label.
			if stateStr, ok := refreshed[issue.ID]; ok && stateStr != "" {
				issue.State = stateStr
				observedIssueState = stateStr
			}

			logger.Info("issue state refreshed", slog.String("refreshed_state", issue.State))

			if !isActiveState(issue.State, activeStates) {
				break
			}
		}

		if turnNumber < maxTurns || contMonitor.couldTripOnThisTurn(maxNoOpTurns) {
			nextState, tripped := contMonitor.endTurn(runContextFrom(ctx), turnNumber, maxTurns, maxNoOpTurns)
			if tripped {
				reason := noOpThrashReason(nextState.ConsecutiveNoOpTurns, maxNoOpTurns)
				noOpErr := fmt.Errorf("agent turn %d: %w", turnNumber, &domain.AgentError{
					Kind:    domain.ErrTurnIncomplete,
					Message: reason,
				})
				cancelledAtEnding = ctx.Err() != nil
				stopSessionBestEffort(ctx, deps.AgentAdapter, session, cfg, logger)
				finishWorkspace(workerRunOutcome(ctx, exitKindAtEnding(ctx, cancelledAtEnding), noOpErr, ""))
				logger.Warn("no-op thrash circuit-breaker tripped, exiting worker",
					slog.Int("turn_number", turnNumber),
					slog.Int("max_turns", maxTurns),
					slog.Int("consecutive_no_op_turns", nextState.ConsecutiveNoOpTurns),
					slog.Int("max_consecutive_no_op_turns", maxNoOpTurns),
					slog.String("reason", reason),
				)
				report(WorkerResult{
					IssueID:            issue.ID,
					Identifier:         issue.Identifier,
					ExitKind:           exitKindAtEnding(ctx, cancelledAtEnding),
					Error:              noOpErr,
					TurnsCompleted:     turnsCompleted,
					TurnsStarted:       turnsStarted,
					WorkspacePath:      wsResult.Path,
					AgentAdapter:       agentKind,
					Attempt:            attempt,
					SSHHost:            deps.SSHHost,
					ObservedIssueState: observedIssueState,
					Usage:              localUsage,
					UsageMeasured:      localMeasured,
					UnaccountedTurns:   localUnaccounted,
					ModelName:          localModelName,
					APIRequestCount:    localRequestCount,
				})
				return
			}
			lastContinuation = &nextState
		}

		if turnNumber >= maxTurns {
			break
		}

		turnNumber++
	}

	// Self-review phase: verify and iterate before final exit, on freshly
	// reloaded config. A pending status reason admits the phase only when it
	// is empty or names the completion signal; a pending blocked reason
	// skips it.
	reviewCfg := deps.ConfigFunc()
	var reviewMeta *domain.ReviewMetadata
	var phaseErr error
	var phaseCut bool

	signalAdmits := pendingSoftStopReason == "" ||
		pendingSoftStopReason == string(workspace.StatusNeedsHumanReview) ||
		pendingSoftStopReason == string(workspace.StatusNoChangeNeeded)
	selfReviewAdmitted := reviewCfg.SelfReview.Enabled && isActiveState(issue.State, activeStates) && deps.Posture.DrivesIssueState() && signalAdmits &&
		(deps.Adopted == nil || !deps.Adopted.SessionEnded)

	if selfReviewAdmitted && ctx.Err() == nil {
		if pendingSoftStopReason != "" {
			logger.Info("agent signaled a status admitting self-review, entering the phase",
				slog.String("status", pendingSoftStopReason),
				slog.Int("turns_completed", turnsCompleted),
			)
			workspace.CleanupStatusFile(wsResult.Path, logger)
		}
		var phaseStatus workspace.StatusFile
		reviewMeta, phaseStatus, cancelledAtEnding, phaseErr = runSelfReviewLoop(ctx, RunSelfReviewParams{
			Session:       session,
			Issue:         issue,
			WorkspacePath: wsResult.Path,
			Target:        wsTarget,
			Config:        reviewCfg.SelfReview,
			AgentAdapter:  deps.AgentAdapter,
			OnEvent: func(_ string, event domain.AgentEvent) {
				relayTurnEvent(event)
			},
			OnTurnResult: handleTurnResult,
			OnProgress:   deps.OnProgress,
			OnTurnStarted: func() {
				turnsStarted++
				writeDispatchIdentity(acceptedSessionID)
				if deps.OnTurnStarted != nil {
					deps.OnTurnStarted(issue.ID, turnsStarted)
				}
			},
			Logger:         logger,
			Metrics:        deps.Metrics,
			TurnsCompleted: &turnsCompleted,
			TurnTimeoutMS:  cfg.Agent.TurnTimeoutMS,
		})
		// A blocked signal read inside the phase becomes the run's soft-stop
		// reason unconditionally, together with its statement.
		if phaseStatus.Signal == workspace.StatusBlocked {
			pendingSoftStopReason = string(workspace.StatusBlocked)
			pendingSoftStopStatement = phaseStatus.Statement
		}
		pendingSoftStopReason = retractUnconfirmedNoChangeDeclaration(pendingSoftStopReason, reviewMeta, logger)
		if pendingSoftStopReason == "" {
			pendingSoftStopStatement = workspace.StatusStatement{}
		}
		phaseCut = phaseErr == nil && cancelledAtEnding
	} else if selfReviewAdmitted {
		phaseCut = true
	} else if pendingSoftStopReason != "" {
		logger.Info("agent signaled status, exiting worker",
			slog.String("status", pendingSoftStopReason),
			slog.Int("turns_completed", turnsCompleted),
		)
	}

	selfReviewStatus := "disabled"
	selfReviewSummaryPath := ""
	if reviewMeta != nil {
		switch {
		case reviewMeta.FinalVerdict == "pass":
			selfReviewStatus = "passed"
		case reviewMeta.CapReached:
			selfReviewStatus = "cap_reached"
		default:
			selfReviewStatus = "error"
		}
		if f, summaryErr := workspacekit.OpenSortieFile(wsResult.Path, "review_summary.md"); summaryErr == nil {
			_ = f.Close() //nolint:errcheck // the handle only confirms the summary is readable; nothing is read from it here
			selfReviewSummaryPath = filepath.Join(wsResult.Path, workspacekit.SortieDir, "review_summary.md")
		}
	}

	// A self-review turn's deadline expiry fails the attempt. Teardown here
	// mirrors the normal exit's, carrying the phase's own status and summary
	// path rather than the empty values finishWorkspace() would pass.
	if phaseErr != nil {
		stopSessionBestEffort(ctx, deps.AgentAdapter, session, cfg, logger)
		if deps.Posture.RunsSetupHooks() {
			workspace.Finish(ctx, workspace.FinishParams{
				Path:                  wsResult.Path,
				Identifier:            issue.Identifier,
				IssueID:               issue.ID,
				Attempt:               attemptInt,
				AfterRun:              cfg.Hooks.AfterRun,
				HookTimeoutMS:         cfg.Hooks.TimeoutMS,
				Logger:                logger,
				SSHHost:               deps.SSHHost,
				SelfReviewStatus:      selfReviewStatus,
				SelfReviewSummaryPath: selfReviewSummaryPath,
				RunOutcome:            string(workerRunOutcome(ctx, exitKindAtEnding(ctx, cancelledAtEnding), phaseErr, "")),
				Environment:           workspaceEnv,
			})
		}
		report(WorkerResult{
			IssueID:            issue.ID,
			Identifier:         issue.Identifier,
			ExitKind:           exitKindAtEnding(ctx, cancelledAtEnding),
			Error:              phaseErr,
			ReviewMetadata:     reviewMeta,
			TurnsCompleted:     turnsCompleted,
			TurnsStarted:       turnsStarted,
			WorkspacePath:      wsResult.Path,
			AgentAdapter:       agentKind,
			Attempt:            attempt,
			SSHHost:            deps.SSHHost,
			ObservedIssueState: observedIssueState,
			Usage:              localUsage,
			UsageMeasured:      localMeasured,
			UnaccountedTurns:   localUnaccounted,
			ModelName:          localModelName,
			APIRequestCount:    localRequestCount,
		})
		return
	}

	// A ceiling stop that cut the phase short, or kept it from starting,
	// exits as a ceiling stop; any other cancellation falls through below.
	if phaseCut && errors.Is(context.Cause(ctx), errCeilingStop) {
		stopSessionBestEffort(ctx, deps.AgentAdapter, session, cfg, logger)
		if deps.Posture.RunsSetupHooks() {
			workspace.Finish(ctx, workspace.FinishParams{
				Path:                  wsResult.Path,
				Identifier:            issue.Identifier,
				IssueID:               issue.ID,
				Attempt:               attemptInt,
				AfterRun:              cfg.Hooks.AfterRun,
				HookTimeoutMS:         cfg.Hooks.TimeoutMS,
				Logger:                logger,
				SSHHost:               deps.SSHHost,
				SelfReviewStatus:      selfReviewStatus,
				SelfReviewSummaryPath: selfReviewSummaryPath,
				RunOutcome:            string(workerRunOutcome(ctx, WorkerExitCancelled, nil, "")),
				Environment:           workspaceEnv,
			})
		}
		report(WorkerResult{
			IssueID:            issue.ID,
			Identifier:         issue.Identifier,
			ExitKind:           WorkerExitCancelled,
			ReviewMetadata:     reviewMeta,
			TurnsCompleted:     turnsCompleted,
			TurnsStarted:       turnsStarted,
			WorkspacePath:      wsResult.Path,
			AgentAdapter:       agentKind,
			Attempt:            attempt,
			SSHHost:            deps.SSHHost,
			ObservedIssueState: observedIssueState,
			Usage:              localUsage,
			UsageMeasured:      localMeasured,
			UnaccountedTurns:   localUnaccounted,
			ModelName:          localModelName,
			APIRequestCount:    localRequestCount,
		})
		return
	}

	stopSessionBestEffort(ctx, deps.AgentAdapter, session, cfg, logger)
	declared := declaredToken(pendingSoftStopReason != "", pendingSoftStopReason)
	if deps.Posture.RunsSetupHooks() {
		workspace.Finish(ctx, workspace.FinishParams{
			Path:                  wsResult.Path,
			Identifier:            issue.Identifier,
			IssueID:               issue.ID,
			Attempt:               attemptInt,
			AfterRun:              cfg.Hooks.AfterRun,
			HookTimeoutMS:         cfg.Hooks.TimeoutMS,
			Logger:                logger,
			SSHHost:               deps.SSHHost,
			SelfReviewStatus:      selfReviewStatus,
			SelfReviewSummaryPath: selfReviewSummaryPath,
			RunOutcome:            string(workerRunOutcome(ctx, WorkerExitNormal, nil, declared)),
			Environment:           workspaceEnv,
		})
	}

	// The committed work leaves the environment after after_run and
	// before the exit report, whose handling makes the tracker handoff,
	// and before the environment is released. A failed export fails the
	// run, so no handoff happens without the work upstream.
	var exportedCommit string
	var exportAttempted bool
	if repo != nil {
		exportAttempted = true
		var exportErr error
		if ctx.Err() != nil {
			exportErr = &ExportError{Err: fmt.Errorf("run stopped before the export: %w", context.Cause(ctx))}
		} else {
			exportedCommit, exportErr = exportIssueBranch(ctx, exportParams{
				Repo:        repo,
				Env:         workspaceEnv,
				Workspace:   wsTarget.Workspace,
				Issue:       issue,
				PullRequest: pullRequestTargetFor(cfg, deps.PullRequestOpenerFunc),
				Logger:      logger,
			})
		}
		if exportErr != nil {
			cancelledAtEnding = ctx.Err() != nil
			report(WorkerResult{
				IssueID:            issue.ID,
				Identifier:         issue.Identifier,
				ExitKind:           exitKindAtEnding(ctx, cancelledAtEnding),
				Error:              exportErr,
				ReviewMetadata:     reviewMeta,
				TurnsCompleted:     turnsCompleted,
				TurnsStarted:       turnsStarted,
				WorkspacePath:      wsResult.Path,
				AgentAdapter:       agentKind,
				Attempt:            attempt,
				SSHHost:            deps.SSHHost,
				ObservedIssueState: observedIssueState,
				Usage:              localUsage,
				UsageMeasured:      localMeasured,
				UnaccountedTurns:   localUnaccounted,
				ModelName:          localModelName,
				APIRequestCount:    localRequestCount,
			})
			return
		}
	}

	// A remote run's agent wrote its status in the worker's machine, which
	// the export brought back into this workspace with the issue branch:
	// the turns above could not see it.
	if _, remote := repo.(*remoteRepository); remote && pendingSoftStopReason == "" {
		if statusFile := workspace.ReadStatusFile(wsResult.Path, logger); statusFile.Signal.IsRecognized() {
			logger.Info("agent signaled status in the worker's machine",
				slog.String("status", string(statusFile.Signal)))
			pendingSoftStopReason = string(statusFile.Signal)
			pendingSoftStopStatement = statusFile.Statement
		}
	}
	criteriaFile := readCriteriaFile(wsResult.Path, logger)

	logger.Info("worker exiting",
		slog.Any("exit_kind", WorkerExitNormal),
		slog.Int("turns_completed", turnsCompleted),
	)

	var noChange NoChangeVerdict
	if cfg.Tracker.PlanControl() && pendingSoftStopReason == string(workspace.StatusNoChangeNeeded) {
		noChange = confirmNoChange(ctx, deps.TrackerAdapter, repo, wsResult.Path, issue.ID, logger)
	}

	report(WorkerResult{
		NoChange:                     noChange,
		IssueID:                      issue.ID,
		Identifier:                   issue.Identifier,
		ExitKind:                     WorkerExitNormal,
		TurnsCompleted:               turnsCompleted,
		TurnsStarted:                 turnsStarted,
		WorkspacePath:                wsResult.Path,
		HandoffEvidencePolicy:        handoffEvidencePolicy,
		HandoffEvidenceBaseline:      handoffEvidenceBaseline,
		HandoffEvidenceBaselineError: handoffEvidenceBaselineErr,
		AgentAdapter:                 agentKind,
		Attempt:                      attempt,
		SSHHost:                      deps.SSHHost,
		SoftStop:                     pendingSoftStopReason != "",
		SoftStopReason:               pendingSoftStopReason,
		SoftStopStatement:            pendingSoftStopStatement,
		ReviewMetadata:               reviewMeta,
		ObservedIssueState:           observedIssueState,
		Usage:                        localUsage,
		ModelName:                    localModelName,
		APIRequestCount:              localRequestCount,
		UsageMeasured:                localMeasured,
		UnaccountedTurns:             localUnaccounted,
		HandedOffComments:            presentedComments,
		ExportedCommit:               exportedCommit,
		ExportAttempted:              exportAttempted,
		CriteriaFile:                 criteriaFile,
		HandoffParts:                 readHandoffParts(wsResult.Path, logger),
	})
}

// renderFirstTurnPrompt renders the first turn's template output and
// reports, per reaction kind, the comment IDs that output presented to the
// agent. A kind's IDs count as presented when rendering without that
// kind's variable changes the output or fails, because the template then
// showed the list to the agent. The seeded continuation is kept only when
// its render still contains every line of the unseeded render in order;
// otherwise the unseeded render is returned and nothing is presented, since
// a template that switches modes on the seed would lose its task text.
// baseOpts apply to every render, the unseeded probes included.
func renderFirstTurnPrompt(tmpl *prompt.Template, issueMap map[string]any, attempt, maxTurns int, continuation map[string]any, baseOpts ...prompt.RenderOption) (string, map[string][]string, error) {
	render := func(seed map[string]any) (string, error) {
		opts := slices.Clone(baseOpts)
		if seed != nil {
			opts = append(opts, prompt.WithContinuationContext(seed))
		}
		return prompt.BuildTurnPrompt(tmpl, issueMap, attempt, 1, maxTurns, opts...)
	}

	unseeded, err := render(nil)
	if err != nil {
		return "", nil, err
	}
	if continuation == nil {
		return unseeded, nil, nil
	}
	seeded, seededErr := render(continuation)
	if seededErr != nil || !keepsEveryLine(seeded, unseeded) {
		return unseeded, nil, nil
	}
	return seeded, presentedComments(render, seeded, continuation), nil
}

// carriedCommentIDs returns the IDs of the review-family comments that
// continuation carries, by kind. It returns nil when there are none.
func carriedCommentIDs(continuation map[string]any) map[string][]string {
	var carried map[string][]string
	for _, kind := range []string{ReactionKindReview, ReactionKindBotReview} {
		ids := continuationCommentIDs(kind, continuation)
		if len(ids) == 0 {
			continue
		}
		if carried == nil {
			carried = make(map[string][]string)
		}
		carried[kind] = ids
	}
	return carried
}

// presentedComments returns the IDs of the review-family kinds whose
// variable in continuation affects the rendered output. It returns nil when
// no kind qualifies.
func presentedComments(render func(map[string]any) (string, error), rendered string, continuation map[string]any) map[string][]string {
	presented := carriedCommentIDs(continuation)
	for kind := range presented {
		withoutKind := maps.Clone(continuation)
		withoutKind[commentTemplateKey(kind)] = nil
		alternative, err := render(withoutKind)
		if err == nil && alternative == rendered {
			delete(presented, kind)
		}
	}
	if len(presented) == 0 {
		return nil
	}
	return presented
}

// keepsEveryLine reports whether every line of base appears in rendered, in
// the same order, with other lines allowed between them.
func keepsEveryLine(rendered, base string) bool {
	renderedLines := strings.Split(rendered, "\n")
	next := 0
	for line := range strings.SplitSeq(base, "\n") {
		found := false
		for ; next < len(renderedLines); next++ {
			if renderedLines[next] == line {
				found = true
				next++
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// retractUnconfirmedNoChangeDeclaration clears pendingSoftStopReason when it
// declares no change was needed and the self-review phase did not confirm
// it. Confirmation requires exactly one iteration ending on "pass" with no
// failed verification; a phase that ran no verification still confirms. A
// nil reviewMeta (the gate did not admit the run) passes through unchanged.
func retractUnconfirmedNoChangeDeclaration(pendingSoftStopReason string, reviewMeta *domain.ReviewMetadata, logger *slog.Logger) string {
	if pendingSoftStopReason != string(workspace.StatusNoChangeNeeded) {
		return pendingSoftStopReason
	}
	if reviewMeta == nil {
		return pendingSoftStopReason
	}
	for _, iteration := range reviewMeta.Iterations {
		for _, result := range iteration.VerificationResults {
			if result.ExitCode != 0 || result.TimedOut {
				logger.Info("no-change declaration retracted",
					slog.String("cause", "verification"),
					slog.String("command", result.Command),
					slog.Int("exit_code", result.ExitCode),
					slog.Bool("timed_out", result.TimedOut),
				)
				return ""
			}
		}
	}
	if reviewMeta.TotalIterations != 1 || reviewMeta.FinalVerdict != "pass" {
		logger.Info("no-change declaration retracted",
			slog.String("cause", "phase_unconfirmed"),
			slog.Int("iterations", reviewMeta.TotalIterations),
			slog.String("final_verdict", reviewMeta.FinalVerdict),
		)
		return ""
	}
	return pendingSoftStopReason
}

// buildToolAdvertisement formats a Markdown section documenting the
// registry's tools, appended to the first-turn prompt.
func buildToolAdvertisement(reg *domain.ToolRegistry, project string) string {
	var sb strings.Builder
	sb.WriteString("## Available Sortie tools\n\n")
	if project != "" {
		sb.WriteString("All operations are scoped to project: ")
		sb.WriteString(project)
		sb.WriteString("\n\n")
	}

	for _, tool := range reg.List() {
		sb.WriteString("### ")
		sb.WriteString(tool.Name())
		sb.WriteString("\n\n")
		sb.WriteString(tool.Description())
		sb.WriteString("\n\n")
		sb.WriteString("Input schema:\n```json\n")
		sb.Write(tool.InputSchema())
		sb.WriteString("\n```\n\n")
	}

	sb.WriteString("All responses are JSON: {\"success\": true, \"data\": ...} or {\"success\": false, \"error\": {\"kind\": \"...\", \"message\": \"...\"}}.\n")

	return sb.String()
}

// descriptionReadTimeout bounds the one issue read [withDescription] makes.
const descriptionReadTimeout = 15 * time.Second

// withDescription returns issue with its description read from the
// tracker when the candidate carries none. Some adapters leave descriptions
// out of candidate reads (a tracker may serve each description from a
// separate service), and a prompt rendered from such a candidate gives
// the agent the title alone. A failed read keeps the candidate and logs
// a warning, so the run still starts.
func withDescription(ctx context.Context, issue domain.Issue, tracker domain.TrackerAdapter, logger *slog.Logger) domain.Issue {
	if issue.Description != "" || tracker == nil || issue.ID == "" {
		return issue
	}
	readCtx, cancel := context.WithTimeout(ctx, descriptionReadTimeout)
	defer cancel()
	full, err := tracker.FetchIssueByID(readCtx, issue.ID)
	if err != nil {
		logger.Warn("could not read the issue's description; the prompt carries its title only",
			slog.String("issue_id", issue.ID), slog.String("issue_identifier", issue.Identifier), slog.Any("error", err))
		return issue
	}
	issue.Description = full.Description
	return issue
}
