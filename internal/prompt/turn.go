package prompt

import (
	"fmt"
	"strings"
	"time"
)

// DefaultContinuationPrompt is the fallback prompt returned when a
// workflow template produces empty output on a continuation turn
// (turnNumber > 1) and no live [ContinuationState] is supplied. Templates
// that include {{ if .run.is_continuation }} branching provide
// project-specific continuation guidance; this constant covers callers
// without state-aware continuation telemetry.
const DefaultContinuationPrompt = "Continue working on this task. Review the current state of your work, check what remains to be done, and proceed with the next step. If you believe the task is complete, verify your changes and confirm completion."

// ContinuationState describes the preceding turn's telemetry and the
// live workspace state used to synthesize a state-aware continuation
// prompt when a template renders empty output on turnNumber > 1.
type ContinuationState struct {
	// TurnNumber is the upcoming continuation turn number (2..MaxTurns).
	TurnNumber int

	// MaxTurns is the session turn limit.
	MaxTurns int

	// PrevTurnToolCalls is the number of tool calls observed during the
	// preceding turn.
	PrevTurnToolCalls int

	// PrevTurnDuration is the wall-clock duration of the preceding turn.
	PrevTurnDuration time.Duration

	// ConsecutiveNoOpTurns is how many consecutive turns (including the
	// preceding one) produced 0 tool calls, 0 new commits, and 0 file
	// changes.
	ConsecutiveNoOpTurns int

	// IsCriteriaReview reports whether the current stage is a criteria
	// review whose completion marker is .sortie/criteria.json instead of
	// .sortie/pr.json.
	IsCriteriaReview bool

	// WorkspaceKnown is true when workspace git/file state was probed
	// (locally or via a sortie-stdio/3 worker). False degrades gracefully
	// to turn telemetry alone.
	WorkspaceKnown bool

	// CommitsAhead is the number of commits HEAD is ahead of base.
	CommitsAhead int

	// CommitSubjects holds bounded recent commit subject lines ahead of
	// base.
	CommitSubjects []string

	// DirtyFiles holds bounded tracked modified/staged/deleted paths
	// (excluding .sortie/).
	DirtyFiles []string

	// DirtyCount is the total number of dirty tracked files.
	DirtyCount int

	// UntrackedFiles holds bounded untracked file paths (excluding
	// .sortie/).
	UntrackedFiles []string

	// UntrackedCount is the total number of untracked files.
	UntrackedCount int

	// HasPRJSON reports whether .sortie/pr.json exists and is non-empty.
	HasPRJSON bool

	// HasCriteriaJSON reports whether .sortie/criteria.json exists and is
	// non-empty.
	HasCriteriaJSON bool

	// HasStatus reports whether .sortie/status exists and is non-empty.
	HasStatus bool

	// HadWorkspaceDelta reports whether the preceding turn moved HEAD or
	// changed working-tree files relative to the prior turn's snapshot.
	HadWorkspaceDelta bool
}

// RuntimeStatusSuffix is a fixed instruction string appended to the agent
// prompt on the first turn of each worker run. It informs the agent of
// the A2O status-signaling protocol for reporting blocked,
// needs-human-review, or no-change-needed status via the .sortie/status
// file, and asks it to give its reason on the lines after the value.
//
// Continuation turns omit this suffix because the instruction persists
// in the agent's conversation history from turn 1.
const RuntimeStatusSuffix = `If you determine that you cannot make further progress on this task without human
intervention, or if your work is complete and requires human review, or if you
determine that the requested outcome already held and you changed nothing, signal
the orchestrator by running the following, replacing STATUS with exactly one of
the three values below:

    mkdir -p .sortie && echo "STATUS" > .sortie/status

Use "blocked" when you cannot proceed. Use "needs-human-review" when your work is
complete and awaiting review. Use "no-change-needed" when the requested outcome
already held before you started and you made no change to reach it. Do not write
"no-change-needed" if you performed any work. Do not write this file during normal
productive work.

Give your reason on the lines after the value: for "blocked", what you need from a
person; for "no-change-needed", why nothing had to change; for
"needs-human-review", what the reviewer should check. For example:

    mkdir -p .sortie && printf '%s\n' "blocked" "The ticket asks for both soft and hard delete of invoices." "Which one should the API expose?" > .sortie/status

Sortie may publish the reason in its comment on the issue and in operator
notifications, so write it for the people who read the issue, name files by their
path in the repository, never include credentials or other secrets, and keep the
whole file under 1024 bytes.`

// BuildTurnPrompt returns the rendered prompt for a single turn within a
// worker session. turnNumber 1 is the initial turn; turnNumber 2 and above
// are continuation turns. If a continuation turn renders to empty output,
// [DefaultContinuationPrompt] is returned as a fallback.
//
// Safe for concurrent use because the underlying [Template.Render] is safe.
func BuildTurnPrompt(tmpl *Template, issue map[string]any, attempt any, turnNumber, maxTurns int, opts ...RenderOption) (string, error) {
	return BuildTurnPromptWithContinuation(tmpl, issue, attempt, turnNumber, maxTurns, nil, opts...)
}

// BuildTurnPromptWithContinuation behaves like [BuildTurnPrompt], except
// that when a continuation turn (turnNumber > 1) renders to empty output
// and state is non-nil, it synthesizes a state-aware continuation prompt
// via [BuildContinuationPrompt] instead of returning the static
// [DefaultContinuationPrompt].
//
// Safe for concurrent use because the underlying [Template.Render] is safe.
func BuildTurnPromptWithContinuation(tmpl *Template, issue map[string]any, attempt any, turnNumber, maxTurns int, state *ContinuationState, opts ...RenderOption) (string, error) {
	if turnNumber < 1 {
		return "", fmt.Errorf("invalid turn number %d: must be >= 1", turnNumber)
	}

	isContinuation := turnNumber > 1
	rc := RunContext{
		TurnNumber:     turnNumber,
		MaxTurns:       maxTurns,
		IsContinuation: isContinuation,
	}

	rendered, err := tmpl.Render(issue, attempt, rc, opts...)
	if err != nil {
		return "", err
	}

	if isContinuation && strings.TrimSpace(rendered) == "" {
		if state != nil {
			s := *state
			s.TurnNumber = turnNumber
			s.MaxTurns = maxTurns
			return BuildContinuationPrompt(s), nil
		}
		return DefaultContinuationPrompt, nil
	}

	return rendered, nil
}

// BuildContinuationPrompt synthesizes a continuation prompt tailored to
// the preceding turn's telemetry and live workspace state.
func BuildContinuationPrompt(state ContinuationState) string {
	dirtyCount := max(state.DirtyCount, len(state.DirtyFiles))
	untrackedCount := max(state.UntrackedCount, len(state.UntrackedFiles))
	hasDirty := dirtyCount > 0 || untrackedCount > 0

	markerName := "pr.json"
	markerMissing := !state.HasPRJSON
	if state.IsCriteriaReview {
		markerName = "criteria.json"
		markerMissing = !state.HasCriteriaJSON
	}

	var b strings.Builder
	writeTurnTelemetryHeader(&b, state)

	switch {
	case state.WorkspaceKnown && state.CommitsAhead == 0 && hasDirty:
		// Dirty or untracked files with 0 commits ahead.
		b.WriteString("Workspace state: 0 commits ahead of base, with uncommitted changes in the working tree.\n")
		writeChangedFilesSummary(&b, state.DirtyFiles, dirtyCount, state.UntrackedFiles, untrackedCount)
		b.WriteString("\nNext steps: review and finish these changes, run tests to verify them, commit your work with git")
		if state.IsCriteriaReview {
			b.WriteString(" (if edits are expected), and write your verdict to .sortie/")
		} else {
			b.WriteString(", and write .sortie/")
		}
		b.WriteString(markerName)
		b.WriteString(" to finish the run.")

	case state.WorkspaceKnown && state.CommitsAhead > 0 && !hasDirty && markerMissing:
		// Commits ahead > 0 with clean tree and missing completion marker.
		fmt.Fprintf(&b, "Workspace state: %d %s ahead of base, clean working tree, and .sortie/%s has not been written yet.\n",
			state.CommitsAhead, pluralize(state.CommitsAhead, "commit", "commits"), markerName)
		writeCommitSummary(&b, state.CommitSubjects)
		b.WriteString("\nNext steps: verify all acceptance criteria against your committed changes and write .sortie/")
		b.WriteString(markerName)
		if !state.IsCriteriaReview {
			b.WriteString(" (with a short title and body summarizing what changed and how you verified it)")
		}
		b.WriteString(" to complete the run.")

	case state.PrevTurnToolCalls == 0 && !state.HadWorkspaceDelta && (!state.WorkspaceKnown || (state.CommitsAhead == 0 && !hasDirty)):
		// No-op turn with 0 commits ahead and clean working tree (or unknown workspace).
		if state.WorkspaceKnown {
			b.WriteString("Workspace state: 0 commits ahead of base and a clean working tree.\n")
		}
		if state.ConsecutiveNoOpTurns > 1 {
			fmt.Fprintf(&b, "The last %d turns made 0 tool calls and produced no workspace changes.\n", state.ConsecutiveNoOpTurns)
		} else {
			b.WriteString("The previous turn made 0 tool calls and produced no workspace changes.\n")
		}
		if state.IsCriteriaReview {
			b.WriteString("\nTake concrete action now: inspect the branch against every acceptance criterion and write .sortie/")
			b.WriteString(markerName)
			b.WriteString(", or if you cannot proceed without human input, write \"blocked\" with your reason to .sortie/status.")
		} else {
			b.WriteString("\nTake concrete action now: implement the required changes in the workspace, run tests, commit your work, and write .sortie/")
			b.WriteString(markerName)
			b.WriteString(". If you cannot proceed without human input, write \"blocked\" with your reason to .sortie/status; if the requested outcome already holds and nothing needs to change, write \"no-change-needed\" with your explanation to .sortie/status.")
		}

	default:
		// Active progress (tool calls > 0, or commits + dirty files in progress, etc.).
		if state.WorkspaceKnown {
			fmt.Fprintf(&b, "Workspace state: %d %s ahead of base", state.CommitsAhead, pluralize(state.CommitsAhead, "commit", "commits"))
			if hasDirty {
				b.WriteString(", with work in progress in the working tree.\n")
			} else {
				b.WriteString(", clean working tree.\n")
			}
			writeCommitSummary(&b, state.CommitSubjects)
			if hasDirty {
				writeChangedFilesSummary(&b, state.DirtyFiles, dirtyCount, state.UntrackedFiles, untrackedCount)
			}
		}
		b.WriteString("\nContinue cleanly from your current progress without repeating completed work. Verify your changes, commit any remaining edits, and write .sortie/")
		b.WriteString(markerName)
		b.WriteString(" once the task is complete.")
	}

	return b.String()
}

func writeTurnTelemetryHeader(b *strings.Builder, state ContinuationState) {
	if state.TurnNumber > 0 && state.MaxTurns > 0 {
		fmt.Fprintf(b, "Continuation (turn %d of %d). ", state.TurnNumber, state.MaxTurns)
	} else {
		b.WriteString("Continuation. ")
	}
	fmt.Fprintf(b, "Previous turn: %d %s", state.PrevTurnToolCalls, pluralize(state.PrevTurnToolCalls, "tool call", "tool calls"))
	if state.PrevTurnDuration > 0 {
		fmt.Fprintf(b, " in %s", formatContinuationDuration(state.PrevTurnDuration))
	}
	b.WriteString(".\n")
}

func writeCommitSummary(b *strings.Builder, subjects []string) {
	if len(subjects) == 0 {
		return
	}
	b.WriteString("Commits ahead of base:\n")
	for _, subj := range subjects {
		if s := strings.TrimSpace(subj); s != "" {
			b.WriteString("- ")
			b.WriteString(s)
			b.WriteByte('\n')
		}
	}
}

func writeChangedFilesSummary(b *strings.Builder, dirtyFiles []string, dirtyCount int, untrackedFiles []string, untrackedCount int) {
	if dirtyCount > 0 {
		fmt.Fprintf(b, "Modified files (%d):\n", dirtyCount)
		for _, p := range dirtyFiles {
			b.WriteString("- ")
			b.WriteString(p)
			b.WriteByte('\n')
		}
		if extra := dirtyCount - len(dirtyFiles); extra > 0 {
			fmt.Fprintf(b, "- ... and %d more modified %s\n", extra, pluralize(extra, "file", "files"))
		}
	}
	if untrackedCount > 0 {
		fmt.Fprintf(b, "Untracked files (%d):\n", untrackedCount)
		for _, p := range untrackedFiles {
			b.WriteString("- ")
			b.WriteString(p)
			b.WriteByte('\n')
		}
		if extra := untrackedCount - len(untrackedFiles); extra > 0 {
			fmt.Fprintf(b, "- ... and %d more untracked %s\n", extra, pluralize(extra, "file", "files"))
		}
	}
}

func formatContinuationDuration(d time.Duration) string {
	if d < time.Second {
		return "<1s"
	}
	return d.Round(time.Second).String()
}

func pluralize(n int, singular, plural string) string {
	if n == 1 {
		return singular
	}
	return plural
}
