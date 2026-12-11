package orchestrator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sortie-ai/sortie/internal/agent/procutil"
	"github.com/sortie-ai/sortie/internal/dataplane"
	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/environment"
	"github.com/sortie-ai/sortie/internal/prompt"
	"github.com/sortie-ai/sortie/internal/workspace"
	"github.com/sortie-ai/sortie/internal/workspacekit"
)

const (
	// continuationProbeTimeout bounds a single local workspace git probe
	// between turns so an unresponsive repository cannot stall the worker.
	continuationProbeTimeout = 10 * time.Second

	// continuationMaxPaths caps the number of dirty or untracked file
	// paths listed in a synthesized continuation prompt.
	continuationMaxPaths = 20

	// continuationMaxSubjects caps the number of commit subject lines
	// summarized in a synthesized continuation prompt.
	continuationMaxSubjects = 10

	// continuationMaxDiffBytes bounds how much diff output is hashed for
	// per-turn working-tree delta detection.
	continuationMaxDiffBytes = 256 << 10

	// continuationMaxUntrackedHashBytes bounds per-file reads when
	// hashing untracked host files for delta detection.
	continuationMaxUntrackedHashBytes = 64 << 10
)

type workspaceSnapshot struct {
	Known           bool
	HeadSHA         string
	CommitsAhead    int
	CommitSubjects  []string
	DirtyFiles      []string
	DirtyCount      int
	UntrackedFiles  []string
	UntrackedCount  int
	WorktreeDigest  string
	HasPRJSON       bool
	HasCriteriaJSON bool
	HasStatus       bool
}

type continuationMonitorParams struct {
	Target           workspace.Target
	WorkspacePath    string
	BaseBranch       string
	IsCriteriaReview bool
	RemoteProbe      func(ctx context.Context) (dataplane.WorkspaceProbe, bool)
	SeedCommit       string
	Logger           *slog.Logger
	Now              func() time.Time
}

// continuationMonitor tracks per-turn tool telemetry, turn duration,
// live workspace state, and consecutive no-op turns for one worker run.
type continuationMonitor struct {
	target           workspace.Target
	workspacePath    string
	baseBranch       string
	isCriteriaReview bool
	remoteProbe      func(ctx context.Context) (dataplane.WorkspaceProbe, bool)
	logger           *slog.Logger
	now              func() time.Time

	initialHead string
	hasPrevSnap bool
	prevSnap    workspaceSnapshot

	consecutiveNoOp int

	mu            sync.Mutex
	turnStartedAt time.Time
	turnToolCalls int
	seenCallIDs   map[string]struct{}
}

func newContinuationMonitor(p continuationMonitorParams) *continuationMonitor {
	now := p.Now
	if now == nil {
		now = time.Now
	}
	logger := p.Logger
	if logger == nil {
		logger = slog.Default()
	}
	m := &continuationMonitor{
		target:           p.Target,
		workspacePath:    p.WorkspacePath,
		baseBranch:       strings.TrimSpace(p.BaseBranch),
		isCriteriaReview: p.IsCriteriaReview,
		remoteProbe:      p.RemoteProbe,
		logger:           logger,
		now:              now,
	}
	if p.RemoteProbe != nil {
		m.initialHead = strings.TrimSpace(p.SeedCommit)
		m.prevSnap = workspaceSnapshot{Known: true, HeadSHA: m.initialHead}
		m.hasPrevSnap = true
	}
	return m
}

// captureBaseline records the initial local workspace git state before
// turn 1 so turn-1 deltas and commits ahead of session start are measured
// accurately. Remote runs seed their baseline from the workspace seed and
// skip pre-turn probing until the stdio relay is live.
func (m *continuationMonitor) captureBaseline(ctx context.Context) {
	if m.remoteProbe != nil {
		return
	}
	snap := m.probeLocal(ctx)
	if !snap.Known {
		return
	}
	m.initialHead = snap.HeadSHA
	m.prevSnap = snap
	m.hasPrevSnap = true
}

// beginTurn resets per-turn tool-call telemetry and stamps the turn start
// time. Called right before each turn runs.
func (m *continuationMonitor) beginTurn() {
	m.mu.Lock()
	m.turnStartedAt = m.now()
	m.turnToolCalls = 0
	clear(m.seenCallIDs)
	m.mu.Unlock()
}

// observeEvent records tool-call events emitted during the active turn.
// Matching EventToolStarted and EventToolResult pairs carrying the same
// non-empty ToolCallID are counted once. Safe for concurrent calls.
func (m *continuationMonitor) observeEvent(event domain.AgentEvent) {
	if event.Type != domain.EventToolStarted && event.Type != domain.EventToolResult {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if event.ToolCallID != "" {
		if m.seenCallIDs == nil {
			m.seenCallIDs = make(map[string]struct{})
		}
		if _, seen := m.seenCallIDs[event.ToolCallID]; seen {
			return
		}
		m.seenCallIDs[event.ToolCallID] = struct{}{}
	}
	m.turnToolCalls++
}

// couldTripOnThisTurn reports whether finishing the current turn as a
// no-op would reach maxNoOpTurns.
func (m *continuationMonitor) couldTripOnThisTurn(maxNoOpTurns int) bool {
	return maxNoOpTurns > 0 && m.consecutiveNoOp+1 >= maxNoOpTurns
}

// endTurn inspects per-turn telemetry and live workspace state at the
// end of turnNumber, updates the consecutive no-op counter, and returns
// the synthesized ContinuationState for the next turn along with whether
// the no-op thrash circuit-breaker tripped.
func (m *continuationMonitor) endTurn(ctx context.Context, turnNumber, maxTurns, maxNoOpTurns int) (prompt.ContinuationState, bool) {
	m.mu.Lock()
	toolCalls := m.turnToolCalls
	startedAt := m.turnStartedAt
	m.mu.Unlock()

	var duration time.Duration
	if !startedAt.IsZero() {
		duration = max(m.now().Sub(startedAt), 0)
	}

	snap := m.probe(ctx)
	var newCommits, fileDelta bool
	if snap.Known {
		if m.hasPrevSnap {
			newCommits, fileDelta = diffWorkspaceSnapshots(m.prevSnap, snap)
		} else {
			newCommits = snap.CommitsAhead > 0
			fileDelta = snap.DirtyCount > 0 || snap.UntrackedCount > 0
		}
		m.prevSnap = snap
		m.hasPrevSnap = true
	}

	hadDelta := newCommits || fileDelta
	productive := toolCalls > 0 || hadDelta
	if productive {
		m.consecutiveNoOp = 0
	} else {
		m.consecutiveNoOp++
	}

	state := prompt.ContinuationState{
		TurnNumber:           turnNumber + 1,
		MaxTurns:             maxTurns,
		PrevTurnToolCalls:    toolCalls,
		PrevTurnDuration:     duration,
		ConsecutiveNoOpTurns: m.consecutiveNoOp,
		IsCriteriaReview:     m.isCriteriaReview,
		WorkspaceKnown:       snap.Known,
		CommitsAhead:         snap.CommitsAhead,
		CommitSubjects:       snap.CommitSubjects,
		DirtyFiles:           snap.DirtyFiles,
		DirtyCount:           snap.DirtyCount,
		UntrackedFiles:       snap.UntrackedFiles,
		UntrackedCount:       snap.UntrackedCount,
		HasPRJSON:            snap.HasPRJSON,
		HasCriteriaJSON:      snap.HasCriteriaJSON,
		HasStatus:            snap.HasStatus,
		HadWorkspaceDelta:    hadDelta,
	}

	tripped := maxNoOpTurns > 0 && m.consecutiveNoOp >= maxNoOpTurns
	return state, tripped
}

func (m *continuationMonitor) probe(ctx context.Context) workspaceSnapshot {
	if m.remoteProbe != nil {
		raw, ok := m.remoteProbe(ctx)
		hasPR, hasCriteria, hasStatus := readHostSortieMarkers(m.workspacePath)
		if !ok {
			return workspaceSnapshot{
				Known:           false,
				HasPRJSON:       hasPR,
				HasCriteriaJSON: hasCriteria,
				HasStatus:       hasStatus,
			}
		}
		return workspaceSnapshot{
			Known:           true,
			HeadSHA:         strings.TrimSpace(raw.HeadSHA),
			CommitsAhead:    max(raw.CommitsAhead, 0),
			CommitSubjects:  slices.Clone(raw.CommitSubjects),
			DirtyFiles:      slices.Clone(raw.DirtyFiles),
			DirtyCount:      max(raw.DirtyCount, len(raw.DirtyFiles)),
			UntrackedFiles:  slices.Clone(raw.UntrackedFiles),
			UntrackedCount:  max(raw.UntrackedCount, len(raw.UntrackedFiles)),
			WorktreeDigest:  raw.WorktreeDigest,
			HasPRJSON:       raw.HasPRJSON || hasPR,
			HasCriteriaJSON: raw.HasCriteriaJSON || hasCriteria,
			HasStatus:       raw.HasStatus || hasStatus,
		}
	}
	return m.probeLocal(ctx)
}

func (m *continuationMonitor) probeLocal(ctx context.Context) workspaceSnapshot {
	hasPR, hasCriteria, hasStatus := readHostSortieMarkers(m.workspacePath)
	base := workspaceSnapshot{
		HasPRJSON:       hasPR,
		HasCriteriaJSON: hasCriteria,
		HasStatus:       hasStatus,
	}
	if m.workspacePath == "" {
		return base
	}

	probeCtx, cancel := context.WithTimeout(ctx, continuationProbeTimeout)
	defer cancel()

	inside, err := m.runGit(probeCtx, "rev-parse", "--is-inside-work-tree")
	if err != nil || strings.TrimSpace(string(inside)) != "true" {
		return base
	}

	headRaw, headErr := m.runGit(probeCtx, "rev-parse", "--verify", "--quiet", "HEAD")
	headSHA := ""
	if headErr == nil {
		headSHA = strings.TrimSpace(string(headRaw))
	}

	baseSHA := m.resolveLocalBaseSHA(probeCtx)
	var commitsAhead int
	var subjects []string
	if headSHA != "" && baseSHA != "" && headSHA != baseSHA {
		revRange := baseSHA + ".." + headSHA
		if countRaw, err := m.runGit(probeCtx, "rev-list", "--count", revRange); err == nil {
			if n, convErr := strconv.Atoi(strings.TrimSpace(string(countRaw))); convErr == nil && n > 0 {
				commitsAhead = n
			}
		}
		if commitsAhead > 0 {
			if logRaw, err := m.runGit(probeCtx, "log", "--format=%s", fmt.Sprintf("-n%d", continuationMaxSubjects), revRange); err == nil {
				for line := range strings.SplitSeq(string(logRaw), "\n") {
					if s := strings.TrimSpace(line); s != "" {
						subjects = append(subjects, s)
					}
				}
			}
		}
	}

	statusRaw, statusErr := m.runGit(probeCtx, "status", "--porcelain=v1", "-z", "--untracked-files=all", "--ignored=no")
	if statusErr != nil {
		return base
	}
	dirtyFiles, dirtyCount, untrackedFiles, untrackedCount, filteredStatus := parsePorcelainStatus(statusRaw)

	var digest string
	if dirtyCount > 0 || untrackedCount > 0 {
		digest = m.computeLocalWorktreeDigest(probeCtx, filteredStatus, untrackedFiles)
	}

	base.Known = true
	base.HeadSHA = headSHA
	base.CommitsAhead = commitsAhead
	base.CommitSubjects = subjects
	base.DirtyFiles = dirtyFiles
	base.DirtyCount = dirtyCount
	base.UntrackedFiles = untrackedFiles
	base.UntrackedCount = untrackedCount
	base.WorktreeDigest = digest
	return base
}

func (m *continuationMonitor) resolveLocalBaseSHA(ctx context.Context) string {
	candidates := make([]string, 0, 6)
	if m.baseBranch != "" {
		candidates = append(candidates, "refs/remotes/origin/"+m.baseBranch, m.baseBranch)
	}
	candidates = append(candidates, "refs/remotes/origin/HEAD", "refs/remotes/origin/main", "refs/remotes/origin/master")
	for _, ref := range candidates {
		out, err := m.runGit(ctx, "rev-parse", "--verify", "--quiet", ref+"^{commit}")
		if err == nil {
			if sha := strings.TrimSpace(string(out)); sha != "" {
				return sha
			}
		}
	}
	return m.initialHead
}

func (m *continuationMonitor) computeLocalWorktreeDigest(ctx context.Context, filteredStatus []byte, untrackedFiles []string) string {
	h := sha256.New()
	_, _ = h.Write(filteredStatus)
	_, _ = h.Write([]byte{0})

	for _, args := range [][]string{
		{"diff", "--no-ext-diff", "--no-textconv", "--", "."},
		{"diff", "--cached", "--no-ext-diff", "--no-textconv", "--", "."},
	} {
		out, err := m.runGit(ctx, args...)
		if err == nil {
			if len(out) > continuationMaxDiffBytes {
				out = out[:continuationMaxDiffBytes]
			}
			_, _ = h.Write(out)
		}
		_, _ = h.Write([]byte{0})
	}

	if !environment.RunsElsewhere(m.target.Environment) {
		for _, rel := range untrackedFiles {
			if !filepath.IsLocal(rel) {
				continue
			}
			full := filepath.Join(m.workspacePath, filepath.FromSlash(rel))
			f, err := os.Open(full) //nolint:gosec // G304: rel is validated by filepath.IsLocal under workspacePath
			if err != nil {
				continue
			}
			_, _ = h.Write([]byte(rel))
			_, _ = h.Write([]byte{'='})
			_, _ = io.Copy(h, io.LimitReader(f, continuationMaxUntrackedHashBytes))
			_ = f.Close()
			_, _ = h.Write([]byte{0})
		}
	}

	return hex.EncodeToString(h.Sum(nil))
}

func (m *continuationMonitor) runGit(ctx context.Context, args ...string) ([]byte, error) {
	var env []string
	if !environment.RunsElsewhere(m.target.Environment) {
		env = append(os.Environ(), "GIT_OPTIONAL_LOCKS=0")
	}
	gitArgs := args
	if len(args) > 0 && args[0] != "rev-parse" {
		gitArgs = append([]string{"--no-optional-locks"}, args...)
	}
	cmd, err := m.target.GitCommand(ctx, env, gitArgs...)
	if err != nil {
		return nil, err
	}
	var stdout, stderr bytes.Buffer
	result, startErr := procutil.RunCapture(ctx, cmd, procutil.DefaultStopGrace, procutil.CaptureParams{
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if startErr != nil {
		return nil, startErr
	}
	if result.WaitErr != nil {
		return nil, result.WaitErr
	}
	if !result.OutputComplete {
		return nil, fmt.Errorf("git output did not complete within %s", procutil.DefaultDrainGrace)
	}
	return stdout.Bytes(), nil
}

func parsePorcelainStatus(raw []byte) (dirtyFiles []string, dirtyCount int, untrackedFiles []string, untrackedCount int, filtered []byte) {
	var filteredBuf bytes.Buffer
	parts := bytes.Split(raw, []byte{0})
	for i := 0; i < len(parts); i++ {
		entry := parts[i]
		if len(entry) < 4 {
			continue
		}
		x, y := entry[0], entry[1]
		path := string(entry[3:])
		if x == 'R' || x == 'C' || y == 'R' || y == 'C' {
			i++
		}
		if workspacekit.IsSortiePath(path) {
			continue
		}
		filteredBuf.Write(entry)
		filteredBuf.WriteByte(0)
		if x == '?' && y == '?' {
			untrackedCount++
			if len(untrackedFiles) < continuationMaxPaths {
				untrackedFiles = append(untrackedFiles, path)
			}
			continue
		}
		dirtyCount++
		if len(dirtyFiles) < continuationMaxPaths {
			dirtyFiles = append(dirtyFiles, path)
		}
	}
	return dirtyFiles, dirtyCount, untrackedFiles, untrackedCount, filteredBuf.Bytes()
}

func readHostSortieMarkers(workspacePath string) (hasPR, hasCriteria, hasStatus bool) {
	if workspacePath == "" {
		return false, false, false
	}
	hasPR = pullRequestSuggestion(workspacePath) != nil
	hasCriteria = criteriaRecorded(workspacePath)
	if data, err := workspacekit.ReadSortieFile(workspacePath, statusFileName, dataplane.MaxStatusFile); err == nil && len(bytes.TrimSpace(data)) > 0 {
		hasStatus = true
	}
	return hasPR, hasCriteria, hasStatus
}

func diffWorkspaceSnapshots(prev, cur workspaceSnapshot) (newCommits, fileDelta bool) {
	if prev.HeadSHA != "" && cur.HeadSHA != "" {
		newCommits = cur.HeadSHA != prev.HeadSHA
	} else {
		newCommits = cur.CommitsAhead > prev.CommitsAhead
	}
	if cur.DirtyCount != prev.DirtyCount || cur.UntrackedCount != prev.UntrackedCount {
		fileDelta = true
	} else if !slices.Equal(cur.DirtyFiles, prev.DirtyFiles) || !slices.Equal(cur.UntrackedFiles, prev.UntrackedFiles) {
		fileDelta = true
	} else if cur.WorktreeDigest != "" && prev.WorktreeDigest != "" && cur.WorktreeDigest != prev.WorktreeDigest {
		fileDelta = true
	} else if cur.WorktreeDigest != "" && prev.WorktreeDigest == "" && (cur.DirtyCount > 0 || cur.UntrackedCount > 0) {
		fileDelta = true
	}
	return newCommits, fileDelta
}

func noOpThrashReason(consecutiveNoOp, maxNoOp int) string {
	return fmt.Sprintf("no-op thrash circuit-breaker tripped after %d consecutive no-op turns (limit %d: 0 tool calls, 0 new commits, 0 workspace file changes)", consecutiveNoOp, maxNoOp)
}
