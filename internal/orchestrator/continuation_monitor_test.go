package orchestrator

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sortie-ai/sortie/internal/config"
	"github.com/sortie-ai/sortie/internal/dataplane"
	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/environment"
	"github.com/sortie-ai/sortie/internal/gitsync"
	"github.com/sortie-ai/sortie/internal/jobtoken"
	"github.com/sortie-ai/sortie/internal/persistence"
	"github.com/sortie-ai/sortie/internal/prompt"
	"github.com/sortie-ai/sortie/internal/workspace"
)

func initTestGitWorkspace(t *testing.T, dir string) {
	t.Helper()

	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.test",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.test",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	runGit("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("initial\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "README.md")
	runGit("commit", "-m", "initial commit")
}

func gitCommitInWorkspace(t *testing.T, dir, relPath, content, message string) {
	t.Helper()

	full := filepath.Join(dir, relPath)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.test",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.test",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	runGit("add", relPath)
	runGit("commit", "-m", message)
}

func TestRunWorkerAttempt_StateAwareContinuationMonitor(t *testing.T) {
	t.Parallel()

	// Template emits text on turn 1 and empty on continuation turns so
	// the state-aware continuation monitor synthesizes turn 2+.
	const fallbackTemplate = `{{ if not .run.is_continuation }}Task: {{ .issue.title }}{{ end }}`

	t.Run("dirty_and_untracked_files_zero_commits", func(t *testing.T) {
		t.Parallel()

		tmpDir := t.TempDir()
		wsDir := filepath.Join(tmpDir, "TEST-1")
		initTestGitWorkspace(t, wsDir)

		cfg := defaultWorkerConfig(tmpDir)
		cfg.Agent.MaxTurns = 2
		cfg.Agent.MaxConsecutiveNoOpTurns = 3

		var mu sync.Mutex
		var prompts []string
		ec := newExitCapture()

		deps := WorkerDeps{
			TrackerAdapter: &mockTrackerAdapter{},
			AgentAdapter: &mockAgentAdapter{
				runTurnFn: func(_ context.Context, session domain.Session, params domain.RunTurnParams) (domain.TurnResult, error) {
					mu.Lock()
					prompts = append(prompts, params.Prompt)
					turn := len(prompts)
					mu.Unlock()
					if turn == 1 {
						if err := os.WriteFile(filepath.Join(wsDir, "README.md"), []byte("modified\n"), 0o644); err != nil {
							t.Error(err)
						}
						if err := os.WriteFile(filepath.Join(wsDir, "feature.go"), []byte("package main\n"), 0o644); err != nil {
							t.Error(err)
						}
					}
					return domain.TurnResult{SessionID: session.ID, ExitReason: domain.EventTurnCompleted}, nil
				},
			},
			ConfigFunc:             func() config.ServiceConfig { return cfg },
			PromptTemplateByIDFunc: func(_ string) *prompt.Template { return mustParseTemplate(t, fallbackTemplate) },
			OnEvent:                func(_ string, _ domain.AgentEvent) {},
			OnExit:                 ec.onExit,
			Logger:                 discardLogger(),
		}

		RunWorkerAttempt(context.Background(), workerTestIssue(), nil, deps)
		res := ec.waitResult(t)
		if res.ExitKind != WorkerExitNormal || res.TurnsCompleted != 2 {
			t.Fatalf("result = %+v, want normal exit with 2 turns", res)
		}

		mu.Lock()
		turn2 := prompts[1]
		mu.Unlock()

		for _, want := range []string{"0 commits ahead", "README.md", "feature.go", "run tests", "commit", ".sortie/pr.json"} {
			if !strings.Contains(turn2, want) {
				t.Errorf("turn 2 prompt missing %q:\n%s", want, turn2)
			}
		}
	})

	t.Run("commits_ahead_clean_tree_missing_pr_json", func(t *testing.T) {
		t.Parallel()

		tmpDir := t.TempDir()
		wsDir := filepath.Join(tmpDir, "TEST-1")
		initTestGitWorkspace(t, wsDir)

		cfg := defaultWorkerConfig(tmpDir)
		cfg.Agent.MaxTurns = 2
		cfg.Agent.MaxConsecutiveNoOpTurns = 3

		var mu sync.Mutex
		var prompts []string
		ec := newExitCapture()

		deps := WorkerDeps{
			TrackerAdapter: &mockTrackerAdapter{},
			AgentAdapter: &mockAgentAdapter{
				runTurnFn: func(_ context.Context, session domain.Session, params domain.RunTurnParams) (domain.TurnResult, error) {
					mu.Lock()
					prompts = append(prompts, params.Prompt)
					turn := len(prompts)
					mu.Unlock()
					if turn == 1 {
						gitCommitInWorkspace(t, wsDir, "impl.go", "package main\n", "feat: implement story")
					}
					return domain.TurnResult{SessionID: session.ID, ExitReason: domain.EventTurnCompleted}, nil
				},
			},
			ConfigFunc:             func() config.ServiceConfig { return cfg },
			PromptTemplateByIDFunc: func(_ string) *prompt.Template { return mustParseTemplate(t, fallbackTemplate) },
			OnEvent:                func(_ string, _ domain.AgentEvent) {},
			OnExit:                 ec.onExit,
			Logger:                 discardLogger(),
		}

		RunWorkerAttempt(context.Background(), workerTestIssue(), nil, deps)
		res := ec.waitResult(t)
		if res.ExitKind != WorkerExitNormal || res.TurnsCompleted != 2 {
			t.Fatalf("result = %+v, want normal exit with 2 turns", res)
		}

		mu.Lock()
		turn2 := prompts[1]
		mu.Unlock()

		for _, want := range []string{"1 commit ahead of base", "clean working tree", "feat: implement story", ".sortie/pr.json"} {
			if !strings.Contains(turn2, want) {
				t.Errorf("turn 2 prompt missing %q:\n%s", want, turn2)
			}
		}
	})

	t.Run("commits_ahead_clean_tree_missing_criteria_json_on_review", func(t *testing.T) {
		t.Parallel()

		tmpDir := t.TempDir()
		wsDir := filepath.Join(tmpDir, "TEST-1")
		initTestGitWorkspace(t, wsDir)

		cfg := defaultWorkerConfig(tmpDir)
		cfg.Agent.MaxTurns = 2
		cfg.Agent.MaxConsecutiveNoOpTurns = 3
		cfg.Dispatch = config.DispatchConfig{
			Rules: []config.DispatchRule{
				{Name: "review", Stage: "stage-review", Gate: config.GateCriteria},
			},
		}

		var mu sync.Mutex
		var prompts []string
		ec := newExitCapture()

		deps := WorkerDeps{
			TrackerAdapter: &mockTrackerAdapter{},
			AgentAdapter: &mockAgentAdapter{
				runTurnFn: func(_ context.Context, session domain.Session, params domain.RunTurnParams) (domain.TurnResult, error) {
					mu.Lock()
					prompts = append(prompts, params.Prompt)
					turn := len(prompts)
					mu.Unlock()
					if turn == 1 {
						gitCommitInWorkspace(t, wsDir, "impl.go", "package main\n", "feat: reviewed change")
					}
					return domain.TurnResult{SessionID: session.ID, ExitReason: domain.EventTurnCompleted}, nil
				},
			},
			ConfigFunc:             func() config.ServiceConfig { return cfg },
			PromptTemplateByIDFunc: func(_ string) *prompt.Template { return mustParseTemplate(t, fallbackTemplate) },
			OnEvent:                func(_ string, _ domain.AgentEvent) {},
			OnExit:                 ec.onExit,
			Logger:                 discardLogger(),
		}

		ctx := withSessionIdentity(context.Background(), sessionIdentity{RuleName: "review"})
		RunWorkerAttempt(ctx, workerTestIssue(), nil, deps)
		res := ec.waitResult(t)
		if res.ExitKind != WorkerExitNormal || res.TurnsCompleted != 2 {
			t.Fatalf("result = %+v, want normal exit with 2 turns", res)
		}

		mu.Lock()
		turn2 := prompts[1]
		mu.Unlock()

		if !strings.Contains(turn2, ".sortie/criteria.json") {
			t.Errorf("review turn 2 prompt missing .sortie/criteria.json:\n%s", turn2)
		}
		if strings.Contains(turn2, ".sortie/pr.json") {
			t.Errorf("review turn 2 prompt unexpectedly mentions .sortie/pr.json:\n%s", turn2)
		}
	})

	t.Run("zero_commits_clean_tree_no_op_turn_challenges_agent", func(t *testing.T) {
		t.Parallel()

		tmpDir := t.TempDir()
		wsDir := filepath.Join(tmpDir, "TEST-1")
		initTestGitWorkspace(t, wsDir)

		cfg := defaultWorkerConfig(tmpDir)
		cfg.Agent.MaxTurns = 2
		cfg.Agent.MaxConsecutiveNoOpTurns = 3

		var mu sync.Mutex
		var prompts []string
		ec := newExitCapture()

		deps := WorkerDeps{
			TrackerAdapter: &mockTrackerAdapter{},
			AgentAdapter: &mockAgentAdapter{
				runTurnFn: func(_ context.Context, session domain.Session, params domain.RunTurnParams) (domain.TurnResult, error) {
					mu.Lock()
					prompts = append(prompts, params.Prompt)
					mu.Unlock()
					return domain.TurnResult{SessionID: session.ID, ExitReason: domain.EventTurnCompleted}, nil
				},
			},
			ConfigFunc:             func() config.ServiceConfig { return cfg },
			PromptTemplateByIDFunc: func(_ string) *prompt.Template { return mustParseTemplate(t, fallbackTemplate) },
			OnEvent:                func(_ string, _ domain.AgentEvent) {},
			OnExit:                 ec.onExit,
			Logger:                 discardLogger(),
		}

		RunWorkerAttempt(context.Background(), workerTestIssue(), nil, deps)
		res := ec.waitResult(t)
		if res.ExitKind != WorkerExitNormal || res.TurnsCompleted != 2 {
			t.Fatalf("result = %+v, want normal exit with 2 turns", res)
		}

		mu.Lock()
		turn2 := prompts[1]
		mu.Unlock()

		for _, want := range []string{"0 tool calls", "0 commits ahead", "clean working tree", "blocked", "no-change-needed", ".sortie/status"} {
			if !strings.Contains(turn2, want) {
				t.Errorf("no-op turn 2 prompt missing %q:\n%s", want, turn2)
			}
		}
	})

	t.Run("active_progress_deduplicates_tool_events_and_summarizes_changes", func(t *testing.T) {
		t.Parallel()

		tmpDir := t.TempDir()
		wsDir := filepath.Join(tmpDir, "TEST-1")
		initTestGitWorkspace(t, wsDir)

		cfg := defaultWorkerConfig(tmpDir)
		cfg.Agent.MaxTurns = 2
		cfg.Agent.MaxConsecutiveNoOpTurns = 3

		var mu sync.Mutex
		var prompts []string
		ec := newExitCapture()

		deps := WorkerDeps{
			TrackerAdapter: &mockTrackerAdapter{},
			AgentAdapter: &mockAgentAdapter{
				runTurnFn: func(_ context.Context, session domain.Session, params domain.RunTurnParams) (domain.TurnResult, error) {
					mu.Lock()
					prompts = append(prompts, params.Prompt)
					turn := len(prompts)
					mu.Unlock()
					if turn == 1 {
						// Paired started+result with same ToolCallID counts once,
						// plus one unpaired tool_result -> 2 total tool calls.
						params.OnEvent(domain.AgentEvent{Type: domain.EventToolStarted, ToolCallID: "call-1", ToolName: "bash", Timestamp: time.Now().UTC()})
						params.OnEvent(domain.AgentEvent{Type: domain.EventToolResult, ToolCallID: "call-1", ToolName: "bash", Timestamp: time.Now().UTC()})
						params.OnEvent(domain.AgentEvent{Type: domain.EventToolResult, ToolName: "edit", Timestamp: time.Now().UTC()})
						gitCommitInWorkspace(t, wsDir, "part1.go", "package main\n", "feat: part 1")
						if err := os.WriteFile(filepath.Join(wsDir, "part2.go"), []byte("package main\n"), 0o644); err != nil {
							t.Error(err)
						}
					}
					return domain.TurnResult{SessionID: session.ID, ExitReason: domain.EventTurnCompleted}, nil
				},
			},
			ConfigFunc:             func() config.ServiceConfig { return cfg },
			PromptTemplateByIDFunc: func(_ string) *prompt.Template { return mustParseTemplate(t, fallbackTemplate) },
			OnEvent:                func(_ string, _ domain.AgentEvent) {},
			OnExit:                 ec.onExit,
			Logger:                 discardLogger(),
		}

		RunWorkerAttempt(context.Background(), workerTestIssue(), nil, deps)
		res := ec.waitResult(t)
		if res.ExitKind != WorkerExitNormal || res.TurnsCompleted != 2 {
			t.Fatalf("result = %+v, want normal exit with 2 turns", res)
		}

		mu.Lock()
		turn2 := prompts[1]
		mu.Unlock()

		for _, want := range []string{"2 tool calls", "1 commit ahead of base", "feat: part 1", "part2.go", "Continue cleanly"} {
			if !strings.Contains(turn2, want) {
				t.Errorf("active progress turn 2 prompt missing %q:\n%s", want, turn2)
			}
		}
	})
}

func TestRunWorkerAttempt_NoOpThrashCircuitBreaker(t *testing.T) {
	t.Parallel()

	t.Run("trips_after_configured_consecutive_no_op_turns", func(t *testing.T) {
		t.Parallel()

		tmpDir := t.TempDir()
		wsDir := filepath.Join(tmpDir, "TEST-1")
		initTestGitWorkspace(t, wsDir)

		cfg := defaultWorkerConfig(tmpDir)
		cfg.Agent.MaxTurns = 10
		cfg.Agent.MaxConsecutiveNoOpTurns = 3

		var turnsRun atomic.Int32
		ec := newExitCapture()

		deps := WorkerDeps{
			TrackerAdapter: &mockTrackerAdapter{},
			AgentAdapter: &mockAgentAdapter{
				runTurnFn: func(_ context.Context, session domain.Session, _ domain.RunTurnParams) (domain.TurnResult, error) {
					turnsRun.Add(1)
					return domain.TurnResult{SessionID: session.ID, ExitReason: domain.EventTurnCompleted}, nil
				},
			},
			ConfigFunc: func() config.ServiceConfig { return cfg },
			PromptTemplateByIDFunc: func(_ string) *prompt.Template {
				return mustParseTemplate(t, "{{ if not .run.is_continuation }}task{{ end }}")
			},
			OnEvent: func(_ string, _ domain.AgentEvent) {},
			OnExit:  ec.onExit,
			Logger:  discardLogger(),
		}

		RunWorkerAttempt(context.Background(), workerTestIssue(), nil, deps)
		res := ec.waitResult(t)

		if res.ExitKind != WorkerExitError {
			t.Fatalf("ExitKind = %q, want %q", res.ExitKind, WorkerExitError)
		}
		if res.TurnsCompleted != 3 || turnsRun.Load() != 3 {
			t.Fatalf("TurnsCompleted=%d turnsRun=%d, want 3 (stopped early instead of burning max_turns=10)", res.TurnsCompleted, turnsRun.Load())
		}
		var agentErr *domain.AgentError
		if !errors.As(res.Error, &agentErr) || agentErr.Kind != domain.ErrTurnIncomplete {
			t.Fatalf("Error = %v, want wrapped AgentError(ErrTurnIncomplete)", res.Error)
		}
		if !strings.Contains(res.Error.Error(), "no-op thrash circuit-breaker") {
			t.Errorf("Error = %q, want diagnostic no-op thrash reason", res.Error.Error())
		}
	})

	t.Run("resets_counter_on_tool_call_commit_or_file_change", func(t *testing.T) {
		t.Parallel()

		for _, tc := range []struct {
			name        string
			onTurn3     func(t *testing.T, wsDir string, params domain.RunTurnParams)
			wantTurns   int
			wantTripped bool
		}{
			{
				name: "tool_call_resets_counter",
				onTurn3: func(_ *testing.T, _ string, params domain.RunTurnParams) {
					params.OnEvent(domain.AgentEvent{Type: domain.EventToolStarted, ToolCallID: "t1", Timestamp: time.Now().UTC()})
					params.OnEvent(domain.AgentEvent{Type: domain.EventToolResult, ToolCallID: "t1", Timestamp: time.Now().UTC()})
				},
				wantTurns:   6,
				wantTripped: true,
			},
			{
				name: "commit_resets_counter",
				onTurn3: func(t *testing.T, wsDir string, _ domain.RunTurnParams) {
					gitCommitInWorkspace(t, wsDir, "a.txt", "hello\n", "feat: progress")
				},
				wantTurns:   6,
				wantTripped: true,
			},
			{
				name: "file_change_resets_counter",
				onTurn3: func(t *testing.T, wsDir string, _ domain.RunTurnParams) {
					if err := os.WriteFile(filepath.Join(wsDir, "README.md"), []byte("changed\n"), 0o644); err != nil {
						t.Error(err)
					}
				},
				wantTurns:   6,
				wantTripped: true,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				tmpDir := t.TempDir()
				wsDir := filepath.Join(tmpDir, "TEST-1")
				initTestGitWorkspace(t, wsDir)

				cfg := defaultWorkerConfig(tmpDir)
				cfg.Agent.MaxTurns = 10
				cfg.Agent.MaxConsecutiveNoOpTurns = 3

				var turn atomic.Int32
				ec := newExitCapture()

				deps := WorkerDeps{
					TrackerAdapter: &mockTrackerAdapter{},
					AgentAdapter: &mockAgentAdapter{
						runTurnFn: func(_ context.Context, session domain.Session, params domain.RunTurnParams) (domain.TurnResult, error) {
							if turn.Add(1) == 3 {
								tc.onTurn3(t, wsDir, params)
							}
							return domain.TurnResult{SessionID: session.ID, ExitReason: domain.EventTurnCompleted}, nil
						},
					},
					ConfigFunc: func() config.ServiceConfig { return cfg },
					PromptTemplateByIDFunc: func(_ string) *prompt.Template {
						return mustParseTemplate(t, "{{ if not .run.is_continuation }}task{{ end }}")
					},
					OnEvent: func(_ string, _ domain.AgentEvent) {},
					OnExit:  ec.onExit,
					Logger:  discardLogger(),
				}

				RunWorkerAttempt(context.Background(), workerTestIssue(), nil, deps)
				res := ec.waitResult(t)

				if tc.wantTripped && res.ExitKind != WorkerExitError {
					t.Fatalf("ExitKind = %q, want WorkerExitError", res.ExitKind)
				}
				if res.TurnsCompleted != tc.wantTurns {
					t.Fatalf("TurnsCompleted = %d, want %d (2 no-ops + 1 productive reset + 3 no-ops)", res.TurnsCompleted, tc.wantTurns)
				}
			})
		}
	})

	t.Run("zero_config_disables_circuit_breaker", func(t *testing.T) {
		t.Parallel()

		tmpDir := t.TempDir()
		wsDir := filepath.Join(tmpDir, "TEST-1")
		initTestGitWorkspace(t, wsDir)

		cfg := defaultWorkerConfig(tmpDir)
		cfg.Agent.MaxTurns = 5
		cfg.Agent.MaxConsecutiveNoOpTurns = 0

		ec := newExitCapture()
		deps := WorkerDeps{
			TrackerAdapter: &mockTrackerAdapter{},
			AgentAdapter: &mockAgentAdapter{
				runTurnFn: func(_ context.Context, session domain.Session, _ domain.RunTurnParams) (domain.TurnResult, error) {
					return domain.TurnResult{SessionID: session.ID, ExitReason: domain.EventTurnCompleted}, nil
				},
			},
			ConfigFunc: func() config.ServiceConfig { return cfg },
			PromptTemplateByIDFunc: func(_ string) *prompt.Template {
				return mustParseTemplate(t, "{{ if not .run.is_continuation }}task{{ end }}")
			},
			OnEvent: func(_ string, _ domain.AgentEvent) {},
			OnExit:  ec.onExit,
			Logger:  discardLogger(),
		}

		RunWorkerAttempt(context.Background(), workerTestIssue(), nil, deps)
		res := ec.waitResult(t)
		if res.ExitKind != WorkerExitNormal || res.TurnsCompleted != 5 {
			t.Fatalf("result = %+v, want normal exit after all 5 turns", res)
		}
	})

	t.Run("concurrent_tool_events_race_safe", func(t *testing.T) {
		t.Parallel()

		m := newContinuationMonitor(continuationMonitorParams{WorkspacePath: t.TempDir()})
		m.beginTurn()

		var wg sync.WaitGroup
		for i := range 8 {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				callID := fmt.Sprintf("call-%d", id)
				m.observeEvent(domain.AgentEvent{Type: domain.EventToolStarted, ToolCallID: callID})
				m.observeEvent(domain.AgentEvent{Type: domain.EventToolResult, ToolCallID: callID})
			}(i)
		}
		wg.Wait()

		state, tripped := m.endTurn(context.Background(), 1, 5, 3)
		if tripped {
			t.Fatal("tripped = true after 8 concurrent tool calls, want false")
		}
		if state.PrevTurnToolCalls != 8 {
			t.Fatalf("PrevTurnToolCalls = %d, want 8", state.PrevTurnToolCalls)
		}
	})
}

func TestRemoteAttempt_WorkspaceProbeFallbackAndWIPPatch(t *testing.T) {
	t.Parallel()

	openRemoteDP := func(t *testing.T, protocol string) (*remoteAttempt, net.Conn, *bufio.Reader, *httptest.Server, map[jobtoken.Flow]string) {
		t.Helper()
		issuer := jobtoken.NewIssuer()
		plane := dataplane.New(issuer)
		srv := httptest.NewServer(plane.Handler())
		t.Cleanup(srv.Close)

		dp, err := plane.Open("ONS-99", 1, dataplane.Options{Dir: t.TempDir(), MaxBundleBytes: 1 << 20})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(dp.Close)

		toks, err := issuer.Mint("ONS-99", 1, []jobtoken.Flow{dataplane.FlowStdio, dataplane.FlowBundles})
		if err != nil {
			t.Fatal(err)
		}
		revealed := map[jobtoken.Flow]string{
			dataplane.FlowStdio:   toks[dataplane.FlowStdio].Reveal(),
			dataplane.FlowBundles: toks[dataplane.FlowBundles].Reveal(),
		}

		u, _ := url.Parse(srv.URL)
		conn, err := net.Dial("tcp", u.Host)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })

		req := fmt.Sprintf("GET %sstdio/jobs/ONS-99/attempts/1 HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nConnection: Upgrade\r\nUpgrade: %s\r\n\r\n",
			dataplane.Prefix, u.Host, revealed[dataplane.FlowStdio], protocol)
		if _, err := conn.Write([]byte(req)); err != nil {
			t.Fatal(err)
		}
		in := bufio.NewReader(conn)
		resp, err := http.ReadResponse(in, nil)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusSwitchingProtocols {
			t.Fatalf("stdio upgrade %s: %d", protocol, resp.StatusCode)
		}

		// Connect a dummy session socket so startRelay launches relayWorker.
		sessConn, err := net.Dial("unix", dp.Socket())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = sessConn.Close() })

		if err := dp.WaitStdio(context.Background()); err != nil {
			t.Fatal(err)
		}

		ra := &remoteAttempt{
			dp:      dp,
			logger:  discardLogger(),
			seed:    &gitsync.Seed{Branch: "sortie/ONS-99", Commit: "base-sha"},
			outcome: make(chan struct{}),
		}
		return ra, conn, in, srv, revealed
	}

	t.Run("stdio3_probe_drives_state_aware_continuation", func(t *testing.T) {
		t.Parallel()

		ra, conn, in, _, _ := openRemoteDP(t, dataplane.StdioProtocolProbe)

		go func() {
			typ, _, err := dataplane.ReadFrame(in)
			if err != nil || typ != dataplane.FrameWorkspaceProbeRequest {
				return
			}
			raw, _ := json.Marshal(dataplane.WorkspaceProbe{
				HeadSHA:        "base-sha",
				CommitsAhead:   0,
				DirtyFiles:     []string{"internal/remote_edit.go"},
				DirtyCount:     1,
				UntrackedFiles: []string{"internal/new_remote.go"},
				UntrackedCount: 1,
			})
			_ = dataplane.WriteFrame(conn, dataplane.FrameWorkspaceProbe, raw)
		}()

		mon := newContinuationMonitor(continuationMonitorParams{
			WorkspacePath: t.TempDir(),
			RemoteProbe:   ra.probeWorkspace,
			SeedCommit:    ra.seedCommit(),
			Logger:        discardLogger(),
		})
		mon.beginTurn()
		state, tripped := mon.endTurn(context.Background(), 1, 5, 3)
		if tripped {
			t.Fatal("tripped = true despite dirty workspace delta, want false")
		}
		if !state.WorkspaceKnown || state.DirtyCount != 1 || state.UntrackedCount != 1 {
			t.Fatalf("state = %+v, want known workspace with 1 dirty and 1 untracked file", state)
		}
		rendered := prompt.BuildContinuationPrompt(state)
		for _, want := range []string{"internal/remote_edit.go", "internal/new_remote.go", ".sortie/pr.json"} {
			if !strings.Contains(rendered, want) {
				t.Errorf("remote continuation prompt missing %q:\n%s", want, rendered)
			}
		}
	})

	for _, proto := range []string{dataplane.StdioProtocolFiles, dataplane.StdioProtocol} {
		t.Run("graceful_fallback_on_"+proto, func(t *testing.T) {
			t.Parallel()

			ra, _, _, _, _ := openRemoteDP(t, proto)
			mon := newContinuationMonitor(continuationMonitorParams{
				WorkspacePath: t.TempDir(),
				RemoteProbe:   ra.probeWorkspace,
				SeedCommit:    ra.seedCommit(),
				Logger:        discardLogger(),
			})
			mon.beginTurn()
			mon.observeEvent(domain.AgentEvent{Type: domain.EventToolResult, ToolName: "bash"})
			state, tripped := mon.endTurn(context.Background(), 1, 5, 3)
			if tripped {
				t.Fatal("tripped = true on productive turn, want false")
			}
			if state.WorkspaceKnown {
				t.Fatalf("WorkspaceKnown = true on %s, want false fallback", proto)
			}
			rendered := prompt.BuildContinuationPrompt(state)
			if !strings.Contains(rendered, "1 tool call") || !strings.Contains(rendered, "Continue cleanly") {
				t.Errorf("fallback prompt = %q, want degraded active continuation", rendered)
			}
		})
	}

	t.Run("remote_export_preserves_wip_patch", func(t *testing.T) {
		t.Parallel()

		ra, _, _, srv, revealed := openRemoteDP(t, dataplane.StdioProtocolProbe)
		wsHost := t.TempDir()
		if err := os.MkdirAll(filepath.Join(wsHost, ".sortie"), 0o755); err != nil {
			t.Fatal(err)
		}

		// Upload result with wip_patch and no bundle (empty export + WIP preserved).
		var body bytes.Buffer
		mw := multipart.NewWriter(&body)
		pw, err := mw.CreateFormFile("wip_patch", "wip.patch")
		if err != nil {
			t.Fatal(err)
		}
		const wantPatch = "diff --git a/wip.go b/wip.go\n+// unfinished work\n"
		_, _ = pw.Write([]byte(wantPatch))
		_ = mw.Close()

		req, err := http.NewRequest(http.MethodPost, srv.URL+dataplane.Prefix+"bundles/jobs/ONS-99/attempts/1/result", &body)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+revealed[dataplane.FlowBundles])
		req.Header.Set("Content-Type", mw.FormDataContentType())
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("POST result with wip_patch: %d, want 204", resp.StatusCode)
		}

		syncer, err := gitsync.New(gitsync.Params{
			Repository: config.Repository{URL: "https://example.test/org/repo.git", Base: "main"},
			StateDir:   t.TempDir(),
			Logger:     discardLogger(),
		})
		if err != nil {
			t.Fatal(err)
		}
		rr := &remoteRepository{syncer: syncer, attempt: ra}
		expRes, err := rr.Export(context.Background(), nil, environment.Workspace{Key: "ONS-99", HostPath: wsHost})
		if err != nil {
			t.Fatalf("Export error = %v", err)
		}
		if !expRes.NothingToExport {
			t.Errorf("NothingToExport = false, want true when no bundle uploaded")
		}
		gotPatch, err := os.ReadFile(filepath.Join(wsHost, ".sortie", "wip.patch"))
		if err != nil {
			t.Fatalf("read preserved .sortie/wip.patch: %v", err)
		}
		if string(gotPatch) != wantPatch {
			t.Errorf("preserved wip.patch = %q, want %q", gotPatch, wantPatch)
		}
	})
}

func TestHandleWorkerExit_ZeroCommitBuildToReviewGuard(t *testing.T) {
	t.Parallel()

	newBuildReviewFixture := func(t *testing.T, reviewRule config.DispatchRule) (*State, *mockExitStore, *hopExitTracker, HandleWorkerExitParams, WorkerResult) {
		t.Helper()

		store := &mockExitStore{}
		tracker := &hopExitTracker{mockTrackerAdapter: &mockTrackerAdapter{}}
		state := exitStateWithIssue(t, "BUILD-1", "In Progress")
		entry := state.Running["BUILD-1"]
		entry.RuleName = "build"
		entry.StageLineage = StageLineage{ChainID: "chain-build", DispatchedAt: time.Date(2026, 7, 1, 10, 0, 0, 0, time.UTC)}
		entry.Issue.Labels = []string{"stage-build"}
		entry.DispatchLabels = slices.Clone(entry.Issue.Labels)
		t.Cleanup(func() { stopRetryTimer(state, "BUILD-1") })

		params := defaultExitParams(t, store)
		params.TrackerAdapter = tracker
		params.HandoffState = "Human Review"
		params.ActiveStates = []string{"In Progress"}
		params.TerminalStates = []string{"Done"}
		params.MaxConsecutiveAbsences = 3
		params.Dispatch = config.DispatchConfig{
			Rules: []config.DispatchRule{
				{Name: "build", Stage: "stage-build", Next: reviewRule.Name},
				reviewRule,
			},
			MaxConsecutiveHops: 5,
		}
		wsDir := t.TempDir()
		params.SCMMetadata = workspace.ReadHostSCMRecord

		res := WorkerResult{
			IssueID:         "BUILD-1",
			Identifier:      "BUILD-1-ident",
			ExitKind:        WorkerExitNormal,
			AgentAdapter:    "mock",
			WorkspacePath:   wsDir,
			TurnsCompleted:  2,
			ExportAttempted: true,
			ExportedCommit:  "",
		}
		return state, store, tracker, params, res
	}

	t.Run("blocks_zero_commit_build_hop_into_criteria_review_and_schedules_retry_with_failure_handover", func(t *testing.T) {
		t.Parallel()

		reviewRule := config.DispatchRule{Name: "review", Stage: "stage-review", Gate: config.GateCriteria}
		state, store, tracker, params, res := newBuildReviewFixture(t, reviewRule)

		HandleWorkerExit(state, res, params)
		state.TrackerOpsWg.Wait()

		if len(tracker.added) != 0 {
			t.Errorf("AddLabel called with %v, want zero calls (stage hop must be blocked)", tracker.added)
		}
		if len(tracker.transitionCalls) != 0 {
			t.Errorf("TransitionIssue called with %v, want zero calls", tracker.transitionCalls)
		}
		if _, hopped := state.StageHops["BUILD-1"]; hopped {
			t.Errorf("StageHops[BUILD-1] populated, want absent")
		}
		if len(store.runHistories) != 1 || store.runHistories[0].Status != "failed" {
			t.Fatalf("runHistories = %+v, want 1 failed run", store.runHistories)
		}
		if store.runHistories[0].Error == nil || !strings.HasPrefix(*store.runHistories[0].Error, persistence.HandoffAbsenceErrorPrefix) {
			t.Fatalf("RunHistory.Error = %v, want %q prefix", store.runHistories[0].Error, persistence.HandoffAbsenceErrorPrefix)
		}

		retry, ok := state.RetryAttempts["BUILD-1"]
		if !ok {
			t.Fatal("RetryAttempts[BUILD-1] absent, want scheduled build retry")
		}
		if retry.RuleName != "build" {
			t.Errorf("retry.RuleName = %q, want %q", retry.RuleName, "build")
		}
		if retry.OriginTrigger != triggerStoryFault {
			t.Errorf("retry.OriginTrigger = %q, want %q", retry.OriginTrigger, triggerStoryFault)
		}
		if retry.Failure == nil {
			t.Fatal("retry.Failure = nil, want structured StoryFailure")
		}

		handOver, hasFailure := storyFailureOfRetry(retry)
		if !hasFailure {
			t.Fatal("storyFailureOfRetry(retry) = false, want true")
		}
		section := handOver.Section()
		for _, want := range []string{"0 commits", "build", "review", ".sortie/pr.json"} {
			if !strings.Contains(section, want) {
				t.Errorf("FailureHandOver.Section() missing %q:\n%s", want, section)
			}
		}
	})

	t.Run("blocks_zero_commit_build_hop_to_named_review_rule_without_criteria_gate", func(t *testing.T) {
		t.Parallel()

		reviewRule := config.DispatchRule{Name: "review", Stage: "stage-review"}
		state, _, tracker, params, res := newBuildReviewFixture(t, reviewRule)

		HandleWorkerExit(state, res, params)
		state.TrackerOpsWg.Wait()

		if len(tracker.added) != 0 {
			t.Errorf("AddLabel called with %v, want zero calls", tracker.added)
		}
		if retry, ok := state.RetryAttempts["BUILD-1"]; !ok || retry.OriginTrigger != triggerStoryFault {
			t.Fatalf("retry = %+v, want story_fault build retry", retry)
		}
	})

	t.Run("respects_parking_ceiling_after_consecutive_zero_commit_builds", func(t *testing.T) {
		t.Parallel()

		reviewRule := config.DispatchRule{Name: "review", Stage: "stage-review", Gate: config.GateCriteria}
		state, store, tracker, params, res := newBuildReviewFixture(t, reviewRule)
		params.MaxConsecutiveAbsences = 2
		// Seed 1 prior withheld run so this exit reaches consecutive count 2 == ceiling.
		store.runHistories = append(store.runHistories, persistence.RunHistory{
			IssueID: "BUILD-1",
			Status:  "failed",
			Error:   new(persistence.HandoffAbsenceErrorPrefix + "build stage \"build\" exported 0 commits"),
		})

		HandleWorkerExit(state, res, params)
		state.TrackerOpsWg.Wait()

		if _, parked := state.Parked["BUILD-1"]; !parked {
			t.Fatal("issue not parked after reaching MaxConsecutiveAbsences ceiling")
		}
		if _, hasRetry := state.RetryAttempts["BUILD-1"]; hasRetry {
			t.Fatal("RetryAttempts[BUILD-1] present after parking, want absent")
		}
		if len(tracker.added) != 1 || tracker.added[0] != defaultHandoffParkingLabel {
			t.Errorf("added labels = %v, want only parking label %q (not stage-review)", tracker.added, defaultHandoffParkingLabel)
		}
	})

	t.Run("normal_build_to_review_hop_with_exported_commit_advances", func(t *testing.T) {
		t.Parallel()

		reviewRule := config.DispatchRule{Name: "review", Stage: "stage-review", Gate: config.GateCriteria}
		state, _, tracker, params, res := newBuildReviewFixture(t, reviewRule)
		res.ExportedCommit = "abc123def456"

		HandleWorkerExit(state, res, params)
		state.TrackerOpsWg.Wait()

		if !slices.Contains(tracker.added, "stage-review") {
			t.Errorf("AddLabel = %v, want stage-review", tracker.added)
		}
		if hop := state.StageHops["BUILD-1"]; hop == nil || hop.TargetRule != "review" {
			t.Fatalf("StageHops[BUILD-1] = %+v, want hop to review", hop)
		}
		if _, hasRetry := state.RetryAttempts["BUILD-1"]; hasRetry {
			t.Fatal("unexpected retry scheduled on normal commit hop")
		}
	})

	t.Run("build_to_review_hop_with_existing_upstream_scm_commit_advances", func(t *testing.T) {
		t.Parallel()

		reviewRule := config.DispatchRule{Name: "review", Stage: "stage-review", Gate: config.GateCriteria}
		state, _, tracker, params, res := newBuildReviewFixture(t, reviewRule)
		if err := workspace.WriteHostSCMRecord(res.WorkspacePath, domain.SCMMetadata{
			Branch:   "sortie/BUILD-1",
			SHA:      "existing-upstream-sha",
			PRNumber: 42,
			Owner:    "acme",
			Repo:     "app",
		}); err != nil {
			t.Fatal(err)
		}

		HandleWorkerExit(state, res, params)
		state.TrackerOpsWg.Wait()

		if !slices.Contains(tracker.added, "stage-review") {
			t.Errorf("AddLabel = %v, want stage-review when existing upstream commit/PR exists", tracker.added)
		}
		if hop := state.StageHops["BUILD-1"]; hop == nil || hop.TargetRule != "review" {
			t.Fatalf("StageHops[BUILD-1] = %+v, want hop to review", hop)
		}
	})

	t.Run("build_to_review_hop_with_no_change_needed_advances", func(t *testing.T) {
		t.Parallel()

		reviewRule := config.DispatchRule{Name: "review", Stage: "stage-review", Gate: config.GateCriteria}
		state, _, tracker, params, res := newBuildReviewFixture(t, reviewRule)
		res.SoftStop = true
		res.SoftStopReason = string(workspace.StatusNoChangeNeeded)
		res.NoChange = NoChangeVerdict{Checked: true, Ref: "commit:already-on-main"}

		HandleWorkerExit(state, res, params)
		state.TrackerOpsWg.Wait()

		if !slices.Contains(tracker.added, "stage-review") {
			t.Errorf("AddLabel = %v, want stage-review on declared no-change-needed", tracker.added)
		}
		if hop := state.StageHops["BUILD-1"]; hop == nil || hop.TargetRule != "review" || hop.PreviousOutcome != stageOutcomeNoChange {
			t.Fatalf("StageHops[BUILD-1] = %+v, want hop to review with no_change outcome", hop)
		}
	})

	t.Run("non_review_stage_hop_not_blocked_by_build_to_review_guard", func(t *testing.T) {
		t.Parallel()

		implementRule := config.DispatchRule{Name: "implement", Stage: "stage-implement"}
		state, _, tracker, params, res := newBuildReviewFixture(t, implementRule)
		res.HandoffEvidencePolicy = config.HandoffEvidenceOff

		HandleWorkerExit(state, res, params)
		state.TrackerOpsWg.Wait()

		if !slices.Contains(tracker.added, "stage-implement") {
			t.Errorf("AddLabel = %v, want stage-implement", tracker.added)
		}
	})

	t.Run("retry_respects_session_budget_limit", func(t *testing.T) {
		t.Parallel()

		reviewRule := config.DispatchRule{Name: "review", Stage: "stage-review", Gate: config.GateCriteria}
		state, _, _, params, res := newBuildReviewFixture(t, reviewRule)
		HandleWorkerExit(state, res, params)
		state.TrackerOpsWg.Wait()

		retry := state.RetryAttempts["BUILD-1"]
		if retry == nil {
			t.Fatal("expected retry entry after zero-commit build")
		}
		stopRetryTimer(state, "BUILD-1")
		retry.scheduledAt = time.Time{}
		retry.DueAtMS = time.Now().Add(-time.Second).UnixMilli()

		// Simulate session budget exhausted (MaxSessions = 1, 1 completed run already in store).
		rtStore := &mockRetryStore{
			runHistoryCount: 1,
		}
		HandleRetryTimer(state, "BUILD-1", HandleRetryTimerParams{
			Store:          rtStore,
			TrackerAdapter: &mockTrackerAdapter{},
			ActiveStates:   []string{"In Progress"},
			TerminalStates: []string{"Done"},
			Dispatch:       params.Dispatch,
			MaxSessions:    1,
			Logger:         discardLogger(),
		})

		if _, claimed := state.Claimed["BUILD-1"]; claimed {
			t.Error("BUILD-1 still claimed after MaxSessions budget exhausted")
		}
		if _, running := state.Running["BUILD-1"]; running {
			t.Error("BUILD-1 dispatched despite MaxSessions budget exhausted")
		}
	})
}
