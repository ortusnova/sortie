package orchestrator

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/failcause"
)

// faultReconcileTracker wraps supervisorTracker to record every batched
// FetchIssueStatesByIDs call and inject transient errors on demand.
type faultReconcileTracker struct {
	supervisorTracker
	callMu sync.Mutex
	calls  [][]string
	err    error
}

func (f *faultReconcileTracker) FetchIssueStatesByIDs(ctx context.Context, ids []string) (map[string]string, error) {
	f.callMu.Lock()
	f.calls = append(f.calls, slices.Clone(ids))
	err := f.err
	f.callMu.Unlock()
	states, _ := f.supervisorTracker.FetchIssueStatesByIDs(ctx, ids)
	if err != nil {
		return states, err
	}
	return states, nil
}

func (f *faultReconcileTracker) recordedCalls() [][]string {
	f.callMu.Lock()
	defer f.callMu.Unlock()
	out := make([][]string, len(f.calls))
	for i, c := range f.calls {
		out[i] = slices.Clone(c)
	}
	return out
}

func (f *faultReconcileTracker) resetCalls() {
	f.callMu.Lock()
	f.calls = nil
	f.callMu.Unlock()
}

func (f *faultReconcileTracker) setErr(err error) {
	f.callMu.Lock()
	f.err = err
	f.callMu.Unlock()
}

func (f *faultReconcileTracker) setStates(states map[string]string) {
	f.mu.Lock()
	f.states = states
	f.mu.Unlock()
}

func faultReconcileHarness(t *testing.T, state *State) (*supervisorHarness, *faultReconcileTracker, *notifierSpy, *stubObserver) {
	t.Helper()
	h, person := questionHarness(t, state)
	tracker := &faultReconcileTracker{}
	h.o.trackerAdapter = tracker
	obs := &stubObserver{}
	h.o.AddObserver(obs)
	return h, tracker, person, obs
}

func seedOpenFault(t *testing.T, h *supervisorHarness, f *PlatformFault) {
	t.Helper()
	h.onLoop(t, func(ctx context.Context) {
		h.o.state.PlatformFaults[f.ID] = f
		for _, hold := range f.Holds {
			h.o.state.FaultHolds[hold.IssueID] = f.ID
		}
		savePlatformFault(ctx, h.o.store, f, time.Time{}, discardLogger())
	})
}

func TestReconcilePlatformFaultHolds_NonQuestionAutoPruneAndRestart(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	terminalStates := []string{"Done", "Canceled"}
	state := NewState(5000, 4, 0, nil, AgentTotals{})
	h, tracker, person, obs := faultReconcileHarness(t, state)

	var checkerCalls atomic.Int32
	h.o.faultChecker = func(context.Context, PlatformFaultCheck) error {
		checkerCalls.Add(1)
		return errors.New("still failing")
	}

	exportFault := &PlatformFault{
		ID:          "pf-export",
		Signature:   "export | git_push | refused",
		Class:       "unclassified",
		Step:        "export",
		Cause:       "push refused",
		RecordedAt:  now,
		NextCheckAt: now.Add(PlatformFaultCheckInterval),
		Holds: []PlatformFaultHold{
			{IssueID: "id-exp", Identifier: "ONS-10", HeldAt: now},
		},
	}
	workerFault := &PlatformFault{
		ID:          "pf-worker",
		Signature:   "remote_run | worker_lost | lease expired",
		Class:       "worker_lost",
		Step:        "remote_run",
		Cause:       "worker lease expired",
		RecordedAt:  now.Add(time.Second),
		NextCheckAt: now.Add(PlatformFaultCheckInterval),
		Holds: []PlatformFaultHold{
			{IssueID: "id-wrk", Identifier: "ONS-11", HeldAt: now},
		},
	}
	scopeFault := &PlatformFault{
		ID:          "pf-scope",
		Signature:   healthSignature(healthClassTokenScope, "the token is missing the `workflow` scope"),
		Class:       healthClassTokenScope,
		Step:        healthStep,
		Cause:       "missing workflow scope",
		Action:      &failcause.PersonAction{Action: "Add workflow scope", Where: "GitHub"},
		RecordedAt:  now.Add(2 * time.Second),
		NextCheckAt: now.Add(PlatformFaultCheckInterval),
		Holds: []PlatformFaultHold{
			{IssueID: "id-scp", Identifier: "ONS-12", HeldAt: now},
		},
	}
	sessionFault := &PlatformFault{
		ID:          "pf-session",
		Signature:   "agent_session_start | agent_runtime | executable file not found",
		Class:       "agent_runtime",
		Step:        "agent_session_start",
		Cause:       "agent runtime missing",
		Action:      &failcause.PersonAction{Action: "Install runtime", Where: "host"},
		RecordedAt:  now.Add(3 * time.Second),
		NextCheckAt: now.Add(PlatformFaultCheckInterval),
		Holds: []PlatformFaultHold{
			{IssueID: "id-ses", Identifier: "ONS-13", HeldAt: now},
		},
	}
	for _, f := range []*PlatformFault{exportFault, workerFault, scopeFault, sessionFault} {
		seedOpenFault(t, h, f)
	}

	// Active and non-terminal states keep every non-question fault open,
	// even when a story moves between non-terminal states.
	candidates := []domain.Issue{
		{ID: "id-exp", Identifier: "ONS-10", State: "In Review"},
	}
	tracker.setStates(map[string]string{
		"id-wrk": "In Progress",
		"id-scp": "Todo",
		"id-ses": "In Review",
	})
	h.onLoop(t, func(ctx context.Context) {
		h.o.reconcilePlatformFaultHolds(ctx, candidates, terminalStates)
	})
	if calls := tracker.recordedCalls(); len(calls) != 1 || !slices.Equal(calls[0], []string{"id-scp", "id-ses", "id-wrk"}) {
		t.Fatalf("FetchIssueStatesByIDs calls = %v, want one batched lookup for [id-scp id-ses id-wrk]", calls)
	}
	h.onLoop(t, func(context.Context) {
		if len(h.o.state.PlatformFaults) != 4 {
			t.Fatalf("open faults while active = %d, want 4", len(h.o.state.PlatformFaults))
		}
		if len(h.o.state.FaultHolds) != 4 {
			t.Fatalf("fault holds while active = %d, want 4", len(h.o.state.FaultHolds))
		}
	})
	if obs.calls.Load() != 0 {
		t.Errorf("observer calls while active = %d, want 0", obs.calls.Load())
	}

	// All held stories transition to terminal states (mixed case): one
	// from candidates, three from the single batched lookup.
	tracker.resetCalls()
	candidates = []domain.Issue{
		{ID: "id-exp", Identifier: "ONS-10", State: "done"},
	}
	tracker.setStates(map[string]string{
		"id-wrk": "CANCELED",
		"id-scp": "Done",
		"id-ses": "canceled",
	})
	h.onLoop(t, func(ctx context.Context) {
		h.o.reconcilePlatformFaultHolds(ctx, candidates, terminalStates)
	})
	if calls := tracker.recordedCalls(); len(calls) != 1 || !slices.Equal(calls[0], []string{"id-scp", "id-ses", "id-wrk"}) {
		t.Fatalf("FetchIssueStatesByIDs calls = %v, want one batched lookup for [id-scp id-ses id-wrk]", calls)
	}
	h.onLoop(t, func(ctx context.Context) {
		if len(h.o.state.PlatformFaults) != 0 {
			t.Errorf("open faults after terminal prune = %v, want empty", h.o.state.PlatformFaults)
		}
		if len(h.o.state.FaultHolds) != 0 {
			t.Errorf("fault holds after terminal prune = %v, want empty", h.o.state.FaultHolds)
		}
		for _, f := range []*PlatformFault{exportFault, workerFault, scopeFault, sessionFault} {
			if len(f.Holds) != 0 {
				t.Errorf("%s holds after prune = %v, want empty", f.ID, f.Holds)
			}
		}
		if due := dueFaultChecks(h.o.state, now.Add(2*PlatformFaultCheckInterval)); len(due) != 0 {
			t.Errorf("due fault checks after prune = %+v, want none", due)
		}
		h.o.startDueFaultChecks(ctx, now.Add(2*PlatformFaultCheckInterval))
	})
	h.o.state.TrackerOpsWg.Wait()
	if checkerCalls.Load() != 0 {
		t.Errorf("faultChecker calls after prune = %d, want 0", checkerCalls.Load())
	}
	if obs.calls.Load() != 1 {
		t.Errorf("observer calls after prune = %d, want 1", obs.calls.Load())
	}
	if got := sent(h, person); len(got) != 0 {
		t.Errorf("person notifications for non-question faults = %+v, want none", got)
	}

	// Persistence and restart safety: pruned faults are resolved in SQLite
	// and do not resurrect on PopulatePlatformFaults.
	rows, err := h.store.LoadOpenPlatformFaults(t.Context())
	if err != nil {
		t.Fatalf("LoadOpenPlatformFaults: %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("stored open faults after prune = %+v, want none", rows)
	}
	restarted := NewState(5000, 4, 0, nil, AgentTotals{})
	PopulatePlatformFaults(restarted, rows, discardLogger())
	if len(restarted.PlatformFaults) != 0 || len(restarted.FaultHolds) != 0 {
		t.Fatalf("restarted faults = %v, holds = %v, want empty", restarted.PlatformFaults, restarted.FaultHolds)
	}
}

func TestReconcilePlatformFaultHolds_PartialTerminalHoldPruning(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	terminalStates := []string{"Done", "Canceled"}
	state := NewState(5000, 4, 0, nil, AgentTotals{})
	h, tracker, _, obs := faultReconcileHarness(t, state)

	fault := &PlatformFault{
		ID:          "pf-partial",
		Signature:   "export | git_push | refused",
		Class:       "token_scope",
		Step:        "export",
		Cause:       "push refused",
		Action:      &failcause.PersonAction{Action: "Add workflow scope", Where: "GitHub"},
		RecordedAt:  now,
		NextCheckAt: now.Add(PlatformFaultCheckInterval),
		Holds: []PlatformFaultHold{
			{IssueID: "id-a", Identifier: "ONS-20", HeldAt: now},
			{IssueID: "id-b", Identifier: "ONS-21", HeldAt: now.Add(time.Second)},
		},
	}
	seedOpenFault(t, h, fault)

	// Story A becomes terminal while story B remains active.
	candidates := []domain.Issue{{ID: "id-b", Identifier: "ONS-21", State: "In Progress"}}
	tracker.setStates(map[string]string{"id-a": "done"})
	h.onLoop(t, func(ctx context.Context) {
		h.o.reconcilePlatformFaultHolds(ctx, candidates, terminalStates)
	})
	h.onLoop(t, func(context.Context) {
		f := h.o.state.PlatformFaults["pf-partial"]
		if f == nil {
			t.Fatal("pf-partial was pruned while story B is still active")
		}
		if len(f.Holds) != 1 || f.Holds[0].IssueID != "id-b" {
			t.Fatalf("remaining holds = %+v, want only id-b", f.Holds)
		}
		if _, held := h.o.state.FaultHolds["id-a"]; held {
			t.Error("id-a is still in FaultHolds")
		}
		if got := h.o.state.FaultHolds["id-b"]; got != "pf-partial" {
			t.Errorf("FaultHolds[id-b] = %q, want pf-partial", got)
		}
	})
	if obs.calls.Load() != 1 {
		t.Errorf("observer calls after partial prune = %d, want 1", obs.calls.Load())
	}

	// Narrowed hold list is persisted in SQLite.
	rows, err := h.store.LoadOpenPlatformFaults(t.Context())
	if err != nil {
		t.Fatalf("LoadOpenPlatformFaults: %v", err)
	}
	if len(rows) != 1 || len(rows[0].Holds) != 1 || rows[0].Holds[0].IssueID != "id-b" {
		t.Fatalf("stored open faults after partial prune = %+v, want pf-partial holding only id-b", rows)
	}

	// Once story B also becomes terminal, the fault prunes completely.
	tracker.setStates(map[string]string{"id-b": "Canceled"})
	h.onLoop(t, func(ctx context.Context) {
		h.o.reconcilePlatformFaultHolds(ctx, nil, terminalStates)
	})
	h.onLoop(t, func(context.Context) {
		if _, open := h.o.state.PlatformFaults["pf-partial"]; open {
			t.Error("pf-partial is still open after all held stories became terminal")
		}
		if len(h.o.state.FaultHolds) != 0 {
			t.Errorf("FaultHolds = %v, want empty", h.o.state.FaultHolds)
		}
	})
	rows, err = h.store.LoadOpenPlatformFaults(t.Context())
	if err != nil || len(rows) != 0 {
		t.Fatalf("stored open faults after final prune = %+v, %v, want none", rows, err)
	}
}

func TestReconcilePlatformFaultHolds_ZeroHoldHealthFaultPreserved(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	terminalStates := []string{"Done", "Canceled"}
	state := NewState(5000, 4, 0, nil, AgentTotals{})
	h, tracker, _, obs := faultReconcileHarness(t, state)

	machineFault := &PlatformFault{
		ID:          "pf-health-machine",
		Signature:   healthSignature(healthClassMachine, healthKeyWorker+"box-1"),
		Class:       healthClassMachine,
		Step:        healthStep,
		Cause:       "worker box-1 unreachable",
		Action:      &failcause.PersonAction{Action: "Restart worker box-1", Where: "box-1"},
		RecordedAt:  now,
		NextCheckAt: now.Add(PlatformFaultCheckInterval),
	}
	deployFault := &PlatformFault{
		ID:          "pf-health-deploy",
		Signature:   healthSignature(healthClassDeploy, healthKeyDeploy),
		Class:       healthClassDeploy,
		Step:        healthStep,
		Cause:       "deploy failed",
		Action:      &failcause.PersonAction{Action: "Fix deploy", Where: "host"},
		RecordedAt:  now.Add(time.Second),
		NextCheckAt: now.Add(PlatformFaultCheckInterval),
	}
	seedOpenFault(t, h, machineFault)
	seedOpenFault(t, h, deployFault)

	// Reconciling with only zero-hold health faults leaves them untouched
	// and performs no tracker lookup.
	h.onLoop(t, func(ctx context.Context) {
		h.o.reconcilePlatformFaultHolds(ctx, nil, terminalStates)
	})
	if calls := tracker.recordedCalls(); len(calls) != 0 {
		t.Errorf("FetchIssueStatesByIDs calls for zero-hold faults = %v, want none", calls)
	}
	if obs.calls.Load() != 0 {
		t.Errorf("observer calls = %d, want 0", obs.calls.Load())
	}

	// Even when a held fault prunes in the same tick, zero-hold health
	// faults stay open and eligible for future health checks.
	heldFault := &PlatformFault{
		ID:          "pf-held",
		Signature:   "export | git_push | refused",
		Class:       "unclassified",
		Step:        "export",
		Cause:       "push refused",
		RecordedAt:  now.Add(2 * time.Second),
		NextCheckAt: now.Add(PlatformFaultCheckInterval),
		Holds: []PlatformFaultHold{
			{IssueID: "id-done", Identifier: "ONS-30", HeldAt: now},
		},
	}
	seedOpenFault(t, h, heldFault)
	tracker.setStates(map[string]string{"id-done": "Done"})

	h.onLoop(t, func(ctx context.Context) {
		h.o.reconcilePlatformFaultHolds(ctx, nil, terminalStates)
		if _, open := h.o.state.PlatformFaults["pf-held"]; open {
			t.Error("pf-held was not pruned")
		}
		for _, id := range []string{"pf-health-machine", "pf-health-deploy"} {
			if _, open := h.o.state.PlatformFaults[id]; !open {
				t.Errorf("zero-hold health fault %s was falsely pruned", id)
			}
		}
		due := dueFaultChecks(h.o.state, now.Add(2*PlatformFaultCheckInterval))
		if len(due) != 2 {
			t.Errorf("due fault checks for zero-hold health faults = %d, want 2", len(due))
		}
	})
	rows, err := h.store.LoadOpenPlatformFaults(t.Context())
	if err != nil {
		t.Fatalf("LoadOpenPlatformFaults: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("stored open faults = %+v, want 2 zero-hold health faults", rows)
	}
}

func TestReconcilePlatformFaultHolds_TrackerErrorRetainsHolds(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	terminalStates := []string{"Done", "Canceled"}
	state := stateWithParked("id-q", "ONS-41")
	h, tracker, person, obs := faultReconcileHarness(t, state)

	exportFault := &PlatformFault{
		ID:          "pf-err-export",
		Signature:   "export | git_push | refused",
		Class:       "token_scope",
		Step:        "export",
		Cause:       "push refused",
		RecordedAt:  now,
		NextCheckAt: now.Add(PlatformFaultCheckInterval),
		Holds: []PlatformFaultHold{
			{IssueID: "id-exp", Identifier: "ONS-40", HeldAt: now},
		},
	}
	seedOpenFault(t, h, exportFault)

	q := credentialQuestion()
	q.Stories = []string{"ONS-41"}
	asked := h.o.Supervisor().AskPerson(t.Context(), q)
	if asked.Status != SupervisorDone {
		t.Fatalf("AskPerson = %+v, want done", asked)
	}
	_ = sent(h, person)
	obsBefore := obs.calls.Load()

	// Simulate a transient tracker error even if a partial map is returned
	// alongside the error: no hold may be dropped.
	tracker.setStates(map[string]string{"id-exp": "Done", "id-q": "Done"})
	tracker.setErr(errors.New("tracker 503 unavailable"))

	h.onLoop(t, func(ctx context.Context) {
		h.o.reconcilePlatformFaultHolds(ctx, nil, terminalStates)
		if f := h.o.state.PlatformFaults["pf-err-export"]; f == nil || len(f.Holds) != 1 {
			t.Errorf("export fault after tracker error = %+v, want 1 hold retained", f)
		}
		if f := h.o.state.PlatformFaults[asked.Fault.ID]; f == nil || len(f.Holds) != 1 {
			t.Errorf("question fault after tracker error = %+v, want 1 hold retained", f)
		}
		if h.o.state.FaultHolds["id-exp"] != "pf-err-export" {
			t.Errorf("FaultHolds[id-exp] = %q, want pf-err-export", h.o.state.FaultHolds["id-exp"])
		}
		if h.o.state.FaultHolds["id-q"] != asked.Fault.ID {
			t.Errorf("FaultHolds[id-q] = %q, want %s", h.o.state.FaultHolds["id-q"], asked.Fault.ID)
		}
	})
	if obs.calls.Load() != obsBefore {
		t.Errorf("observer calls changed on tracker error: got %d, want %d", obs.calls.Load(), obsBefore)
	}
	if got := sent(h, person); len(got) != 1 {
		t.Errorf("notifications after tracker error = %+v, want only initial question", got)
	}
	rows, err := h.store.LoadOpenPlatformFaults(t.Context())
	if err != nil || len(rows) != 2 {
		t.Fatalf("stored open faults after tracker error = %+v, %v, want 2", rows, err)
	}

	// When the tracker succeeds but omits an issue ID, that unobserved hold
	// stays retained while observed terminal holds are released.
	tracker.setErr(nil)
	tracker.setStates(map[string]string{"id-exp": "Done"})
	h.onLoop(t, func(ctx context.Context) {
		h.o.reconcilePlatformFaultHolds(ctx, nil, terminalStates)
		if _, open := h.o.state.PlatformFaults["pf-err-export"]; open {
			t.Error("pf-err-export should prune once observed terminal")
		}
		if f := h.o.state.PlatformFaults[asked.Fault.ID]; f == nil || len(f.Holds) != 1 {
			t.Errorf("unobserved question fault = %+v, want 1 hold retained", f)
		}
	})
}

func TestReconcilePlatformFaultHolds_SupervisorQuestionAlreadyTerminal(t *testing.T) {
	t.Parallel()
	terminalStates := []string{"Done", "Canceled"}

	t.Run("person question with empty initial state releases immediately", func(t *testing.T) {
		t.Parallel()
		state := stateWithParked("id-77", "ONS-77") // ParkedState is empty -> h.State starts empty
		h, tracker, person, obs := faultReconcileHarness(t, state)
		asked := h.o.Supervisor().AskPerson(t.Context(), credentialQuestion())
		if asked.Status != SupervisorDone {
			t.Fatalf("AskPerson = %+v, want done", asked)
		}
		_ = sent(h, person)
		obsBefore := obs.calls.Load()

		h.onLoop(t, func(context.Context) {
			f := h.o.state.PlatformFaults[asked.Fault.ID]
			if f == nil || len(f.Holds) != 1 || f.Holds[0].State != "" {
				t.Fatalf("initial question hold = %+v, want empty h.State", f)
			}
		})

		tracker.setStates(map[string]string{"id-77": "done"})
		h.onLoop(t, func(ctx context.Context) {
			h.o.reconcilePlatformFaultHolds(ctx, nil, terminalStates)
			if _, open := h.o.state.PlatformFaults[asked.Fault.ID]; open {
				t.Error("question stayed open after first observation was already terminal")
			}
			if _, held := h.o.state.FaultHolds["id-77"]; held {
				t.Error("id-77 is still in FaultHolds")
			}
		})
		if obs.calls.Load() != obsBefore+1 {
			t.Errorf("observer calls = %d, want %d", obs.calls.Load(), obsBefore+1)
		}
		got := sent(h, person)
		if len(got) != 2 || got[1].Envelope.EventType != domain.EventQuestionClosed {
			t.Fatalf("notifications = %+v, want question.for_person then question.closed", got)
		}
		if closed := questionOf(t, got[1]); closed.QuestionID != asked.Fault.ID || closed.Closed != domain.QuestionClosedStateChanged || !slices.Equal(closed.Stories, []string{"ONS-77"}) {
			t.Errorf("closed facts = %+v, want %s state_changed for ONS-77", closed, asked.Fault.ID)
		}
		rows, err := h.store.LoadOpenPlatformFaults(t.Context())
		if err != nil || len(rows) != 0 {
			t.Fatalf("stored open faults = %+v, %v, want none", rows, err)
		}
	})

	t.Run("non-person question releases without notifying a person", func(t *testing.T) {
		t.Parallel()
		state := stateWithParked("id-77", "ONS-77")
		h, tracker, person, _ := faultReconcileHarness(t, state)
		asked := h.o.Supervisor().AskPerson(t.Context(), liveProofQuestion())
		if asked.Status != SupervisorDone {
			t.Fatalf("AskPerson = %+v, want done", asked)
		}
		tracker.setStates(map[string]string{"id-77": "CANCELED"})
		h.onLoop(t, func(ctx context.Context) {
			h.o.reconcilePlatformFaultHolds(ctx, nil, terminalStates)
			if _, open := h.o.state.PlatformFaults[asked.Fault.ID]; open {
				t.Error("live-proof question stayed open after already-terminal observation")
			}
		})
		if got := sent(h, person); len(got) != 0 {
			t.Errorf("notifications for non-person question = %+v, want none", got)
		}
	})

	t.Run("mixed empty states release terminal hold and backfill active hold", func(t *testing.T) {
		t.Parallel()
		state := stateWithParkedStories(map[string]string{"id-77": "ONS-77", "id-39": "ONS-39"})
		h, tracker, person, _ := faultReconcileHarness(t, state)
		q := credentialQuestion()
		q.Stories = []string{"ONS-77", "ONS-39"}
		asked := h.o.Supervisor().AskPerson(t.Context(), q)
		if asked.Status != SupervisorDone {
			t.Fatalf("AskPerson = %+v, want done", asked)
		}
		_ = sent(h, person)

		tracker.setStates(map[string]string{"id-77": "Done", "id-39": "In Progress"})
		h.onLoop(t, func(ctx context.Context) {
			h.o.reconcilePlatformFaultHolds(ctx, nil, terminalStates)
			f := h.o.state.PlatformFaults[asked.Fault.ID]
			if f == nil || len(f.Holds) != 1 || f.Holds[0].IssueID != "id-39" || f.Holds[0].State != "In Progress" {
				t.Fatalf("question after mixed observation = %+v, want only id-39 backfilled with In Progress", f)
			}
			if _, held := h.o.state.FaultHolds["id-77"]; held {
				t.Error("already-terminal id-77 is still held")
			}
		})
		if got := sent(h, person); len(got) != 1 {
			t.Errorf("notifications while id-39 remains held = %+v, want only initial question", got)
		}
		rows, err := h.store.LoadOpenPlatformFaults(t.Context())
		if err != nil || len(rows) != 1 || len(rows[0].Holds) != 1 || rows[0].Holds[0].State != "In Progress" {
			t.Fatalf("stored open faults = %+v, %v, want id-39 backfilled with In Progress", rows, err)
		}
	})
}

func TestReconcilePlatformFaultHolds_HandleTickPrunesTerminalFault(t *testing.T) {
	t.Parallel()
	now := time.Now().UTC()
	cfg := runConfig(t, stagedRulesRaw())
	cfg.Tracker.TerminalStates = []string{"Done", "Canceled"}

	store := openRepeatedFailureStore(t)
	h := newRunHarness(t, cfg, "kind-a", "kind-b", "kind-c")
	h.orchestratorStore = store
	h.tracker.fetchStatesFn = func(_ context.Context, ids []string) (map[string]string, error) {
		out := make(map[string]string, len(ids))
		for _, id := range ids {
			if id == "id-tick-done" {
				out[id] = "done"
			}
		}
		return out, nil
	}
	h.build()

	fault := &PlatformFault{
		ID:          "pf-tick-export",
		Signature:   "export | git_push | refused",
		Class:       "token_scope",
		Step:        "export",
		Cause:       "push refused",
		RecordedAt:  now,
		NextCheckAt: now.Add(PlatformFaultCheckInterval),
		Holds: []PlatformFaultHold{
			{IssueID: "id-tick-done", Identifier: "ONS-99", HeldAt: now},
		},
	}
	h.state.PlatformFaults[fault.ID] = fault
	h.state.FaultHolds["id-tick-done"] = fault.ID
	savePlatformFault(t.Context(), store, fault, time.Time{}, discardLogger())

	h.o.handleTick(t.Context())

	if _, open := h.state.PlatformFaults[fault.ID]; open {
		t.Error("handleTick did not prune terminal platform fault")
	}
	if _, held := h.state.FaultHolds["id-tick-done"]; held {
		t.Error("handleTick did not clear FaultHolds entry")
	}
	rows, err := store.LoadOpenPlatformFaults(t.Context())
	if err != nil || len(rows) != 0 {
		t.Fatalf("stored open faults after handleTick = %+v, %v, want none", rows, err)
	}
}
