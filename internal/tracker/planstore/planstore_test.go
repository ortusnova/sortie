package planstore

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/plan"
)

var states = domain.TrackerStates{
	Active:     []string{"Todo", "In Progress"},
	Terminal:   []string{"Done", "Canceled"},
	InProgress: "In Progress",
	Release:    "Todo",
	Backlog:    "Backlog",
	Cancel:     "Canceled",
	Done:       "Done",
}

func story(key, state string) plan.Node {
	change, _, _ := strings.Cut(key, "/")
	kind := "story"
	n := plan.Node{PlanKey: key, Kind: plan.KindStory, Change: change, Title: "Do " + key, Body: "body of " + key,
		Approval: plan.ApprovalDraft, DeliverableKind: &kind, Covers: []string{}, AcceptanceCriteria: []string{},
		State: state, Review: plan.ReviewCriteria}
	if state == plan.StateApproved {
		n.Approval = plan.ApprovalApproved
	}
	return n
}

func graph(t *testing.T, nodes []plan.Node, blocks ...plan.BlockEdge) []byte {
	t.Helper()
	g := plan.Graph{SchemaVersion: 3, SourceDigest: "sha256:" + strings.Repeat("0", 64),
		Parents: []plan.ParentEdge{}, Blocks: append([]plan.BlockEdge{}, blocks...), UnplannedChanges: []string{}}
	epics := map[string]bool{}
	for _, n := range nodes {
		if !epics[n.Change] {
			epics[n.Change] = true
			g.Nodes = append(g.Nodes, plan.Node{PlanKey: n.Change, Kind: plan.KindEpic, Change: n.Change, Title: n.Change,
				Approval: plan.ApprovalDraft, Covers: []string{}, AcceptanceCriteria: []string{}})
		}
		g.Nodes = append(g.Nodes, n)
		g.Parents = append(g.Parents, plan.ParentEdge{Child: n.PlanKey, Parent: n.Change})
	}
	raw, err := json.Marshal(g)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

type fakeRun struct {
	out []byte
	err error
}

func (f *fakeRun) run(context.Context, []string) ([]byte, error) { return f.out, f.err }

func newAdapter(t *testing.T, out []byte, stateFile string) (*Adapter, *fakeRun) {
	t.Helper()
	if stateFile == "" {
		stateFile = filepath.Join(t.TempDir(), "live.json")
	}
	a, err := New(map[string]any{"graph_command": []any{"planlib", "graph"}, "state_file": stateFile})
	if err != nil {
		t.Fatal(err)
	}
	ad := a.(*Adapter)
	f := &fakeRun{out: out}
	ad.run = f.run
	ad.SetTrackerStates(func() domain.TrackerStates { return states })
	return ad, f
}

func keys(issues []domain.Issue) []string {
	var out []string
	for _, i := range issues {
		out = append(out, i.ID)
	}
	return out
}

func TestOnlyApprovedStoriesAreCandidates(t *testing.T) {
	t.Parallel()
	a, _ := newAdapter(t, graph(t, []plan.Node{
		story("billing/a", plan.StateApproved), story("billing/b", plan.StateDraft),
		story("billing/c", plan.StateNeedsRevision), story("billing/d", plan.StateRetired),
		story("billing/e", plan.StateCancelled), story("billing/f", plan.StateDelivered),
	}), "")
	got, err := a.FetchCandidateIssues(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(keys(got), ",") != "billing/a" {
		t.Fatalf("candidates = %v, want only billing/a", keys(got))
	}
	if got[0].Identifier != "billing--a" || got[0].State != "Todo" || got[0].Description != "body of billing/a" {
		t.Errorf("issue = %+v", got[0])
	}
	st, err := a.FetchIssueStatesByIDs(context.Background(), []string{"billing/b", "billing/c", "billing/d", "billing/e", "billing/f"})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"billing/b": "Backlog", "billing/c": "Backlog", "billing/d": "Canceled", "billing/e": "Canceled", "billing/f": "Done"}
	for k, v := range want {
		if st[k] != v {
			t.Errorf("state of %s = %q, want %q", k, st[k], v)
		}
	}
}

func TestAFailedGraphCommandOffersNothing(t *testing.T) {
	t.Parallel()
	a, f := newAdapter(t, nil, "")
	f.err = errors.New("exit status 2: the forge cannot be read")
	_, err := a.FetchCandidateIssues(context.Background())
	var te *domain.TrackerError
	if !errors.As(err, &te) || te.Kind != domain.ErrTrackerTransport || !strings.Contains(te.Message, "no story can be shown") {
		t.Fatalf("error = %v, want a transport error", err)
	}
}

func TestAGraphBeforeVersion3IsRefused(t *testing.T) {
	t.Parallel()
	raw := graph(t, []plan.Node{story("billing/a", plan.StateApproved)})
	var g map[string]any
	_ = json.Unmarshal(raw, &g)
	g["schema_version"] = 2
	for _, n := range g["nodes"].([]any) {
		m := n.(map[string]any)
		delete(m, "state")
	}
	raw, _ = json.Marshal(g)
	a, _ := newAdapter(t, raw, "")
	if _, err := a.FetchCandidateIssues(context.Background()); err == nil || !strings.Contains(err.Error(), "version 3") {
		t.Fatalf("error = %v, want version 3 needed", err)
	}
}

func TestSortiesStatesApplyOnlyWhileApproved(t *testing.T) {
	t.Parallel()
	stateFile := filepath.Join(t.TempDir(), "live.json")
	a, f := newAdapter(t, graph(t, []plan.Node{story("billing/a", plan.StateApproved)}), stateFile)
	ctx := context.Background()
	if _, err := a.FetchCandidateIssues(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.TransitionIssue(ctx, "billing/a", "In Progress"); err != nil {
		t.Fatal(err)
	}
	got, _ := a.FetchCandidateIssues(ctx)
	if len(got) != 1 || got[0].State != "In Progress" {
		t.Fatalf("after the transition: %+v", got)
	}

	// A restart keeps Sortie's state.
	b, _ := newAdapter(t, f.out, stateFile)
	got, _ = b.FetchCandidateIssues(ctx)
	if len(got) != 1 || got[0].State != "In Progress" {
		t.Fatalf("after a restart: %+v", got)
	}

	// A withdrawal takes the story out of the active states at the next read.
	f.out = graph(t, []plan.Node{story("billing/a", plan.StateNeedsRevision)})
	got, _ = a.FetchCandidateIssues(ctx)
	if len(got) != 0 {
		t.Fatalf("a withdrawn story is still a candidate: %+v", got)
	}
	st, _ := a.FetchIssueStatesByIDs(ctx, []string{"billing/a"})
	if st["billing/a"] != "Backlog" {
		t.Errorf("state = %q, want Backlog", st["billing/a"])
	}
}

func TestPullBackAndCancelAreRefused(t *testing.T) {
	t.Parallel()
	a, _ := newAdapter(t, graph(t, []plan.Node{story("billing/a", plan.StateApproved)}), "")
	for _, target := range []string{"Backlog", "canceled"} {
		err := a.TransitionIssue(context.Background(), "billing/a", target)
		if err == nil || !strings.Contains(err.Error(), "planlib decide") {
			t.Errorf("transition to %s: error = %v, want a refusal", target, err)
		}
	}
}

func TestBlockersCarryTheirStates(t *testing.T) {
	t.Parallel()
	a, _ := newAdapter(t, graph(t, []plan.Node{story("billing/a", plan.StateDelivered), story("billing/b", plan.StateApproved)},
		plan.BlockEdge{Blocker: "billing/a", Blocked: "billing/b"}), "")
	got, err := a.FetchCandidateIssues(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || len(got[0].BlockedBy) != 1 {
		t.Fatalf("candidates = %+v", got)
	}
	b := got[0].BlockedBy[0]
	if b.ID != "billing/a" || b.PlanKey != "billing/a" || b.State != "Done" || !b.Delivered {
		t.Errorf("blocker = %+v, want billing/a done and delivered", b)
	}
}

func TestCommentsAndLabelsAreKept(t *testing.T) {
	t.Parallel()
	stateFile := filepath.Join(t.TempDir(), "live.json")
	n := story("billing/a", plan.StateApproved)
	n.Repository = "homelab"
	a, f := newAdapter(t, graph(t, []plan.Node{n}), stateFile)
	ctx := context.Background()
	if err := a.CommentIssue(ctx, "billing/a", "parked: needs a person"); err != nil {
		t.Fatal(err)
	}
	if err := a.AddLabel(ctx, "billing/a", "Stage-Plan"); err != nil {
		t.Fatal(err)
	}
	if err := a.RemoveLabel(ctx, "billing/a", "sortie-review:criteria"); err != nil {
		t.Fatal(err)
	}
	b, _ := newAdapter(t, f.out, stateFile)
	iss, err := b.FetchIssueByID(ctx, "billing/a")
	if err != nil {
		t.Fatal(err)
	}
	if len(iss.Comments) != 1 || iss.Comments[0].Body != "parked: needs a person" || iss.Comments[0].Author != "sortie" {
		t.Errorf("comments = %+v", iss.Comments)
	}
	if strings.Join(iss.Labels, ",") != "sortie-repository:homelab,stage-plan" {
		t.Errorf("labels = %v", iss.Labels)
	}
}

func TestIdentifiersAndPlanKeys(t *testing.T) {
	t.Parallel()
	a, _ := newAdapter(t, graph(t, []plan.Node{story("repo-declared-egress/kit-credential-egress-rework", plan.StateApproved)}), "")
	ctx := context.Background()
	st, err := a.FetchIssueStatesByIdentifiers(ctx, []string{"repo-declared-egress--kit-credential-egress-rework", "ONS-139"})
	if err != nil {
		t.Fatal(err)
	}
	if len(st) != 1 || st["repo-declared-egress--kit-credential-egress-rework"] != "Todo" {
		t.Errorf("states by identifier = %v", st)
	}
	p, err := a.FindIssueByPlanKey(ctx, "repo-declared-egress/kit-credential-egress-rework")
	if err != nil || p.ID != "repo-declared-egress/kit-credential-egress-rework" {
		t.Errorf("FindIssueByPlanKey = %+v, %v", p, err)
	}
	if _, err := a.FindIssueByPlanKey(ctx, "billing/none"); err == nil {
		t.Error("an unknown plan key was found")
	}
}

func TestConfigIsChecked(t *testing.T) {
	t.Parallel()
	for name, cfg := range map[string]map[string]any{
		"no command":    {"state_file": "x"},
		"no state file": {"graph_command": []any{"planlib"}},
		"bad timeout":   {"graph_command": []any{"planlib"}, "state_file": "x", "command_timeout_ms": "soon"},
	} {
		if _, err := New(cfg); err == nil {
			t.Errorf("%s: New() accepted %v", name, cfg)
		}
	}
}

func TestTheCommandRuns(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "graph.json")
	if err := os.WriteFile(path, graph(t, []plan.Node{story("billing/a", plan.StateApproved)}), 0o600); err != nil {
		t.Fatal(err)
	}
	a, err := New(map[string]any{"graph_command": []any{"cat", path}, "state_file": filepath.Join(dir, "live.json")})
	if err != nil {
		t.Fatal(err)
	}
	a.SetTrackerStates(func() domain.TrackerStates { return states })
	got, err := a.FetchCandidateIssues(context.Background())
	if err != nil || len(got) != 1 {
		t.Fatalf("candidates = %v, %v", got, err)
	}
	b, _ := New(map[string]any{"graph_command": []any{"cat", filepath.Join(dir, "missing")}, "state_file": filepath.Join(dir, "live.json")})
	b.SetTrackerStates(func() domain.TrackerStates { return states })
	if _, err := b.FetchCandidateIssues(context.Background()); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Errorf("error = %v, want the command's stderr", err)
	}
}

func TestPlanGraphIsTheLastGraphRead(t *testing.T) {
	t.Parallel()
	a, f := newAdapter(t, graph(t, []plan.Node{story("billing/a", plan.StateDraft)}), "")
	g, err := a.PlanGraph(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(g.Nodes) != 2 || g.Nodes[0].Kind != plan.KindEpic || g.Nodes[1].PlanKey != "billing/a" {
		t.Fatalf("graph nodes = %+v, want the epic and billing/a", g.Nodes)
	}
	f.out = graph(t, []plan.Node{story("billing/a", plan.StateDraft), story("billing/b", plan.StateDraft)})
	if _, err := a.FetchCandidateIssues(context.Background()); err != nil {
		t.Fatal(err)
	}
	g, err = a.PlanGraph(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(g.Nodes) != 3 {
		t.Fatalf("graph after a candidate fetch has %d nodes, want 3", len(g.Nodes))
	}
}

func TestPlanGraphFailsWhenNoGraphCanBeRead(t *testing.T) {
	t.Parallel()
	a, f := newAdapter(t, nil, "")
	f.err = errors.New("exit status 2")
	if _, err := a.PlanGraph(context.Background()); err == nil {
		t.Fatal("PlanGraph succeeded with no graph, want the command's error")
	}
}
