package plan

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/registry"
)

func mirrorPass(t *testing.T, s *Syncer, g Graph, targets map[string]string) (Preview, MirrorResult, error) {
	t.Helper()
	p, err := ComputeMirror(context.Background(), g, s.Tracker(), targets, "Canceled")
	if err != nil {
		t.Fatal(err)
	}
	r, err := s.ApplyMirror(context.Background(), p)
	return p, r, err
}

func issueOf(f *fakeTracker, key string) *domain.PlanIssue {
	for _, i := range f.issues {
		if i.PlanKey == key {
			return i
		}
	}
	return nil
}

func TestMirrorHoldsEveryNodeInItsTargetState(t *testing.T) {
	t.Parallel()
	f := newFakeTracker()
	s := NewSyncer(f.tracker())
	g := newGraph().epic("billing", ApprovalDraft, "a", "b").block("billing/a", "billing/b").build()
	targets := map[string]string{"billing": "Backlog", "billing/a": "Todo", "billing/b": "Backlog"}

	p, r, err := mirrorPass(t, s, g, targets)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Creates) != 3 || len(p.SkippedDrafts) != 0 {
		t.Fatalf("creates = %d, skipped drafts = %v; want every node created, none skipped", len(p.Creates), p.SkippedDrafts)
	}
	if r.OwedWrites != 0 || r.OwedMoves != 0 || len(r.Failures) != 0 {
		t.Fatalf("result = %+v, want nothing owed", r)
	}
	if got := issueOf(f, "billing/a"); got.State != "Todo" || got.ParentID != issueOf(f, "billing").ID {
		t.Errorf("billing/a = %+v, want Todo under the epic", got)
	}
	if b := issueOf(f, "billing/b"); !slices.Contains(b.BlockedBy, issueOf(f, "billing/a").ID) {
		t.Errorf("billing/b is not blocked by billing/a")
	}

	p, r, err = mirrorPass(t, s, g, targets)
	if err != nil || p.Writes() != 0 || r.Written != 0 {
		t.Fatalf("second pass: %d planned, %d written, err %v; want none", p.Writes(), r.Written, err)
	}
}

func TestMirrorMovesIssuesAndCancelsOrphans(t *testing.T) {
	t.Parallel()
	f := newFakeTracker()
	s := NewSyncer(f.tracker())
	g := newGraph().epic("billing", ApprovalDraft, "a", "b").build()
	if _, _, err := mirrorPass(t, s, g, map[string]string{"billing/a": "Backlog", "billing/b": "Backlog"}); err != nil {
		t.Fatal(err)
	}

	issueOf(f, "billing/a").State = "Todo" // a person moved it
	smaller := newGraph().epic("billing", ApprovalDraft, "a").build()
	p, r, err := mirrorPass(t, s, smaller, map[string]string{"billing/a": "In Progress"})
	if err != nil {
		t.Fatal(err)
	}
	var moves []string
	for _, m := range p.Moves {
		moves = append(moves, m.PlanKey+">"+m.To)
	}
	if strings.Join(moves, ",") != "billing/a>In Progress,billing/b>Canceled" {
		t.Fatalf("moves = %v", moves)
	}
	if r.OwedMoves != 0 || issueOf(f, "billing/b").State != "Canceled" {
		t.Errorf("orphan state = %q, owed moves = %d", issueOf(f, "billing/b").State, r.OwedMoves)
	}
	p, _, _ = mirrorPass(t, s, smaller, map[string]string{"billing/a": "In Progress"})
	if len(p.Moves) != 0 || len(p.Orphans) != 1 {
		t.Errorf("third pass moves = %v, orphans = %v; want no move and the orphan still reported", p.Moves, p.Orphans)
	}
}

func TestMirrorSkipsWhatTheAdapterCannotHold(t *testing.T) {
	t.Parallel()
	f := newFakeTracker()
	tr := f.tracker()
	tr.Meta.WriteCapabilities = []registry.WriteCapability{registry.CapCreateIssue, registry.CapUpdateIssue, registry.CapSetParent}
	s := NewSyncer(tr)
	g := newGraph().epic("billing", ApprovalDraft, "a", "b").block("billing/a", "billing/b").build()

	p, r, err := mirrorPass(t, s, g, map[string]string{"billing/a": "Todo"})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(p.MissingCapabilities, []registry.WriteCapability{registry.CapLinkDependency}) || p.Skipped[registry.CapLinkDependency] != 1 {
		t.Fatalf("missing = %v, skipped = %v", p.MissingCapabilities, p.Skipped)
	}
	if r.OwedWrites != 1 || issueOf(f, "billing/a").State != "Todo" || issueOf(f, "billing/b") == nil {
		t.Errorf("result = %+v; want the issues and state written, the relation owed", r)
	}
	if len(issueOf(f, "billing/b").BlockedBy) != 0 {
		t.Error("a blocks relation was written without link_dependency")
	}
}

func TestMirrorWithoutParentsCreatesChildrenUnparented(t *testing.T) {
	t.Parallel()
	f := newFakeTracker()
	tr := f.tracker()
	tr.Meta.WriteCapabilities = []registry.WriteCapability{registry.CapCreateIssue}
	s := NewSyncer(tr)
	g := newGraph().epic("billing", ApprovalDraft, "a").build()
	if _, _, err := mirrorPass(t, s, g, nil); err != nil {
		t.Fatal(err)
	}
	if a := issueOf(f, "billing/a"); a == nil || a.ParentID != "" {
		t.Fatalf("billing/a = %+v, want it created without a parent", a)
	}
}

func TestMirrorPassesOverOneFailedWrite(t *testing.T) {
	t.Parallel()
	f := newFakeTracker()
	f.failAt, f.failKind = 1, domain.ErrTrackerPayload // the epic's create fails
	s := NewSyncer(f.tracker())
	g := newGraph().epic("billing", ApprovalDraft, "a", "b").block("billing/a", "billing/b").build()

	_, r, err := mirrorPass(t, s, g, nil)
	if err != nil {
		t.Fatalf("a payload error ended the pass: %v", err)
	}
	if len(r.Failures) != 1 || r.Failures[0].Op != "create" || r.Failures[0].PlanKey != "billing" {
		t.Fatalf("failures = %+v, want the epic's create", r.Failures)
	}
	if a := issueOf(f, "billing/a"); a == nil || a.ParentID != "" {
		t.Fatalf("billing/a = %+v, want it created without its parent", a)
	}
	if r.OwedWrites != 1 {
		t.Errorf("owed writes = %d, want the failed create", r.OwedWrites)
	}

	p, r, err := mirrorPass(t, s, g, nil)
	if err != nil || len(r.Failures) != 0 || len(p.Parents) != 2 || issueOf(f, "billing/a").ParentID == "" {
		t.Fatalf("next pass: parents planned %d, failures %v, err %v; want the epic created and both stories parented", len(p.Parents), r.Failures, err)
	}
}

func TestMirrorStopsOnTransportError(t *testing.T) {
	t.Parallel()
	f := newFakeTracker()
	f.failAt = 2
	s := NewSyncer(f.tracker())
	g := newGraph().epic("billing", ApprovalDraft, "a", "b").build()

	_, r, err := mirrorPass(t, s, g, nil)
	if err == nil {
		t.Fatal("a transport error did not end the pass")
	}
	if r.Written != 1 || r.OwedWrites < 2 {
		t.Errorf("result = %+v; want one write made and the rest owed", r)
	}
}

func TestMirrorReportsRepositoriesWithoutRefusing(t *testing.T) {
	t.Parallel()
	f := newFakeTracker()
	tr := f.tracker()
	tr.Repositories = func() []string { return []string{"web"} }
	s := NewSyncer(tr)
	g := newGraph().epic("billing", ApprovalDraft, "a").build()
	g.SchemaVersion = 2
	g.Nodes[1].Repository = "api"

	p, _, err := mirrorPass(t, s, g, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.UnlistedRepositories) != 1 || !slices.Contains(issueOf(f, "billing/a").Labels, RepositoryLabelPrefix+"api") {
		t.Fatalf("unlisted = %v, labels = %v; want it reported and labelled", p.UnlistedRepositories, issueOf(f, "billing/a").Labels)
	}
}
