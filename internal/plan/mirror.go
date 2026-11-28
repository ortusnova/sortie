package plan

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/registry"
)

// MoveOp moves a mirror issue to the state its plan node maps to.
type MoveOp struct {
	IssueRef
	From string `json:"from"`
	To   string `json:"to"`
}

// mirrorMode switches the diff to a mirror's: every node, no releases, and
// each issue moved to its target state.
type mirrorMode struct {
	targets map[string]string
}

// ComputeMirror reads the mirror's plan-keyed issues and computes the
// writes that make the mirror hold every node of g. targets gives the
// state each plan key's issue should be in; a key without one keeps its
// state, and a new issue starts in the mirror's default. An issue whose
// plan key left the graph moves to cancel, unless cancel is empty.
//
// Unlike [ComputePreview], drafts are mirrored, nothing is released, and
// a write the mirror's adapter lacks the capability for is left out and
// counted in [Preview.Skipped] instead of refusing the preview. A story
// is created without its parent when the parent cannot be set. The
// repository lists are reported and refuse nothing.
func ComputeMirror(ctx context.Context, g Graph, t Tracker, targets map[string]string, cancel string) (Preview, error) {
	f, ok := t.Adapter.(domain.PlanKeyFinder)
	if !ok {
		return Preview{}, &domain.TrackerError{Kind: domain.ErrTrackerUnsupportedOperation,
			Message: "the mirror's adapter cannot find issues by plan key"}
	}
	issues, err := f.ListPlanIssues(ctx, false)
	if err != nil {
		return Preview{}, err
	}
	p := diffMode(g, t, issues, &mirrorMode{targets: targets})

	if cancel != "" {
		for _, o := range p.Orphans {
			if issue := p.existing[o.PlanKey]; !strings.EqualFold(issue.State, cancel) {
				p.Moves = append(p.Moves, MoveOp{IssueRef: o, From: issue.State, To: cancel})
			}
		}
	}
	slices.SortFunc(p.Moves, func(a, b MoveOp) int { return cmp.Compare(a.PlanKey, b.PlanKey) })

	skipped := map[registry.WriteCapability]int{}
	if !t.Has(registry.CapCreateIssue) && len(p.Creates) > 0 {
		skipped[registry.CapCreateIssue] = len(p.Creates)
		p.Creates = []CreateOp{}
	}
	if !t.Has(registry.CapSetParent) {
		for i := range p.Creates {
			p.Creates[i].ParentKey = ""
		}
		if len(p.Parents) > 0 {
			skipped[registry.CapSetParent] = len(p.Parents)
			p.Parents = []ParentOp{}
		}
	}
	if !t.Has(registry.CapUpdateIssue) && len(p.Updates) > 0 {
		skipped[registry.CapUpdateIssue] = len(p.Updates)
		p.Updates = []UpdateOp{}
	}
	if !t.Has(registry.CapLinkDependency) && len(p.RelationsAdded)+len(p.RelationsRemoved) > 0 {
		skipped[registry.CapLinkDependency] = len(p.RelationsAdded) + len(p.RelationsRemoved)
		p.RelationsAdded, p.RelationsRemoved = []RelationOp{}, []RelationOp{}
	}
	p.MissingCapabilities = []registry.WriteCapability{}
	for _, c := range registry.AllWriteCapabilities() {
		if skipped[c] > 0 {
			p.MissingCapabilities = append(p.MissingCapabilities, c)
		}
	}
	if len(skipped) > 0 {
		p.Skipped = skipped
	}
	p.Counts = Counts{
		Creates: len(p.Creates), Updates: len(p.Updates), Parents: len(p.Parents),
		RelationsAdded: len(p.RelationsAdded), RelationsRemoved: len(p.RelationsRemoved), Orphans: len(p.Orphans),
		Releases: len(p.Releases), Labels: len(p.Labels), Approvals: len(p.Approvals),
	}
	return p, nil
}

// MirrorResult reports what [Syncer.ApplyMirror] wrote and what it owes.
type MirrorResult struct {
	// Written counts the writes made, moves among them.
	Written int `json:"written"`

	// OwedWrites counts the planned writes other than moves that were not
	// made: skipped for a missing capability, left out because an issue
	// they need has no ID, failed, or not reached.
	OwedWrites int `json:"owed_writes"`

	// OwedMoves counts the planned moves that were not made.
	OwedMoves int `json:"owed_moves"`

	// Failures lists each write that failed and was passed over. Never
	// nil.
	Failures []Failure `json:"failures"`

	// Issues maps each plan key to its mirror issue's ID, the issues
	// created by this apply among them.
	Issues map[string]string `json:"-"`

	// Moved lists the plan keys whose move was made.
	Moved []string `json:"-"`
}

// EndsMirrorPass reports whether err ends a mirror pass: the mirror cannot
// be reached or refuses Sortie, or the pass was cancelled. Any other error
// is one write's.
func EndsMirrorPass(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if te, ok := errors.AsType[*domain.TrackerError](err); ok {
		return te.Kind == domain.ErrTrackerTransport || te.Kind == domain.ErrTrackerAuth
	}
	return true
}

// ApplyMirror applies a preview from [ComputeMirror] in the order of a
// plan sync apply, with the moves where the releases are. A write that
// fails on its own is recorded and passed over; an error that ends the
// pass ([EndsMirrorPass]) is returned with the result so far. An op whose issue,
// or whose parent, blocker or blocked issue, has no ID is not written and
// is owed, except that a create whose parent has no ID creates the issue
// without its parent.
func (s *Syncer) ApplyMirror(ctx context.Context, p Preview) (MirrorResult, error) {
	s.apply.Lock()
	defer s.apply.Unlock()

	r := MirrorResult{Failures: []Failure{}, Issues: map[string]string{}}
	for _, c := range p.Skipped {
		r.OwedWrites += c
	}
	planned := len(p.Creates) + len(p.Parents) + len(p.Updates) + len(p.RelationsAdded) + len(p.RelationsRemoved) +
		len(p.Labels) + len(p.Approvals)
	movesPlanned := len(p.Moves)
	written, moved := 0, 0
	finish := func(err error) (MirrorResult, error) {
		r.Written = written + moved
		r.OwedWrites += planned - written
		r.OwedMoves = movesPlanned - moved
		return r, err
	}
	// attempt runs one write. It reports whether the pass goes on.
	attempt := func(op, key string, write func() error) (bool, error) {
		if err := write(); err != nil {
			if EndsMirrorPass(err) {
				return false, err
			}
			r.Failures = append(r.Failures, Failure{Op: op, PlanKey: key, Error: err.Error()})
			return true, nil
		}
		return true, nil
	}

	nodes := map[string]Node{}
	for _, n := range p.graph.Nodes {
		nodes[n.PlanKey] = n
	}
	for key, issue := range p.existing {
		r.Issues[key] = issue.ID
	}
	ids := r.Issues

	if len(p.Creates) > 0 {
		creator := s.tracker.Adapter.(domain.IssueCreator)
		for _, c := range p.Creates {
			n := nodes[c.PlanKey]
			in := domain.NewIssue{Title: c.Title, Body: n.Body, Kind: domain.IssueKind(c.Kind), PlanKey: c.PlanKey, State: c.State}
			if c.ParentKey != "" {
				in.ParentID = ids[c.ParentKey]
			}
			var created domain.CreatedIssue
			ok, err := attempt("create", c.PlanKey, func() error {
				var cerr error
				created, cerr = creator.CreateIssue(ctx, in)
				return cerr
			})
			if !ok {
				return finish(err)
			}
			if created.ID != "" {
				ids[c.PlanKey] = created.ID
				written++
			}
		}
	}
	if len(p.Parents) > 0 {
		parenter := s.tracker.Adapter.(domain.IssueParenter)
		for _, op := range p.Parents {
			parentID := ids[op.ParentKey]
			if parentID == "" {
				continue
			}
			before := len(r.Failures)
			ok, err := attempt("set_parent", op.PlanKey, func() error { return parenter.SetParent(ctx, op.IssueID, parentID) })
			if !ok {
				return finish(err)
			}
			if len(r.Failures) == before {
				written++
			}
		}
	}
	if len(p.Updates) > 0 {
		updater := s.tracker.Adapter.(domain.IssueUpdater)
		for _, op := range p.Updates {
			n := nodes[op.PlanKey]
			var fields domain.IssueFields
			for _, f := range op.Fields {
				switch f {
				case "title":
					title := strings.TrimSpace(n.Title)
					fields.Title = &title
				case "body":
					body := n.Body
					fields.Body = &body
				case "kind":
					kind := domain.IssueKind(n.Kind)
					fields.Kind = &kind
				}
			}
			before := len(r.Failures)
			ok, err := attempt("update", op.PlanKey, func() error { return updater.UpdateIssue(ctx, op.IssueID, fields) })
			if !ok {
				return finish(err)
			}
			if len(r.Failures) == before {
				written++
			}
		}
	}
	if len(p.RelationsAdded)+len(p.RelationsRemoved) > 0 {
		linker := s.tracker.Adapter.(domain.DependencyLinker)
		for _, rels := range []struct {
			op    string
			list  []RelationOp
			write func(blocker, blocked string) error
		}{
			{"add_relation", p.RelationsAdded, func(a, b string) error { return linker.AddDependency(ctx, a, b) }},
			{"remove_relation", p.RelationsRemoved, func(a, b string) error { return linker.RemoveDependency(ctx, a, b) }},
		} {
			for _, rel := range rels.list {
				blocker, blocked := ids[rel.Blocker], ids[rel.Blocked]
				if blocker == "" || blocked == "" {
					continue
				}
				before := len(r.Failures)
				ok, err := attempt(rels.op, rel.Blocked, func() error { return rels.write(blocker, blocked) })
				if !ok {
					return finish(err)
				}
				if len(r.Failures) == before {
					written++
				}
			}
		}
	}
	for _, op := range p.Labels {
		id := ids[op.PlanKey]
		if id == "" {
			continue
		}
		before := len(r.Failures)
		ok, err := attempt("label", op.PlanKey, func() error {
			if op.Add != "" {
				if err := s.tracker.Adapter.AddLabel(ctx, id, op.Add); err != nil {
					return err
				}
			}
			for _, l := range op.Remove {
				if err := s.tracker.Adapter.RemoveLabel(ctx, id, l); err != nil {
					return err
				}
			}
			return nil
		})
		if !ok {
			return finish(err)
		}
		if len(r.Failures) == before {
			written++
		}
	}
	if len(p.Approvals) > 0 {
		writer := s.tracker.Adapter.(domain.ApprovalWriter)
		for _, op := range p.Approvals {
			id := ids[op.PlanKey]
			if id == "" {
				continue
			}
			before := len(r.Failures)
			ok, err := attempt("set_approval", op.PlanKey, func() error {
				return writer.SetApproval(ctx, id, domain.PlanApproval{By: op.By, ByID: op.ByID, At: op.At})
			})
			if !ok {
				return finish(err)
			}
			if len(r.Failures) == before {
				written++
			}
		}
	}
	for _, op := range p.Moves {
		before := len(r.Failures)
		ok, err := attempt("move", op.PlanKey, func() error { return s.tracker.Adapter.TransitionIssue(ctx, op.IssueID, op.To) })
		if !ok {
			return finish(err)
		}
		if len(r.Failures) == before {
			moved++
			r.Moved = append(r.Moved, op.PlanKey)
		}
	}
	return finish(nil)
}
