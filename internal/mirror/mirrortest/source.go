// Package mirrortest is the conformance suite every mirror adapter passes.
// It drives a fake plan graph source and checks the mirror only through
// the tracker adapter contract and the mirror's status, so it names no
// tracker kind and reads no adapter's own configuration block.
package mirrortest

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/sortie-ai/sortie/internal/config"
	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/plan"
)

// SourceStates is the tracker section of the fake source: a state for
// every role.
var SourceStates = config.TrackerConfig{
	BacklogState: "src-backlog", ReleaseState: "src-todo", InProgressState: "src-doing",
	HandoffState: "src-review", NoChangeState: "src-review", DoneState: "src-done", CancelState: "src-canceled",
}

// Source is an in-memory plan graph source: the plan graph, each story's
// tracker state, and the comments Sortie posted on each story.
type Source struct {
	domain.TrackerAdapter

	mu       sync.Mutex
	graph    plan.Graph
	states   map[string]string
	comments map[string][]domain.Comment
	nextID   int
	failRead error
}

// NewSource returns a source with an empty graph.
func NewSource() *Source {
	return &Source{
		graph: plan.Graph{SchemaVersion: 3, SourceDigest: "sha256:" + strings.Repeat("0", 64),
			Nodes: []plan.Node{}, Parents: []plan.ParentEdge{}, Blocks: []plan.BlockEdge{}, UnplannedChanges: []string{}},
		states:   map[string]string{},
		comments: map[string][]domain.Comment{},
	}
}

// AddEpic adds an epic and its stories, each in the tracker state of its
// role, and returns the stories' plan keys.
func (s *Source) AddEpic(change string, stories ...string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.graph.Nodes = append(s.graph.Nodes, plan.Node{PlanKey: change, Kind: plan.KindEpic, Change: change, Title: "Epic " + change,
		Body: "The change " + change + ".", Approval: plan.ApprovalDraft, Covers: []string{}, AcceptanceCriteria: []string{}})
	keys := make([]string, 0, len(stories))
	for _, st := range stories {
		key := change + "/" + st
		dk := "story"
		s.graph.Nodes = append(s.graph.Nodes, plan.Node{PlanKey: key, Kind: plan.KindStory, Change: change, Title: "Story " + st,
			Body: "The story " + st + ".", Approval: plan.ApprovalDraft, DeliverableKind: &dk, Covers: []string{},
			AcceptanceCriteria: []string{"it works"}, State: plan.StateDraft, Review: plan.ReviewHuman})
		s.graph.Parents = append(s.graph.Parents, plan.ParentEdge{Child: key, Parent: change})
		s.states[key] = SourceStates.BacklogState
		keys = append(keys, key)
	}
	return keys
}

// Block records that blocker blocks blocked.
func (s *Source) Block(blocker, blocked string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.graph.Blocks = append(s.graph.Blocks, plan.BlockEdge{Blocker: blocker, Blocked: blocked})
}

// Remove takes a story out of the graph.
func (s *Source) Remove(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.graph.Nodes = slices.DeleteFunc(s.graph.Nodes, func(n plan.Node) bool { return n.PlanKey == key })
	s.graph.Parents = slices.DeleteFunc(s.graph.Parents, func(e plan.ParentEdge) bool { return e.Child == key })
	s.graph.Blocks = slices.DeleteFunc(s.graph.Blocks, func(e plan.BlockEdge) bool { return e.Blocker == key || e.Blocked == key })
	delete(s.states, key)
}

// SetState sets a story's tracker state, and its graph state to the one
// the state's role comes from.
func (s *Source) SetState(key, state string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.states[key] = state
	for i, n := range s.graph.Nodes {
		if n.PlanKey != key {
			continue
		}
		switch state {
		case SourceStates.BacklogState:
			s.graph.Nodes[i].State, s.graph.Nodes[i].Approval = plan.StateDraft, plan.ApprovalDraft
		case SourceStates.DoneState:
			s.graph.Nodes[i].State, s.graph.Nodes[i].Approval = plan.StateDelivered, plan.ApprovalDraft
		case SourceStates.CancelState:
			s.graph.Nodes[i].State, s.graph.Nodes[i].Approval = plan.StateCancelled, plan.ApprovalDraft
		default:
			s.graph.Nodes[i].State, s.graph.Nodes[i].Approval = plan.StateApproved, plan.ApprovalApproved
		}
	}
}

// State returns a story's tracker state.
func (s *Source) State(key string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.states[key]
}

// Decide adds a person's decision record to a story.
func (s *Source) Decide(key, decision, by, reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, n := range s.graph.Nodes {
		if n.PlanKey == key {
			s.nextID++
			s.graph.Nodes[i].Decisions = append(s.graph.Nodes[i].Decisions, plan.Decision{
				Path: fmt.Sprintf("openspec/decisions/%d.yaml", s.nextID), Decision: decision, By: by,
				Commit: fmt.Sprintf("%040d", s.nextID), Digest: "sha256:" + strings.Repeat("1", 64), Reason: reason})
		}
	}
}

// FailReads makes every read fail with err; nil reads again.
func (s *Source) FailReads(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failRead = err
}

// PlanGraph returns a copy of the graph.
func (s *Source) PlanGraph(context.Context) (plan.Graph, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failRead != nil {
		return plan.Graph{}, s.failRead
	}
	g := s.graph
	g.Nodes = slices.Clone(s.graph.Nodes)
	for i := range g.Nodes {
		g.Nodes[i].Decisions = slices.Clone(g.Nodes[i].Decisions)
	}
	g.Parents = slices.Clone(s.graph.Parents)
	g.Blocks = slices.Clone(s.graph.Blocks)
	return g, nil
}

// ListPlanIssues returns every story, its ID its plan key.
func (s *Source) ListPlanIssues(context.Context, bool) ([]domain.PlanIssue, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failRead != nil {
		return nil, s.failRead
	}
	out := []domain.PlanIssue{}
	for _, n := range s.graph.Nodes {
		if n.Kind == plan.KindStory {
			out = append(out, domain.PlanIssue{ID: n.PlanKey, Identifier: n.PlanKey, PlanKey: n.PlanKey, Kind: domain.IssueKindStory,
				Title: n.Title, State: s.states[n.PlanKey], BlockedBy: []string{}})
		}
	}
	return out, nil
}

// FindIssueByPlanKey finds one story.
func (s *Source) FindIssueByPlanKey(ctx context.Context, key string) (domain.PlanIssue, error) {
	issues, err := s.ListPlanIssues(ctx, false)
	if err != nil {
		return domain.PlanIssue{}, err
	}
	for _, i := range issues {
		if i.PlanKey == key {
			return i, nil
		}
	}
	return domain.PlanIssue{}, &domain.TrackerError{Kind: domain.ErrTrackerNotFound, Message: key}
}

// CommentIssue records a comment Sortie posted on a story.
func (s *Source) CommentIssue(_ context.Context, id, text string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID++
	s.comments[id] = append(s.comments[id], domain.Comment{ID: fmt.Sprint(s.nextID), Author: "sortie", Body: text})
	return nil
}

// FetchIssueComments returns a story's comments, oldest first.
func (s *Source) FetchIssueComments(_ context.Context, id string) ([]domain.Comment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failRead != nil {
		return nil, s.failRead
	}
	return append([]domain.Comment{}, s.comments[id]...), nil
}

// TransitionIssue fails the test's goroutine: a mirror never writes to
// the tracker.
func (s *Source) TransitionIssue(context.Context, string, string) error {
	panic("mirrortest: the mirror moved a story in the tracker")
}
