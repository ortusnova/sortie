package mirror_test

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/plan"
)

// fakeMirror is an in-memory tracker that implements every write
// capability, as a mirror's adapter would.
type fakeMirror struct {
	domain.TrackerAdapter

	mu       sync.Mutex
	issues   []*domain.PlanIssue
	comments map[string][]domain.Comment
	seq      int
}

func newFakeMirror() *fakeMirror { return &fakeMirror{comments: map[string][]domain.Comment{}} }

func (f *fakeMirror) byID(id string) (*domain.PlanIssue, error) {
	for _, i := range f.issues {
		if i.ID == id {
			return i, nil
		}
	}
	return nil, &domain.TrackerError{Kind: domain.ErrTrackerNotFound, Message: id}
}

func (f *fakeMirror) ListPlanIssues(_ context.Context, includeUnkeyed bool) ([]domain.PlanIssue, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := []domain.PlanIssue{}
	for _, i := range f.issues {
		if includeUnkeyed || i.PlanKey != "" {
			c := *i
			c.BlockedBy = slices.Clone(i.BlockedBy)
			c.Labels = slices.Clone(i.Labels)
			out = append(out, c)
		}
	}
	return out, nil
}

func (f *fakeMirror) FindIssueByPlanKey(ctx context.Context, key string) (domain.PlanIssue, error) {
	all, _ := f.ListPlanIssues(ctx, false)
	for _, i := range all {
		if i.PlanKey == key {
			return i, nil
		}
	}
	return domain.PlanIssue{}, &domain.TrackerError{Kind: domain.ErrTrackerNotFound, Message: key}
}

func (f *fakeMirror) CreateIssue(_ context.Context, in domain.NewIssue) (domain.CreatedIssue, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seq++
	id := fmt.Sprintf("m-%d", f.seq)
	f.issues = append(f.issues, &domain.PlanIssue{ID: id, Identifier: strings.ToUpper(id), PlanKey: in.PlanKey, Kind: in.Kind,
		Title: in.Title, BodyDigest: plan.BodyDigest(in.Body), State: cmp.Or(in.State, "Default"), ParentID: in.ParentID,
		BlockedBy: []string{}, Labels: []string{}})
	return domain.CreatedIssue{ID: id, Identifier: strings.ToUpper(id)}, nil
}

func (f *fakeMirror) UpdateIssue(_ context.Context, id string, fields domain.IssueFields) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	i, err := f.byID(id)
	if err != nil {
		return err
	}
	if fields.Title != nil {
		i.Title = *fields.Title
	}
	if fields.Body != nil {
		i.BodyDigest = plan.BodyDigest(*fields.Body)
	}
	if fields.Kind != nil {
		i.Kind = *fields.Kind
	}
	return nil
}

func (f *fakeMirror) SetParent(_ context.Context, id, parentID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	i, err := f.byID(id)
	if err != nil {
		return err
	}
	i.ParentID = parentID
	return nil
}

func (f *fakeMirror) AddDependency(_ context.Context, blockerID, blockedID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, err := f.byID(blockedID)
	if err != nil {
		return err
	}
	if !slices.Contains(b.BlockedBy, blockerID) {
		b.BlockedBy = append(b.BlockedBy, blockerID)
	}
	return nil
}

func (f *fakeMirror) RemoveDependency(_ context.Context, blockerID, blockedID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, err := f.byID(blockedID)
	if err != nil {
		return err
	}
	b.BlockedBy = slices.DeleteFunc(b.BlockedBy, func(s string) bool { return s == blockerID })
	return nil
}

func (f *fakeMirror) SetApproval(_ context.Context, id string, a domain.PlanApproval) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	i, err := f.byID(id)
	if err != nil {
		return err
	}
	i.Approval = &a
	return nil
}

func (f *fakeMirror) TransitionIssue(_ context.Context, id, state string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	i, err := f.byID(id)
	if err != nil {
		return err
	}
	i.State = state
	return nil
}

func (f *fakeMirror) AddLabel(_ context.Context, id, label string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	i, err := f.byID(id)
	if err != nil {
		return err
	}
	if !slices.Contains(i.Labels, label) {
		i.Labels = append(i.Labels, label)
	}
	return nil
}

func (f *fakeMirror) RemoveLabel(_ context.Context, id, label string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	i, err := f.byID(id)
	if err != nil {
		return err
	}
	i.Labels = slices.DeleteFunc(i.Labels, func(l string) bool { return strings.EqualFold(l, label) })
	return nil
}

func (f *fakeMirror) CommentIssue(_ context.Context, id, text string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, err := f.byID(id); err != nil {
		return err
	}
	f.seq++
	f.comments[id] = append(f.comments[id], domain.Comment{ID: fmt.Sprint(f.seq), Body: text})
	return nil
}

func (f *fakeMirror) FetchIssueComments(_ context.Context, id string) ([]domain.Comment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]domain.Comment{}, f.comments[id]...), nil
}
