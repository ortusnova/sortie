package mirrortest

import (
	"context"
	"sync/atomic"

	"github.com/sortie-ai/sortie/internal/domain"
)

// down wraps a mirror adapter so that every call fails with a transport
// error while it is down, as an unreachable tracker does. It forwards each
// optional write interface to the adapter it wraps.
type down struct {
	domain.TrackerAdapter
	isDown atomic.Bool
}

var errDown = &domain.TrackerError{Kind: domain.ErrTrackerTransport, Message: "mirrortest: the mirror is down"}

func (d *down) fail() error {
	if d.isDown.Load() {
		return errDown
	}
	return nil
}

func (d *down) ListPlanIssues(ctx context.Context, includeUnkeyed bool) ([]domain.PlanIssue, error) {
	if err := d.fail(); err != nil {
		return nil, err
	}
	return d.TrackerAdapter.(domain.PlanKeyFinder).ListPlanIssues(ctx, includeUnkeyed)
}

func (d *down) FindIssueByPlanKey(ctx context.Context, key string) (domain.PlanIssue, error) {
	if err := d.fail(); err != nil {
		return domain.PlanIssue{}, err
	}
	return d.TrackerAdapter.(domain.PlanKeyFinder).FindIssueByPlanKey(ctx, key)
}

func (d *down) CreateIssue(ctx context.Context, in domain.NewIssue) (domain.CreatedIssue, error) {
	if err := d.fail(); err != nil {
		return domain.CreatedIssue{}, err
	}
	return d.TrackerAdapter.(domain.IssueCreator).CreateIssue(ctx, in)
}

func (d *down) UpdateIssue(ctx context.Context, id string, f domain.IssueFields) error {
	if err := d.fail(); err != nil {
		return err
	}
	return d.TrackerAdapter.(domain.IssueUpdater).UpdateIssue(ctx, id, f)
}

func (d *down) SetParent(ctx context.Context, id, parentID string) error {
	if err := d.fail(); err != nil {
		return err
	}
	return d.TrackerAdapter.(domain.IssueParenter).SetParent(ctx, id, parentID)
}

func (d *down) AddDependency(ctx context.Context, blocker, blocked string) error {
	if err := d.fail(); err != nil {
		return err
	}
	return d.TrackerAdapter.(domain.DependencyLinker).AddDependency(ctx, blocker, blocked)
}

func (d *down) RemoveDependency(ctx context.Context, blocker, blocked string) error {
	if err := d.fail(); err != nil {
		return err
	}
	return d.TrackerAdapter.(domain.DependencyLinker).RemoveDependency(ctx, blocker, blocked)
}

func (d *down) SetApproval(ctx context.Context, id string, a domain.PlanApproval) error {
	if err := d.fail(); err != nil {
		return err
	}
	return d.TrackerAdapter.(domain.ApprovalWriter).SetApproval(ctx, id, a)
}

func (d *down) TransitionIssue(ctx context.Context, id, state string) error {
	if err := d.fail(); err != nil {
		return err
	}
	return d.TrackerAdapter.TransitionIssue(ctx, id, state)
}

func (d *down) CommentIssue(ctx context.Context, id, text string) error {
	if err := d.fail(); err != nil {
		return err
	}
	return d.TrackerAdapter.CommentIssue(ctx, id, text)
}

func (d *down) FetchIssueComments(ctx context.Context, id string) ([]domain.Comment, error) {
	if err := d.fail(); err != nil {
		return nil, err
	}
	return d.TrackerAdapter.FetchIssueComments(ctx, id)
}

func (d *down) AddLabel(ctx context.Context, id, label string) error {
	if err := d.fail(); err != nil {
		return err
	}
	return d.TrackerAdapter.AddLabel(ctx, id, label)
}

func (d *down) RemoveLabel(ctx context.Context, id, label string) error {
	if err := d.fail(); err != nil {
		return err
	}
	return d.TrackerAdapter.RemoveLabel(ctx, id, label)
}
