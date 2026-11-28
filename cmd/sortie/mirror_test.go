package main

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/sortie-ai/sortie/internal/config"
	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/registry"
)

// fixtureMirrorKind is a tracker kind that can be a mirror and reaches no
// network.
const fixtureMirrorKind = "mirror-fixture"

type fixtureMirror struct{ domain.TrackerAdapter }

func (fixtureMirror) SetTrackerStates(func() domain.TrackerStates) {}

func (fixtureMirror) ListPlanIssues(context.Context, bool) ([]domain.PlanIssue, error) {
	return []domain.PlanIssue{}, nil
}

func (fixtureMirror) FindIssueByPlanKey(_ context.Context, key string) (domain.PlanIssue, error) {
	return domain.PlanIssue{PlanKey: key}, &domain.TrackerError{Kind: domain.ErrTrackerNotFound, Message: key}
}

func init() {
	registry.Trackers.RegisterWithMeta(fixtureMirrorKind, func(map[string]any) (domain.TrackerAdapter, error) {
		return fixtureMirror{}, nil
	}, registry.TrackerMeta{PlanKeyStorage: registry.PlanKeyCustomField})
}

func mirrorWorkflow(t *testing.T, trackerKind string) config.ServiceConfig {
	t.Helper()
	cfg, err := config.NewServiceConfig(map[string]any{
		"tracker": map[string]any{"kind": trackerKind, "active_states": []any{"Todo"}, "terminal_states": []any{"Done"}},
		"mirror": map[string]any{
			"kind": fixtureMirrorKind, "project": "MIR",
			"backlog_state": "Backlog", "release_state": "Todo", "done_state": "Done", "cancel_state": "Canceled",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestWorkflowValidate_RefusesAMirrorOfATrackerWithoutAPlanGraph(t *testing.T) {
	t.Parallel()
	err := workflowValidate(mirrorWorkflow(t, "file"))
	if err == nil || !strings.Contains(err.Error(), "reads no plan graph") {
		t.Fatalf("error = %v, want a refusal naming the tracker", err)
	}
}

func TestWorkflowValidate_AcceptsAMirrorOfAPlanStore(t *testing.T) {
	t.Parallel()
	if err := workflowValidate(mirrorWorkflow(t, "plan-store")); err != nil && strings.Contains(err.Error(), "mirror") {
		t.Fatalf("a valid mirror was refused: %v", err)
	}
}

func TestNewMirrorAdapter(t *testing.T) {
	t.Parallel()
	none, err := config.NewServiceConfig(map[string]any{"tracker": map[string]any{"kind": "file"}})
	if err != nil {
		t.Fatal(err)
	}
	if a, err := newMirrorAdapter(none, func() config.ServiceConfig { return none }); a != nil || err != nil {
		t.Errorf("no mirror: adapter %v, error %v; want neither", a, err)
	}

	cfg := mirrorWorkflow(t, "plan-store")
	a, err := newMirrorAdapter(cfg, func() config.ServiceConfig { return cfg })
	if err != nil || a == nil {
		t.Fatalf("mirror adapter = %v, %v", a, err)
	}

	tracker, err := newMirrorAdapter(cfg, func() config.ServiceConfig { return cfg }) // any adapter that is no graph source
	if err != nil {
		t.Fatal(err)
	}
	if _, err := newMirror(tracker, a, cfg, func() config.ServiceConfig { return cfg }, nil, slog.New(slog.DiscardHandler)); err == nil ||
		!strings.Contains(err.Error(), "reads no plan graph") {
		t.Errorf("a tracker that is no graph source: error = %v", err)
	}
}
