package main

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/sortie-ai/sortie/internal/config"
	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/mirror"
	"github.com/sortie-ai/sortie/internal/plan"
	"github.com/sortie-ai/sortie/internal/registry"
)

// newMirrorAdapter builds the mirror's adapter the way the tracker's is
// built: its kind's constructor, the mirror section, and the top-level
// block named by its kind. It returns nil when the workflow names no
// mirror, and refuses an adapter that cannot find issues by plan key.
func newMirrorAdapter(cfg config.ServiceConfig, current func() config.ServiceConfig) (domain.TrackerAdapter, error) {
	if cfg.Mirror == nil {
		return nil, nil
	}
	ctor, err := registry.Trackers.Get(cfg.Mirror.Kind)
	if err != nil {
		return nil, err
	}
	cfgMap := trackerConfigMap(*cfg.Mirror)
	cfgMap["user_agent"] = "sortie/" + Version
	config.MergeAdapterExtensions(cfgMap, cfg, cfg.Mirror.Kind)
	adapter, err := ctor(cfgMap)
	if err != nil {
		return nil, err
	}
	if _, ok := adapter.(domain.PlanKeyFinder); !ok {
		return nil, errors.New("mirror.kind: the mirror's adapter cannot find issues by plan key")
	}
	first := *cfg.Mirror
	adapter.SetTrackerStates(func() domain.TrackerStates {
		if m := current().Mirror; m != nil && m.Kind == first.Kind && m.Endpoint == first.Endpoint && m.Project == first.Project {
			return m.States()
		}
		return first.States()
	})
	return adapter, nil
}

// newMirror pairs the workflow's tracker, which must be a plan graph
// source, with the mirror's adapter.
func newMirror(tracker, adapter domain.TrackerAdapter, cfg config.ServiceConfig, current func() config.ServiceConfig,
	ledger mirror.Ledger, logger *slog.Logger) (*mirror.Mirror, error) {
	source, ok := tracker.(mirror.Source)
	if !ok {
		return nil, errors.New("mirror: tracker.kind " + cfg.Tracker.Kind + " reads no plan graph, so there is no plan to mirror")
	}
	meta, _ := registry.Trackers.Meta(cfg.Mirror.Kind)
	first := *cfg.Mirror
	return mirror.New(mirror.Params{
		Source: source,
		Target: plan.Tracker{Adapter: adapter, Meta: meta,
			Repositories: workflowRepositories(current), RequiresRepository: workflowRequiresRepository(current)},
		Config: func() (config.TrackerConfig, config.TrackerConfig) {
			c := current()
			if m := c.Mirror; m != nil && m.Kind == first.Kind && m.Endpoint == first.Endpoint && m.Project == first.Project {
				return c.Tracker, *m
			}
			// The mirror built at start stays until the next start.
			return c.Tracker, first
		},
		Interval: func() time.Duration { return time.Duration(current().Polling.IntervalMS) * time.Millisecond },
		Ledger:   ledger,
		Logger:   logger.With(slog.String("component", "mirror")),
	})
}

// startMirror runs m's passes until ctx ends or the returned function is
// called, which stops them and waits for the pass that runs.
func startMirror(ctx context.Context, m *mirror.Mirror) (stop func()) {
	mctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.Run(mctx)
	}()
	return func() {
		cancel()
		<-done
	}
}
