package huly

import (
	"testing"

	"github.com/sortie-ai/sortie/internal/config"
	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/mirror/mirrortest"
	"github.com/sortie-ai/sortie/internal/registry"
)

// mirrorSection names the classic Huly workflow's states for each role.
func mirrorSection(project string) config.TrackerConfig {
	return config.TrackerConfig{
		Kind: "huly", Project: project,
		BacklogState: "Backlog", ReleaseState: "Todo", InProgressState: "In Progress", DoneState: "Done", CancelState: "Canceled",
	}
}

func hulyMeta(t *testing.T) registry.TrackerMeta {
	t.Helper()
	meta, ok := registry.Trackers.Meta("huly")
	if !ok {
		t.Fatal("the huly kind is not registered")
	}
	return meta
}

// TestMirrorConformance runs the mirror conformance suite against the
// adapter over the in-memory Huly.
func TestMirrorConformance(t *testing.T) {
	mirrortest.Run(t, mirrortest.Harness{
		New: func(t *testing.T) (domain.TrackerAdapter, registry.TrackerMeta, config.TrackerConfig) {
			a, _ := newPlanAdapter(t)
			return a, hulyMeta(t), mirrorSection("HULY")
		},
	})
}

// TestIntegration_MirrorConformance runs the suite against a real Huly
// project. Use a scratch project: the suite writes issues to it, and moves
// every plan-keyed issue it did not write to the cancel state.
func TestIntegration_MirrorConformance(t *testing.T) {
	skipUnlessIntegration(t)
	mirrortest.Run(t, mirrortest.Harness{
		New: func(t *testing.T) (domain.TrackerAdapter, registry.TrackerMeta, config.TrackerConfig) {
			return integrationAdapter(t), hulyMeta(t), mirrorSection(requireEnv(t, "SORTIE_HULY_PROJECT"))
		},
	})
}
