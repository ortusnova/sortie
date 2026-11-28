package mirror_test

import (
	"testing"

	"github.com/sortie-ai/sortie/internal/config"
	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/mirror/mirrortest"
	"github.com/sortie-ai/sortie/internal/registry"
)

// FakeMirrorSection is the mirror section the conformance suite runs the
// fake with.
var fakeMirrorSection = config.TrackerConfig{
	Kind: "fake", Project: "MIR",
	BacklogState: "Backlog", ReleaseState: "Todo", InProgressState: "In Progress",
	HandoffState: "In Review", NoChangeState: "In Review", DoneState: "Done", CancelState: "Canceled",
}

func TestConformanceAgainstAFake(t *testing.T) {
	mirrortest.Run(t, mirrortest.Harness{
		New: func(*testing.T) (domain.TrackerAdapter, registry.TrackerMeta, config.TrackerConfig) {
			return newFakeMirror(), registry.TrackerMeta{
				WriteCapabilities: registry.AllWriteCapabilities(),
				PlanKeyStorage:    registry.PlanKeyCustomField,
			}, fakeMirrorSection
		},
	})
}
