package server

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sortie-ai/sortie/internal/mirror"
	"github.com/sortie-ai/sortie/internal/orchestrator"
	"github.com/sortie-ai/sortie/internal/registry"
)

func TestHandleState_Mirror(t *testing.T) {
	t.Parallel()
	snap := orchestrator.RuntimeSnapshotResult{GeneratedAt: time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)}

	t.Run("no mirror", func(t *testing.T) {
		t.Parallel()
		_, body := getJSON[map[string]any](t, testServer(t, fixedSnapshot(snap), acceptingRefresh()), "/api/v1/state")
		if _, ok := body["mirror"]; ok {
			t.Errorf("state carries mirror = %v, want none", body["mirror"])
		}
	})

	t.Run("a mirror", func(t *testing.T) {
		t.Parallel()
		srv := New(Params{
			SnapshotFn: fixedSnapshot(snap),
			RefreshFn:  acceptingRefresh(),
			Logger:     slog.New(slog.DiscardHandler),
			MirrorStatusFn: func() mirror.Status {
				return mirror.Status{Kind: "acme", Project: "MIR", LastError: "down",
					Owed:                mirror.Owed{Comments: 2},
					MissingCapabilities: []registry.WriteCapability{registry.CapLinkDependency}}
			},
		})
		ts := httptest.NewServer(srv.Mux())
		t.Cleanup(ts.Close)
		code, body := getJSON[map[string]any](t, ts, "/api/v1/state")
		if code != http.StatusOK {
			t.Fatalf("status = %d", code)
		}
		m, _ := body["mirror"].(map[string]any)
		owed, _ := m["owed"].(map[string]any)
		missing, _ := m["missing_capabilities"].([]any)
		if m["kind"] != "acme" || m["last_error"] != "down" || owed["comments"] != float64(2) || len(missing) != 1 || missing[0] != "link_dependency" {
			t.Errorf("mirror = %v", m)
		}
	})
}
