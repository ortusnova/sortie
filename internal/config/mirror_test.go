package config

import (
	"errors"
	"testing"
)

func mirrorSection() map[string]any {
	return map[string]any{
		"kind":              "acme",
		"project":           "ONS",
		"backlog_state":     "Backlog",
		"release_state":     "Todo",
		"in_progress_state": "In Progress",
		"handoff_state":     "In Review",
		"no_change_state":   "In Review",
		"done_state":        "Done",
		"cancel_state":      "Canceled",
	}
}

func TestMirror_AbsentIsNil(t *testing.T) {
	t.Parallel()
	cfg, err := NewServiceConfig(map[string]any{"tracker": map[string]any{"kind": "file"}})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Mirror != nil {
		t.Fatalf("Mirror = %+v, want nil", cfg.Mirror)
	}
}

func TestMirror_ParsedAsATrackerSection(t *testing.T) {
	t.Parallel()
	cfg, err := NewServiceConfig(map[string]any{"tracker": map[string]any{"kind": "file"}, "mirror": mirrorSection()})
	if err != nil {
		t.Fatal(err)
	}
	m := cfg.Mirror
	if m == nil || m.Kind != "acme" || m.Project != "ONS" || m.InProgressState != "In Progress" || m.CancelState != "Canceled" {
		t.Fatalf("Mirror = %+v", m)
	}
	if _, ok := cfg.ExtensionValue("mirror"); ok {
		t.Error("mirror is also an extension block")
	}
	if st := m.States(); st.Release != "Todo" || st.Handoff != "In Review" {
		t.Errorf("States() = %+v", st)
	}
}

func TestMirror_Rejections(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		edit      func(m map[string]any)
		wantField string
	}{
		{"no kind", func(m map[string]any) { delete(m, "kind") }, "mirror.kind"},
		{"no backlog", func(m map[string]any) { delete(m, "backlog_state") }, "mirror.backlog_state"},
		{"no cancel", func(m map[string]any) { delete(m, "cancel_state") }, "mirror.cancel_state"},
		{"field of the wrong type", func(m map[string]any) { m["endpoint"] = 3 }, "mirror.endpoint"},
		{"two roles, one state", func(m map[string]any) { m["release_state"] = "backlog" }, "mirror.release_state"},
		{"no change shares in progress", func(m map[string]any) { m["no_change_state"] = "In Progress" }, "mirror.no_change_state"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			section := mirrorSection()
			tc.edit(section)
			_, err := NewServiceConfig(map[string]any{"tracker": map[string]any{"kind": "file"}, "mirror": section})
			var ce *ConfigError
			if !errors.As(err, &ce) || ce.Field != tc.wantField {
				t.Fatalf("error = %v, want a ConfigError on %s", err, tc.wantField)
			}
		})
	}
	if _, err := NewServiceConfig(map[string]any{"mirror": "acme"}); err == nil {
		t.Error("a mirror that is not a map was accepted")
	}
}

func TestMirror_NoChangeMaySharePermittedStates(t *testing.T) {
	t.Parallel()
	for _, shared := range []string{"In Review", "Done", "Canceled"} {
		section := mirrorSection()
		section["no_change_state"] = shared
		if _, err := NewServiceConfig(map[string]any{"tracker": map[string]any{"kind": "file"}, "mirror": section}); err != nil {
			t.Errorf("no_change_state %q: %v", shared, err)
		}
	}
}

func TestValidateFrontMatter_TheMirrorsKindBlockIsKnown(t *testing.T) {
	t.Parallel()
	raw := map[string]any{
		"tracker": map[string]any{"kind": "file"},
		"mirror":  map[string]any{"kind": "acme", "project": "MIR", "backlog_stat": "Backlog"},
		"acme":    map[string]any{"workspace": "w"},
	}
	cfg := ServiceConfig{Tracker: TrackerConfig{Kind: "file"}, Mirror: &TrackerConfig{Kind: "acme"}}
	warnings := ValidateFrontMatter(raw, cfg)
	if len(warnings) != 1 || warnings[0].Check != "unknown_sub_key" || warnings[0].Field != "mirror.backlog_stat" {
		t.Fatalf("warnings = %+v, want only the mirror's misspelt field", warnings)
	}
}
