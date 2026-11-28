package mirror

import (
	"strings"
	"testing"
	"time"

	"github.com/sortie-ai/sortie/internal/config"
	"github.com/sortie-ai/sortie/internal/registry"
)

func TestRoleOfResolvesASharedStateInOrder(t *testing.T) {
	t.Parallel()
	tc := config.TrackerConfig{HandoffState: "Review", NoChangeState: "Review", DoneState: "Done", CancelState: "Done",
		BacklogState: "Backlog"}
	cases := map[string]role{"review": roleHandoff, "DONE": roleDone, "Backlog": roleBacklog, "Elsewhere": "", "": ""}
	for state, want := range cases {
		if got := roleOf(tc, state); got != want {
			t.Errorf("roleOf(%q) = %q, want %q", state, got, want)
		}
	}
}

func TestEpicRole(t *testing.T) {
	t.Parallel()
	roles := map[string]role{"d": roleDone, "c": roleCancel, "b": roleBacklog, "r": roleRelease, "p": roleInProgress, "x": ""}
	cases := []struct {
		stories []string
		want    role
	}{
		{nil, roleBacklog},
		{[]string{"d", "c"}, roleDone},
		{[]string{"c", "c"}, roleCancel},
		{[]string{"d", "b"}, roleInProgress},
		{[]string{"b", "r"}, roleBacklog},
		{[]string{"b", "x"}, roleInProgress},
		{[]string{"p"}, roleInProgress},
		{[]string{"unknown"}, roleBacklog},
	}
	for _, tc := range cases {
		if got := epicRole(tc.stories, roles); got != tc.want {
			t.Errorf("epicRole(%v) = %q, want %q", tc.stories, got, tc.want)
		}
	}
}

func TestNextWaitDoublesUpToTheCeiling(t *testing.T) {
	t.Parallel()
	cases := []struct {
		interval time.Duration
		failures int
		want     time.Duration
	}{
		{time.Minute, 0, time.Minute},
		{time.Minute, 1, 2 * time.Minute},
		{time.Minute, 3, 8 * time.Minute},
		{time.Minute, 4, 10 * time.Minute},
		{time.Minute, 40, 10 * time.Minute},
		{30 * time.Minute, 2, 30 * time.Minute},
	}
	for _, tc := range cases {
		if got := nextWait(tc.interval, tc.failures); got != tc.want {
			t.Errorf("nextWait(%v, %d) = %v, want %v", tc.interval, tc.failures, got, tc.want)
		}
	}
}

func TestValidateConfig(t *testing.T) {
	t.Parallel()
	metas := map[string]registry.TrackerMeta{
		"store": {PlanGraphSource: true},
		"plain": {},
		"writer": {PlanKeyStorage: registry.PlanKeyCustomField, RequiresProject: true,
			ValidateTrackerConfig: func(f registry.TrackerConfigFields) []registry.ValidationDiag {
				if f.Endpoint == "bad" {
					return []registry.ValidationDiag{{Severity: "error", Check: "tracker.endpoint.invalid", Message: "tracker.endpoint must be a URL"}}
				}
				return []registry.ValidationDiag{{Severity: "warning", Check: "tracker.x", Message: "a warning"}}
			}},
	}
	meta := func(k string) (registry.TrackerMeta, bool) { m, ok := metas[k]; return m, ok }
	base := func() config.ServiceConfig {
		return config.ServiceConfig{Tracker: config.TrackerConfig{Kind: "store"},
			Mirror: &config.TrackerConfig{Kind: "writer", Project: "MIR", Endpoint: "http://x"}}
	}
	if err := ValidateConfig(config.ServiceConfig{}, meta); err != nil {
		t.Errorf("no mirror: %v", err)
	}
	if err := ValidateConfig(base(), meta); err != nil {
		t.Errorf("valid mirror: %v", err)
	}
	cases := []struct {
		name string
		edit func(*config.ServiceConfig)
		want string
	}{
		{"unknown kind", func(c *config.ServiceConfig) { c.Mirror.Kind = "nope" }, "mirror.kind"},
		{"the tracker itself", func(c *config.ServiceConfig) { c.Tracker = config.TrackerConfig{Kind: "writer", Project: "MIR"} }, "mirror.kind"},
		{"no plan keys", func(c *config.ServiceConfig) { c.Mirror.Kind = "store" }, "cannot find issues by plan key"},
		{"no graph source", func(c *config.ServiceConfig) { c.Tracker.Kind = "plain" }, "reads no plan graph"},
		{"no project", func(c *config.ServiceConfig) { c.Mirror.Project = "" }, "mirror.project"},
		{"the kind's own check", func(c *config.ServiceConfig) { c.Mirror.Endpoint = "bad" }, "mirror.endpoint.invalid: mirror.endpoint must be a URL"},
	}
	for _, tc := range cases {
		c := base()
		tc.edit(&c)
		if err := ValidateConfig(c, meta); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error = %v, want one naming %q", tc.name, err, tc.want)
		}
	}
}
