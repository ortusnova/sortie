package mirror

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/sortie-ai/sortie/internal/config"
	"github.com/sortie-ai/sortie/internal/registry"
)

// trackerFieldPath matches "tracker." where it starts a field path.
var trackerFieldPath = regexp.MustCompile(`\btracker\.([a-z])`)

// asMirrorField rewrites each field path under tracker. in an adapter's
// diagnostic to the same path under mirror.
func asMirrorField(s string) string { return trackerFieldPath.ReplaceAllString(s, "mirror.$1") }

// ValidateConfig checks the workflow's mirror section, when it has one,
// against the registered tracker kinds: the mirror's kind must be
// registered and able to find issues by plan key, must not be the
// tracker's kind with the same project, and must pass its kind's own
// checks; the tracker's kind must serve a plan graph.
func ValidateConfig(cfg config.ServiceConfig, meta func(kind string) (registry.TrackerMeta, bool)) error {
	mc := cfg.Mirror
	if mc == nil {
		return nil
	}
	mm, ok := meta(mc.Kind)
	if !ok {
		return fmt.Errorf("mirror.kind: %s is not a registered tracker kind", strconv.Quote(mc.Kind))
	}
	if strings.EqualFold(mc.Kind, cfg.Tracker.Kind) && mc.Project == cfg.Tracker.Project {
		return errors.New("mirror.kind: the mirror is the workflow's tracker (same kind and project); a mirror is a second tracker")
	}
	if mm.PlanKeyStorage == "" {
		return fmt.Errorf("mirror.kind: tracker kind %s cannot find issues by plan key, so it cannot be a mirror", strconv.Quote(mc.Kind))
	}
	if tm, _ := meta(cfg.Tracker.Kind); !tm.PlanGraphSource {
		return fmt.Errorf("mirror: tracker.kind %s reads no plan graph, so there is no plan to mirror", strconv.Quote(cfg.Tracker.Kind))
	}
	if mm.RequiresAPIKey && mc.APIKey == "" {
		return fmt.Errorf("mirror.api_key is required for tracker kind %s (value may be empty after environment variable expansion)", strconv.Quote(mc.Kind))
	}
	if mm.RequiresProject && mc.Project == "" {
		return fmt.Errorf("mirror.project is required for tracker kind %s", strconv.Quote(mc.Kind))
	}
	if mm.ValidateTrackerConfig == nil {
		return nil
	}
	var problems []string
	for _, d := range mm.ValidateTrackerConfig(registry.TrackerConfigFields{
		Kind: mc.Kind, Project: mc.Project, Endpoint: mc.Endpoint, APIKey: mc.APIKey,
		ActiveStates: mc.ActiveStates, TerminalStates: mc.TerminalStates,
		HandoffState: mc.HandoffState, InProgressState: mc.InProgressState,
		QueryFilter: mc.QueryFilter, APIVersion: mc.APIVersion,
	}) {
		if d.Severity == string(registry.SeverityError) {
			problems = append(problems, asMirrorField(d.Check)+": "+asMirrorField(d.Message))
		}
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "; "))
	}
	return nil
}
