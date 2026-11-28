package mirror

import (
	"strings"

	"github.com/sortie-ai/sortie/internal/config"
	"github.com/sortie-ai/sortie/internal/plan"
)

// role is what a state means for a story, the same in the tracker and in
// the mirror.
type role string

const (
	roleBacklog    role = "backlog"
	roleRelease    role = "release"
	roleInProgress role = "in_progress"
	roleHandoff    role = "handoff"
	roleNoChange   role = "no_change"
	roleDone       role = "done"
	roleCancel     role = "cancel"
)

// roleOrder is the order a state name shared by two roles is resolved in:
// a story's furthest point first, and no change, the role meant to share a
// name, last.
var roleOrder = []role{roleDone, roleCancel, roleHandoff, roleInProgress, roleRelease, roleBacklog, roleNoChange}

// stateOf returns the state t names for r, empty when it names none.
func stateOf(t config.TrackerConfig, r role) string {
	switch r {
	case roleBacklog:
		return t.BacklogState
	case roleRelease:
		return t.ReleaseState
	case roleInProgress:
		return t.InProgressState
	case roleHandoff:
		return t.HandoffState
	case roleNoChange:
		return t.NoChangeState
	case roleDone:
		return t.DoneState
	case roleCancel:
		return t.CancelState
	}
	return ""
}

// roleOf returns the role state has in t, compared ignoring letter case,
// and "" when it has none.
func roleOf(t config.TrackerConfig, state string) role {
	if state == "" {
		return ""
	}
	for _, r := range roleOrder {
		if s := stateOf(t, r); s != "" && strings.EqualFold(s, state) {
			return r
		}
	}
	return ""
}

// Unmapped names a plan node whose mirror issue keeps its state: its
// tracker state has no role, or the mirror names no state for its role.
type Unmapped struct {
	PlanKey string `json:"plan_key"`
	State   string `json:"state"`
}

// targets computes the mirror state of each node of g: a story's from the
// role of its tracker state, an epic's from its stories' roles. states
// holds each story's tracker state by plan key.
func targets(g plan.Graph, states map[string]string, tracker, mirror config.TrackerConfig) (map[string]string, []Unmapped) {
	out := map[string]string{}
	var unmapped []Unmapped
	roles := map[string]role{}
	for _, n := range g.Nodes {
		if n.Kind != plan.KindStory {
			continue
		}
		state, ok := states[n.PlanKey]
		if !ok {
			continue
		}
		r := roleOf(tracker, state)
		roles[n.PlanKey] = r
		if to := stateOf(mirror, r); r != "" && to != "" {
			out[n.PlanKey] = to
		} else {
			unmapped = append(unmapped, Unmapped{PlanKey: n.PlanKey, State: state})
		}
	}

	stories := map[string][]string{}
	for _, e := range g.Parents {
		stories[e.Parent] = append(stories[e.Parent], e.Child)
	}
	for _, n := range g.Nodes {
		if n.Kind != plan.KindEpic {
			continue
		}
		r := epicRole(stories[n.PlanKey], roles)
		if to := stateOf(mirror, r); to != "" {
			out[n.PlanKey] = to
		} else {
			unmapped = append(unmapped, Unmapped{PlanKey: n.PlanKey, State: string(r)})
		}
	}
	return out, unmapped
}

// epicRole derives an epic's role from its stories' roles. A story whose
// tracker state has no role has started: only Sortie moves a story out of
// the store's states.
func epicRole(keys []string, roles map[string]role) role {
	known := 0
	closed, done, cancelled, started := 0, 0, 0, false
	for _, k := range keys {
		r, ok := roles[k]
		if !ok {
			continue
		}
		known++
		switch r {
		case roleDone:
			closed++
			done++
			started = true
		case roleCancel:
			closed++
			cancelled++
		case roleInProgress, roleHandoff, roleNoChange, "":
			started = true
		}
	}
	switch {
	case known == 0:
		return roleBacklog
	case closed == known && done > 0:
		return roleDone
	case cancelled == known:
		return roleCancel
	case started:
		return roleInProgress
	}
	return roleBacklog
}
