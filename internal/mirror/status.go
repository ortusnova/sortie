package mirror

import (
	"slices"

	"github.com/sortie-ai/sortie/internal/plan"
	"github.com/sortie-ai/sortie/internal/registry"
)

// Status is what a mirror's last pass found, as GET /api/v1/state serves
// it.
type Status struct {
	Kind    string `json:"kind"`
	Project string `json:"project"`

	LastPassAt    string `json:"last_pass_at,omitempty"`
	LastSuccessAt string `json:"last_success_at,omitempty"`
	LastError     string `json:"last_error,omitempty"`
	NextPassAt    string `json:"next_pass_at,omitempty"`

	Owed Owed `json:"owed"`

	// MissingCapabilities lists every write capability the mirror's
	// adapter does not declare and implement.
	MissingCapabilities []registry.WriteCapability `json:"missing_capabilities"`

	UnmappedStates       []Unmapped                `json:"unmapped_states"`
	RemovedFromPlan      []plan.IssueRef           `json:"removed_from_plan"`
	UnlistedRepositories []plan.UnlistedRepository `json:"unlisted_repositories"`
	MissingRepositories  []string                  `json:"missing_repositories"`
	Failures             []plan.Failure            `json:"failures"`
}

// Owed counts what the mirror still has to receive.
type Owed struct {
	// PlanWrites and Moves are what the last pass computed and did not
	// write.
	PlanWrites int `json:"plan_writes"`
	Moves      int `json:"moves"`

	// Comments counts the comments recorded and not yet posted.
	Comments int `json:"comments"`
}

func (s Status) clone() Status {
	s.MissingCapabilities = orEmpty(slices.Clone(s.MissingCapabilities))
	s.UnmappedStates = orEmpty(slices.Clone(s.UnmappedStates))
	s.RemovedFromPlan = orEmpty(slices.Clone(s.RemovedFromPlan))
	s.UnlistedRepositories = orEmpty(slices.Clone(s.UnlistedRepositories))
	s.MissingRepositories = orEmpty(slices.Clone(s.MissingRepositories))
	s.Failures = orEmpty(slices.Clone(s.Failures))
	return s
}

func orEmpty[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}
