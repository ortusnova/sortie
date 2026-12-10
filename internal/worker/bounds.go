package worker

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// Bound is one resource axis's bounds: the least a job is admitted with,
// and the most it may take when its worker has the room to spare. A flat
// scalar is a bound whose Max equals its Min.
type Bound struct {
	Min float64 `json:"min"`
	Max float64 `json:"max"`
}

// Flat returns a bound of exactly n: a flat scalar request, normalized
// from the workflow as min == max.
func Flat(n float64) Bound { return Bound{Min: n, Max: max(n, 0)} }

// Valid reports whether b is a bound a job may be admitted with: finite,
// neither end negative, and the maximum not below the minimum.
func (b Bound) Valid() bool { return b.Err() == nil }

// Err reports why b is no bound, or nil when it is one.
func (b Bound) Err() error {
	switch {
	case b.Min < 0 || b.Max < 0:
		return fmt.Errorf("must not be negative, got {min: %g, max: %g}", b.Min, b.Max)
	case math.IsNaN(b.Min) || math.IsNaN(b.Max) || math.IsInf(b.Min, 0) || math.IsInf(b.Max, 0):
		return fmt.Errorf("must be finite, got {min: %g, max: %g}", b.Min, b.Max)
	case b.Max < b.Min:
		return fmt.Errorf("max must not be below min, got {min: %g, max: %g}", b.Min, b.Max)
	}
	return nil
}

// Flat reports whether b asks for exactly one size: min == max.
func (b Bound) Flat() bool { return b.Max == b.Min }

// surplusFraction is how much of what an axis has free above a job's
// minimum a grant may take: the solver is non-greedy, so an idle large
// host keeps headroom for its next jobs.
const surplusFraction = 0.5

// grant returns the size an axis takes on a worker with headroom free: a
// flat bound takes exactly its size, and a bounded one adds to its
// minimum the surplus up to its maximum, less than all headroom above the
// minimum, so a job on a large idle host scales up and a job on a small
// host is admitted at or near its minimum.
func (b Bound) grant(headroom float64) float64 {
	if headroom <= b.Min || b.Flat() {
		return b.Min
	}
	return b.Min + math.Min(b.Max-b.Min, surplusFraction*(headroom-b.Min))
}

// Axes are what a job needs of a worker on its three independent resource
// axes. Each axis is admitted on its own Min and takes its own grant: one
// axis's bounds never change another's.
type Axes struct {
	CPU     Bound `json:"cpu"`
	MemGiB  Bound `json:"mem_gib"`
	DiskGiB Bound `json:"disk_gib"`
}

// Grant is what a placement takes from a worker: the granted size of
// each axis. It never exceeds what the worker has free.
type Grant struct {
	CPU     float64 `json:"cpu"`
	MemGiB  float64 `json:"mem_gib"`
	DiskGiB float64 `json:"disk_gib"`
}

// grant returns the axes' grant of headroom, the worker's free
// resources.
func (axes Axes) grant(headroom Capacity) Grant {
	return Grant{
		CPU:     axes.CPU.grant(headroom.CPU),
		MemGiB:  axes.MemGiB.grant(headroom.MemGiB),
		DiskGiB: axes.DiskGiB.grant(headroom.DiskGiB),
	}
}

// bounds returns the axes b holds as independent bounds: a requirement
// built before bounded axes existed is a flat scalar on each axis.
func (b Requires) bounds() Axes {
	if b.Bounds != nil {
		return *b.Bounds
	}
	return Axes{CPU: Flat(b.CPU), MemGiB: Flat(b.MemGiB), DiskGiB: Flat(b.DiskGiB)}
}

// Bound returns the bounds of one resource axis by its name - "cpu",
// "mem_gib" or "disk_gib" - and whether it is one of the three.
func (b Requires) Bound(axis string) (Bound, bool) {
	axes := b.bounds()
	switch axis {
	case "cpu":
		return axes.CPU, true
	case "mem_gib":
		return axes.MemGiB, true
	case "disk_gib":
		return axes.DiskGiB, true
	}
	return Bound{}, false
}

// Axes returns the requirement's three axes, flat where it sets none.
func (b Requires) Axes() Axes { return b.bounds() }

// wireAxis marshals flat resource bounds as a protocol-1 scalar and
// ranged bounds as {"min": ..., "max": ...}, matching worker-daemon's
// protocol.AxisBounds wire format. Keeping custom JSON encoding on
// Offer instead of Requires avoids implementing json.Marshaler on
// stateResponse types.
type wireAxis struct {
	b Bound
}

func (w wireAxis) MarshalJSON() ([]byte, error) {
	if w.b.Flat() {
		return json.Marshal(w.b.Min)
	}
	return json.Marshal(w.b)
}

func (w *wireAxis) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		w.b = Bound{}
		return nil
	}
	b, err := readBound(trimmed)
	if err != nil {
		return err
	}
	w.b = b
	return nil
}

// readBound reads one resource axis as a workflow or worker offer writes
// it: a flat scalar normalized to min == max, or a {min, max} object
// naming only finite non-negative min and max with max >= min.
func readBound(data []byte) (Bound, error) {
	var v any
	if err := json.Unmarshal(data, &v); err != nil {
		return Bound{}, fmt.Errorf("must be a number or a mapping {min, max}")
	}
	if n, ok := jsonNumber(v); ok {
		got := Bound{Min: n, Max: n}
		return got, got.Err()
	}
	m, isMap := v.(map[string]any)
	if !isMap {
		return Bound{}, fmt.Errorf("must be a number or a mapping {min, max}")
	}
	got := Bound{}
	for _, end := range []struct {
		key string
		dst *float64
	}{{"min", &got.Min}, {"max", &got.Max}} {
		raw, exists := m[end.key]
		if !exists || raw == nil {
			return Bound{}, fmt.Errorf("%s is required: a bound names both min and max", end.key)
		}
		f, ok := jsonNumber(raw)
		if !ok {
			return Bound{}, fmt.Errorf("%s must be a number", end.key)
		}
		*end.dst = f
	}
	if len(m) != 2 {
		return Bound{}, fmt.Errorf("must name only min and max")
	}
	return got, got.Err()
}

func jsonNumber(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f, err == nil
	}
	return 0, false
}

type wireRequires struct {
	Capabilities []string              `json:"capabilities"`
	Predicates   *CapabilityPredicates `json:"predicates,omitempty"`
	CPU          wireAxis              `json:"cpu"`
	MemGiB       wireAxis              `json:"mem_gib"`
	DiskGiB      wireAxis              `json:"disk_gib"`
}

type wireJob struct {
	ID       string       `json:"id"`
	Attempt  int          `json:"attempt"`
	Kind     string       `json:"kind,omitempty"`
	Priority *int         `json:"priority"`
	Issue    Issue        `json:"issue"`
	Requires wireRequires `json:"requires"`
}

type wireOffer struct {
	Job   wireJob               `json:"job"`
	Lease Expiry                `json:"lease"`
	Run   Run                   `json:"run"`
	Flows map[string]FlowAccess `json:"flows"`
}

// MarshalJSON encodes the offer using worker-daemon protocol 1 wire
// format: flat scalars when min == max, {min, max} objects when ranged,
// and optional structured capability predicates.
func (o Offer) MarshalJSON() ([]byte, error) {
	axes := o.Job.Requires.bounds()
	var preds *CapabilityPredicates
	if o.Job.Requires.Predicates != nil && !o.Job.Requires.Predicates.Empty() {
		preds = o.Job.Requires.Predicates
	}
	return json.Marshal(wireOffer{
		Job: wireJob{
			ID:       o.Job.ID,
			Attempt:  o.Job.Attempt,
			Kind:     o.Job.Kind,
			Priority: o.Job.Priority,
			Issue:    o.Job.Issue,
			Requires: wireRequires{
				Capabilities: o.Job.Requires.Capabilities,
				Predicates:   preds,
				CPU:          wireAxis{b: axes.CPU},
				MemGiB:       wireAxis{b: axes.MemGiB},
				DiskGiB:      wireAxis{b: axes.DiskGiB},
			},
		},
		Lease: o.Lease,
		Run:   o.Run,
		Flows: o.Flows,
	})
}

// UnmarshalJSON decodes an offer whose resource axes may be flat
// scalars or {min, max} objects.
func (o *Offer) UnmarshalJSON(data []byte) error {
	var w wireOffer
	if err := json.Unmarshal(data, &w); err != nil {
		return err
	}
	req := Requires{
		Capabilities: w.Job.Requires.Capabilities,
		Predicates:   w.Job.Requires.Predicates,
		CPU:          w.Job.Requires.CPU.b.Min,
		MemGiB:       w.Job.Requires.MemGiB.b.Min,
		DiskGiB:      w.Job.Requires.DiskGiB.b.Min,
	}
	axes := Axes{
		CPU:     w.Job.Requires.CPU.b,
		MemGiB:  w.Job.Requires.MemGiB.b,
		DiskGiB: w.Job.Requires.DiskGiB.b,
	}
	if !axes.CPU.Flat() || !axes.MemGiB.Flat() || !axes.DiskGiB.Flat() {
		req.Bounds = &axes
	}
	o.Job = Job{
		ID:       w.Job.ID,
		Attempt:  w.Job.Attempt,
		Kind:     w.Job.Kind,
		Priority: w.Job.Priority,
		Issue:    w.Job.Issue,
		Requires: req,
	}
	o.Lease = w.Lease
	o.Run = w.Run
	o.Flows = w.Flows
	return nil
}
