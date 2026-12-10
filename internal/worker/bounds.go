package worker

import (
	"fmt"
	"math"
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

// Valid reports whether b is a bound a job may be admitted with: neither
// end negative, and the maximum not below the minimum.
func (b Bound) Valid() bool { return b.Min >= 0 && b.Max >= b.Min }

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
