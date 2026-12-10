package worker

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// offersJSON is a requirement's resource axes as a worker offer writes
// them, and as these decoders read them: a flat scalar or a {min, max}
// pair, beside the offer's capabilities, which are read apart.
type offersJSON struct {
	Capabilities []string        `json:"capabilities"`
	CPU          json.RawMessage `json:"cpu"`
	MemGiB       json.RawMessage `json:"mem_gib"`
	DiskGiB      json.RawMessage `json:"disk_gib"`
}

// decodedRequires is a requirement as a worker offer writes it, read: its
// capability predicates, and each axis a bound, flat when written flat.
type decodedRequires struct {
	Capabilities []string
	Axes         Axes
	Bounded      bool
}

// decodeRequires reads a requirement as a worker offer writes it: each of
// cpu, mem_gib and disk_gib is a flat scalar, normalized to min == max, or
// a {min, max} pair, refused when no bound. An absent axis is flat zero.
func decodeRequires(data []byte) (decodedRequires, error) {
	var raw offersJSON
	if err := json.Unmarshal(data, &raw); err != nil {
		return decodedRequires{}, err
	}
	out := decodedRequires{Capabilities: raw.Capabilities}
	for _, axis := range []struct {
		raw json.RawMessage
		dst *Bound
	}{{raw.CPU, &out.Axes.CPU}, {raw.MemGiB, &out.Axes.MemGiB}, {raw.DiskGiB, &out.Axes.DiskGiB}} {
		if len(axis.raw) == 0 || string(axis.raw) == "null" {
			continue
		}
		out.Bounded = true
		got, err := readBound(axis.raw)
		if err != nil {
			return decodedRequires{}, err
		}
		*axis.dst = got
	}
	return out, nil
}

// UnmarshalJSON reads a requirement as a worker offer writes it, so an
// offer and the job it carries accept the same body.
func (b *Requires) UnmarshalJSON(data []byte) error {
	d, err := decodeRequires(data)
	if err != nil {
		return err
	}
	var bounds *Axes
	if d.Bounded {
		axes := d.Axes
		bounds = &axes
	}
	*b = Requires{Capabilities: d.Capabilities, CPU: d.Axes.CPU.Min, MemGiB: d.Axes.MemGiB.Min,
		DiskGiB: d.Axes.DiskGiB.Min, Bounds: bounds}
	return nil
}

// MarshalJSON writes a requirement's axes, each a flat number or a
// {min, max} pair, so a caller that keeps a requirement whole keeps its
// bounds.
func (b Requires) MarshalJSON() ([]byte, error) {
	axes := b.Axes()
	return json.Marshal(struct {
		Capabilities []string `json:"capabilities"`
		CPU          Bound    `json:"cpu"`
		MemGiB       Bound    `json:"mem_gib"`
		DiskGiB      Bound    `json:"disk_gib"`
	}{b.Capabilities, axes.CPU, axes.MemGiB, axes.DiskGiB})
}

// MarshalJSON writes one bound as a flat number when its ends are equal,
// and as {min, max} otherwise, so a reader that knows no bounds reads the
// minimum of a flat one.
func (b Bound) MarshalJSON() ([]byte, error) {
	if b.Flat() {
		return json.Marshal(b.Min)
	}
	return json.Marshal(struct {
		Min float64 `json:"min"`
		Max float64 `json:"max"`
	}{b.Min, b.Max})
}

// readBound reads one resource axis as a workflow or a worker offer
// writes it. A flat scalar normalizes to min == max; a {min, max} pair
// names both ends, neither negative and the max not below the min. A
// malformed axis is refused, never read as zero.
func readBound(data []byte) (Bound, error) {
	var v any
	if err := json.Unmarshal(data, &v); err != nil {
		return Bound{}, errf("must be a number or a mapping {min, max}")
	}
	if n, ok := jsonNumber(v); ok {
		got := Bound{Min: n, Max: n}
		return got, got.Err()
	}
	m, isMap := v.(map[string]any)
	if !isMap {
		return Bound{}, errf("must be a number or a mapping {min, max}")
	}
	got := Bound{}
	for _, end := range []struct {
		key string
		dst *float64
	}{{"min", &got.Min}, {"max", &got.Max}} {
		raw, exists := m[end.key]
		if !exists || raw == nil {
			return Bound{}, errf("%s is required: a bound names both min and max", end.key)
		}
		f, ok := jsonNumber(raw)
		if !ok {
			return Bound{}, errf("%s must be a number", end.key)
		}
		*end.dst = f
	}
	if len(m) != 2 {
		return Bound{}, errf("must name only min and max")
	}
	return got, got.Err()
}

// jsonNumber reads v as a number when it is one, as a JSON number or a
// string holding one.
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

// errf is a formatted error about a bound as written.
func errf(format string, args ...any) error { return fmt.Errorf(format, args...) }
