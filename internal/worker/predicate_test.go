package worker

import (
	"encoding/json"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// A GPU predicate reads the declared GPU: a job that wants 24 GiB of VRAM
// or an sm_89 card goes only to a worker that offers one, whatever it
// has free, and a gpu job never counts the GPU it needs as spare.
func TestGPUPredicates(t *testing.T) {
	abundant := Capacity{RunSlots: 4, CPU: 64, MemGiB: 256, DiskGiB: 1000}
	cases := map[string]struct {
		decl     Declaration
		requires []string
		want     string
	}{
		"24 GiB of VRAM":     {workstation(), []string{"gpu_vram_gib:24"}, ""},
		"more than it has":   {workstation(), []string{"gpu_vram_gib:48"}, "no GPU of 48 GiB VRAM"},
		"the architecture":   {workstation(), []string{"gpu_arch:sm_89"}, ""},
		"another arch":       {workstation(), []string{"gpu_arch:sm_90"}, "no GPU of architecture sm_90"},
		"no GPU at all":      {gvisor(), []string{"gpu_vram_gib:24"}, "no GPU of 24 GiB VRAM"},
		"no GPU, any arch":   {gvisor(), []string{"gpu_arch:sm_89"}, "no GPU of architecture sm_89"},
		"a GPU with no size": {gvisor(), []string{"gpu"}, "no GPU"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			w := Worker{ID: "w", Declaration: tc.decl, Available: abundant}
			why := misfits(&w, Job{Requires: Requires{Capabilities: tc.requires}})
			if tc.want == "" {
				if len(why) != 0 {
					t.Fatalf("misfits() = %v, want none", why)
				}
				return
			}
			if !reflect.DeepEqual(why, []string{tc.want}) {
				t.Fatalf("misfits() = %v, want [%q] with abundant free CPU, memory and disk", why, tc.want)
			}
			if capable(&w, Job{Requires: Requires{Capabilities: tc.requires}}) {
				t.Fatal("capable() = true for a worker without the GPU predicate")
			}
		})
	}

	t.Run("a gpu predicate is scarce, so the job keeps the GPU worker", func(t *testing.T) {
		onlyKVM := workstation().spare(Requires{Capabilities: []string{"kvm"}})
		for _, caps := range [][]string{{"gpu"}, {"gpu_vram_gib:24"}, {"gpu_arch:sm_89"}} {
			r := Requires{Capabilities: caps}
			if !r.needsGPU() {
				t.Fatalf("%v does not need GPU", caps)
			}
			// A GPU job, however it is written, does not take a nested
			// KVM workstation with unused GPU penalty: GPU and KVM are
			// both counted as required.
			r = Requires{Capabilities: append(slices.Clone(caps), "kvm")}
			if !r.requiresCapability("gpu") {
				t.Fatalf("%v: not read as requiring gpu", caps)
			}
			if got := workstation().unusedScarcity(r); got != 4 {
				t.Fatalf("%q: unusedScarcity = %d, want 4 (nested only)", caps[0], got)
			}
			if got := workstation().spare(r); got != onlyKVM-1 {
				t.Fatalf("%q: spare() = %d, want %d, the GPU and KVM not counted spare", caps[0], got, onlyKVM-1)
			}
		}
	})
}

// An axis of an offer's job requirement reads a flat scalar, normalized
// to min == max, or a {min, max} pair, and refuses the rest. The
// predicates beside it never move a bound.
func TestBoundJSON(t *testing.T) {
	cases := map[string]struct {
		json string
		want Requires
	}{
		"flat scalars":       {`{"job":{"requires":{"capabilities":["nested"],"cpu":4,"mem_gib":8,"disk_gib":20}}}`, Requires{Capabilities: []string{"nested"}, CPU: 4, MemGiB: 8, DiskGiB: 20}},
		"independent bounds": {`{"job":{"requires":{"cpu":{"min":2,"max":12},"mem_gib":{"min":4,"max":24},"disk_gib":{"min":10,"max":40}}}}`, Requires{CPU: 2, MemGiB: 4, DiskGiB: 10, Bounds: &Axes{CPU: Bound{2, 12}, MemGiB: Bound{4, 24}, DiskGiB: Bound{10, 40}}}},
		"predicates beside":  {`{"job":{"requires":{"capabilities":["gpu","gpu_vram_gib:24","gpu_arch:sm_89","os:linux","arch:arm64","deploy_env:prod"],"cpu":{"min":1,"max":2}}}}`, Requires{Capabilities: []string{"gpu", "gpu_vram_gib:24", "gpu_arch:sm_89", "os:linux", "arch:arm64", "deploy_env:prod"}, CPU: 1, Bounds: &Axes{CPU: Bound{1, 2}}}},
		"absent axes":        {`{"job":{"requires":{"capabilities":["nested"]}}}`, Requires{Capabilities: []string{"nested"}}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			var gotOffer Offer
			if err := json.Unmarshal([]byte(tc.json), &gotOffer); err != nil {
				t.Fatalf("Unmarshal() error = %v", err)
			}
			got := gotOffer.Job.Requires
			if !reflect.DeepEqual(got.Capabilities, tc.want.Capabilities) || (got.Bounds == nil) != (tc.want.Bounds == nil) {
				t.Fatalf("Requires = %+v, want capabilities %v and bounds of %+v", got, tc.want.Capabilities, tc.want.Bounds)
			}
			if got.Axes() != tc.want.Axes() {
				t.Fatalf("Axes() = %+v, want %+v", got.Axes(), tc.want.Axes())
			}
			if tc.want.Bounds != nil && (got.Bounds == nil || *got.Bounds != *tc.want.Bounds) {
				t.Fatalf("Bounds = %+v, want %+v", got.Bounds, tc.want.Bounds)
			}
			if got.CPU != got.Axes().CPU.Min || got.MemGiB != got.Axes().MemGiB.Min || got.DiskGiB != got.Axes().DiskGiB.Min {
				t.Fatalf("the flat fields %+v disagree with the axes %+v", got, got.Axes())
			}
		})
	}

	// Offer wire JSON encodes flat axes as scalars and ranged axes as
	// {min, max}, matching worker-daemon without Requires implementing
	// json.Marshaler.
	t.Run("the offer wire shape keeps each axis's bounds", func(t *testing.T) {
		axes := Axes{CPU: Bound{2, 12}, MemGiB: Bound{4, 24}}
		plain := Requires{Capabilities: []string{"nested"}}
		in, err := plain.WithBounds(axes)
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(Offer{Job: Job{ID: "ONS-90", Attempt: 1, Requires: in}})
		if err != nil {
			t.Fatal(err)
		}
		var wire struct {
			Job struct {
				Requires map[string]any `json:"requires"`
			} `json:"job"`
		}
		if err := json.Unmarshal(data, &wire); err != nil {
			t.Fatal(err)
		}
		cpu, _ := wire.Job.Requires["cpu"].(map[string]any)
		if cpu["min"] != float64(2) || cpu["max"] != float64(12) || wire.Job.Requires["disk_gib"] != float64(0) {
			t.Fatalf("Marshal() = %s, want the bounds kept and the flat axis a number", data)
		}
		var back Offer
		if err := json.Unmarshal(data, &back); err != nil {
			t.Fatalf("Unmarshal(%s) error = %v", data, err)
		}
		if !reflect.DeepEqual(back.Job.Requires.Capabilities, in.Capabilities) || back.Job.Requires.Axes() != in.Axes() {
			t.Fatalf("round trip = %+v, want %+v", back.Job.Requires, in)
		}
	})

	for name, body := range map[string]string{
		"a negative min":   `{"job":{"requires":{"cpu":{"min":-1,"max":4}}}}`,
		"a negative flat":  `{"job":{"requires":{"mem_gib":-2}}}`,
		"max below min":    `{"job":{"requires":{"disk_gib":{"min":10,"max":4}}}}`,
		"an end missing":   `{"job":{"requires":{"cpu":{"min":2}}}}`,
		"an unknown key":   `{"job":{"requires":{"cpu":{"min":1,"max":2,"hard":true}}}}`,
		"not a bound":      `{"job":{"requires":{"cpu":[1,2]}}}`,
		"an end not a num": `{"job":{"requires":{"cpu":{"min":"two","max":4}}}}`,
	} {
		t.Run("refuses "+name, func(t *testing.T) {
			var o Offer
			if err := json.Unmarshal([]byte(body), &o); err == nil {
				t.Fatalf("Unmarshal(%s) = %+v, want an error", body, o)
			}
		})
	}
}

// Every axis grants on its own minimum: an idle 32C/91G host scales a
// bounded job up without consuming its surplus, and a 4C/16G laptop
// admits it near its minimum.
func TestGrantPerAxis(t *testing.T) {
	axes := Axes{CPU: Bound{Min: 2, Max: 12}, MemGiB: Bound{Min: 4, Max: 24}, DiskGiB: Bound{Min: 10, Max: 40}}
	for name, tc := range map[string]struct {
		headroom Capacity
		want     Grant
	}{
		"the idle 32C/91G host":  {Capacity{CPU: 32, MemGiB: 91, DiskGiB: 500}, Grant{CPU: 12, MemGiB: 24, DiskGiB: 40}},
		"the 4C/16G laptop":      {Capacity{CPU: 4, MemGiB: 16, DiskGiB: 40}, Grant{CPU: 3, MemGiB: 10, DiskGiB: 25}},
		"headroom at a minimum":  {Capacity{CPU: 2, MemGiB: 4, DiskGiB: 10}, Grant{CPU: 2, MemGiB: 4, DiskGiB: 10}},
		"headroom under a bound": {Capacity{CPU: 1, MemGiB: 3, DiskGiB: 9}, Grant{CPU: 2, MemGiB: 4, DiskGiB: 10}},
	} {
		t.Run(name, func(t *testing.T) {
			g := axes.grant(tc.headroom)
			if g != tc.want {
				t.Fatalf("grant = %+v, want %+v", g, tc.want)
			}
			if tc.headroom.CPU > tc.want.CPU && tc.want.CPU >= tc.headroom.CPU {
				t.Fatalf("grant %+v consumed all of %+v", g, tc.headroom)
			}
		})
	}
	// The formula the solver states, axis by axis.
	for _, h := range []float64{3, 8, 20, 91, 1000} {
		want := 2 + math.Min(12-2, 0.5*(h-2))
		if got := axes.CPU.grant(h); math.Abs(got-want) > 1e-9 {
			t.Fatalf("grant(%g) = %g, want %g", h, got, want)
		}
	}
}

// A bounded job hands back exactly what it was charged, on its grant and
// not its minimum, so a stopped or deleted machine leaves the worker the
// headroom the next job was placed against.
func TestBoundedGrantReleased(t *testing.T) {
	m := newM(&clock{t: time.Unix(0, 0)})
	d := host()
	d.Free = Free{CPU: 32, MemGiB: 128, DiskGiB: 400}
	m.CheckIn("big", d)
	r0 := Requires{Capabilities: []string{"smolvm"}}
	r, err := r0.WithBounds(Axes{
		CPU: Bound{Min: 2, Max: 12}, MemGiB: Bound{Min: 4, Max: 24}, DiskGiB: Bound{Min: 10, Max: 40}})
	if err != nil {
		t.Fatal(err)
	}
	m.Submit(Job{ID: "ONS-20", Attempt: 1, Requires: r})
	if !polled(t, m, "big") {
		t.Fatal("big took nothing")
	}
	charged := m.Snapshot().Workers[0]
	if charged.Runs[0].Grant != (Grant{CPU: 12, MemGiB: 24, DiskGiB: 40}) || charged.Runs[0].Attempt != 1 {
		t.Fatalf("run telemetry = %+v, want the grant it was charged", charged.Runs)
	}
	if err := m.Report("big", "ONS-20", 1, Outcome{Machine: MachineStopped}); err != nil {
		t.Fatal(err)
	}
	av := m.Snapshot().Workers[0].Available
	// A stopped machine keeps its disk.
	want := Capacity{RunSlots: 4, CPU: 32, MemGiB: 128, DiskGiB: 400 - 40}
	if av != want {
		t.Fatalf("available = %+v, want %+v: the CPU and memory grant is handed back whole", av, want)
	}
}

// The state snapshot carries each worker's live pressure and gate, and
// its job's grant and peak once the job reports.
func TestSnapshotShowsPressureGateAndTelemetry(t *testing.T) {
	m := newM(&clock{t: time.Unix(0, 0)})
	closed := withPressure(host(), psi(80, 90, 5))
	closed.PressureGateOpen, closed.DeferralReason = new(false), "psi_mem"
	m.CheckIn("a", closed)
	m.CheckIn("b", host())
	m.Submit(Job{ID: "ONS-21", Attempt: 1, Requires: capabilityFree()})
	if !polled(t, m, "b") {
		t.Fatal("b took nothing")
	}
	s := m.Snapshot()
	byID := map[string]Worker{}
	for _, w := range s.Workers {
		byID[w.ID] = w
	}
	if p := byID["a"].Pressure; p.Listeners != true || p.GateOpen || p.DeferralReason != "psi_mem" || p.Score != 175 {
		t.Fatalf("a's pressure = %+v, want a closed psi_mem gate", p)
	}
	if p := byID["b"].Pressure; !p.GateOpen || p.Listeners {
		t.Fatalf("b's pressure = %+v, want an open gate and no reading", p)
	}
	peak := &Peak{CPUPeak: 2, MemPeakGiB: 3.5, DiskPeakGiB: 12}
	if err := m.Report("b", "ONS-21", 1, Outcome{Succeeded: true, Machine: MachineDeleted,
		Allocated: &Grant{CPU: 2, MemGiB: 4, DiskGiB: 10}, Peak: peak}); err != nil {
		t.Fatal(err)
	}
	// The worker's next check-in shows the run before the report clears
	// it, and the handoff keeps it after.
	h, ok := m.Handoff("ONS-21")
	if !ok || !reflect.DeepEqual(h.Peak, peak) || h.Allocated != (Grant{CPU: 2, MemGiB: 4, DiskGiB: 10}) {
		t.Fatalf("handoff = %+v, want the grant and peak of the report", h)
	}
	// A subsequent attempt's RunTelemetry must not carry attempt 1's Peak.
	m.Submit(Job{ID: "ONS-21", Attempt: 2, Requires: capabilityFree()})
	if !polled(t, m, "b") {
		t.Fatal("b took attempt 2 nothing")
	}
	if runs := m.Snapshot().Workers[1].Runs; len(runs) != 1 || runs[0].Attempt != 2 || runs[0].Peak != nil {
		t.Fatalf("attempt 2 runs = %+v, want attempt 2 with nil Peak", runs)
	}
}

// A job that no worker can take logs why, each refusal typed: a missing
// capability, a closed gate with the worker's reason, and the axis under
// its minimum.
func TestWaitingLogsTypedReasons(t *testing.T) {
	logs := captureLogs(t)
	m := newM(&clock{t: time.Unix(0, 0)})
	closed := host()
	closed.PressureGateOpen, closed.DeferralReason = new(false), "reserve_mem"
	m.CheckIn("a", closed)
	small := gvisor()
	small.Free = Free{CPU: 1, MemGiB: 52, DiskGiB: 210}
	m.CheckIn("b", small)
	m.Submit(Job{ID: "ONS-22", Attempt: 1, Requires: Requires{Capabilities: []string{"gpu_vram_gib:24"}, CPU: 2, MemGiB: 4, DiskGiB: 10}})
	_ = m.Snapshot()
	var line map[string]any
	for _, l := range logs.lines(t) {
		if l["msg"] == "job waits for a worker" && l["job"] == "ONS-22" {
			line = l
		}
	}
	if line == nil {
		t.Fatal("no waiting log line")
	}
	got, _ := line["reasons"].([]any)
	want := []any{"capability:gpu_vram_gib:24", "deferral:reserve_mem", "psi_gate", "capability:gpu_vram_gib:24", "cpu_min"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("reasons = %v, want %v (all: %v)", got, want, line["waiting"])
	}
	if s, _ := line["waiting"].([]any); len(s) != 2 || !strings.Contains(s[0].(string), "worker a: ") || !strings.Contains(s[1].(string), "no GPU of 24 GiB VRAM") {
		t.Fatalf("waiting = %v", line["waiting"])
	}
}

// A yield's handoff is preserved for the job's next host: its grant, its
// peak, why it yielded and the snapshot it resumes from.
func TestYieldHandoffPreserved(t *testing.T) {
	m := newM(&clock{t: time.Unix(0, 0)})
	m.CheckIn("w", host())
	m.Submit(Job{ID: "ONS-23", Attempt: 1, Requires: capabilityFree()})
	if !polled(t, m, "w") {
		t.Fatal("w took nothing")
	}
	if err := m.Report("w", "ONS-23", 1, Outcome{Machine: MachineStopped, Yielded: true,
		YieldReason: "psi_mem", ResumeSnapshotRef: "snap-9"}); err != nil {
		t.Fatal(err)
	}
	h, ok := m.Handoff("ONS-23")
	if !ok || !h.Yielded || h.YieldReason != "psi_mem" || h.ResumeSnapshotRef != "snap-9" {
		t.Fatalf("handoff = %+v, want the yield it reported", h)
	}
	// The requeued attempt is held under a fresh handoff only once it
	// reports, so a requeue reads the last one meanwhile.
	if _, ok := m.Handoff("ONS-24"); ok {
		t.Fatal("a job that never ran has a handoff")
	}
}
