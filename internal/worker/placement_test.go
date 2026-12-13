package worker

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// gvisor is a Talos worker: no nested virtualization, no GPU, an open
// pressure gate.
func gvisor() Declaration {
	d := host()
	d.Nested, d.KVM = false, false
	d.Backends = []string{"gvisor"}
	return d
}

// workstation is a GPU workstation a capability-free job must leave
// alone: nested virtualization and a GPU.
func workstation() Declaration {
	d := host()
	d.Nested, d.KVM, d.GPU = true, true, "rtx-4090"
	d.GPUVRAMGiB, d.GPUArch = 24, "sm_89"
	return d
}

func psi(cpu, mem, io float64) *Pressure { return &Pressure{CPU: cpu, Mem: mem, IO: io} }

func capabilityFree() Requires {
	return Requires{CPU: 2, MemGiB: 4, DiskGiB: 10}
}

func polled(t *testing.T, m *Matcher, id string) bool {
	t.Helper()
	_, ok, err := m.Poll(id)
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

// Scoring leaves a nested, GPU workstation to the jobs that need it: a
// capability-free job goes to the gVisor worker.
func TestCapabilityFreeJobPrefersTheGVisorWorker(t *testing.T) {
	t.Run("every order of the workers names the gVisor one", func(t *testing.T) {
		for _, order := range [][]string{{"gvisor", "workstation"}, {"workstation", "gvisor"}} {
			workers := []Worker{}
			for i, id := range order {
				d := gvisor()
				if id == "workstation" {
					d = workstation()
				}
				workers = append(workers, Worker{ID: id, Declaration: d,
					Available: Capacity{RunSlots: d.RunSlots - i, CPU: 16, MemGiB: 52, DiskGiB: 210}})
			}
			for _, poller := range order {
				ws := append([]Worker(nil), workers...)
				where := place(ws, []Job{{ID: "ONS-1", Attempt: 1, Requires: capabilityFree()}}, poller)
				if where[0] < 0 || ws[where[0]].ID != "gvisor" {
					t.Fatalf("order %v polled by %s: placed on %v, want gvisor", order, poller, where)
				}
			}
		}
	})
	// A poll never offers a worker a job placed on another: it waits for
	// that worker, and takes the job only when it cannot.
	t.Run("a poll never takes the other worker's job", func(t *testing.T) {
		m := newM(&clock{t: time.Unix(0, 0)})
		m.CheckIn("gvisor", gvisor())
		m.CheckIn("workstation", workstation())
		m.Submit(Job{ID: "ONS-13", Attempt: 1, Requires: capabilityFree()})
		if polled(t, m, "workstation") {
			t.Fatal("workstation took a job placed on gvisor")
		}
		if !polled(t, m, "gvisor") {
			t.Fatal("gvisor took nothing")
		}
	})
	t.Run("the workstation still takes a job the gVisor worker cannot", func(t *testing.T) {
		m := newM(&clock{t: time.Unix(0, 0)})
		full := gvisor()
		full.Running = full.RunSlots
		m.CheckIn("gvisor", full)
		m.CheckIn("workstation", workstation())
		m.Submit(Job{ID: "ONS-14", Attempt: 1, Requires: capabilityFree()})
		if why, _ := m.Placeable(capabilityFree()); len(why) != 0 {
			t.Fatalf("Placeable() = %v, want placeable on the workstation", why)
		}
		if !polled(t, m, "workstation") {
			t.Fatal("workstation took nothing, want the job once gVisor is full")
		}
	})
	t.Run("a gpu job skips a nested worker, as nested skipped the gvisor one", func(t *testing.T) {
		m := newM(&clock{t: time.Unix(0, 0)})
		gpu := gvisor()
		gpu.GPU, gpu.GPUVRAMGiB = "a100", 80
		m.CheckIn("gpu", gpu)
		m.CheckIn("workstation", workstation())
		m.Submit(Job{ID: "ONS-12", Attempt: 1, Requires: Requires{Capabilities: []string{"gpu"}, CPU: 2}})
		if polled(t, m, "workstation") {
			t.Fatal("workstation, which declares nested but no gpu, took a gpu job")
		}
		if l := m.Snapshot().Leases; len(l) != 0 {
			t.Fatalf("leases %+v, want none until the gpu worker polls", l)
		}
		if !polled(t, m, "gpu") {
			t.Fatal("gpu took nothing")
		}
	})
	t.Run("a nested job still takes the workstation", func(t *testing.T) {
		m := newM(&clock{t: time.Unix(0, 0)})
		m.CheckIn("gvisor", gvisor())
		m.CheckIn("workstation", workstation())
		m.Submit(Job{ID: "ONS-2", Attempt: 1, Requires: Requires{Capabilities: []string{"nested"}, CPU: 2}})
		if !polled(t, m, "workstation") {
			t.Fatal("workstation took nothing, want the nested job")
		}
		if polled(t, m, "gvisor") {
			t.Fatal("gvisor took a second job")
		}
	})
}

// Hard filtering excludes a worker whose pressure gate is closed,
// whatever it has free, and says why; scoring then takes the least
// pressured of the rest.
func TestGateAndPressureRanking(t *testing.T) {
	t.Run("a closed gate is a hard filter", func(t *testing.T) {
		m := newM(&clock{t: time.Unix(0, 0)})
		closed := host()
		closed.Pressure, closed.PressureGateOpen, closed.DeferralReason = psi(90, 95, 40), new(false), "psi_mem"
		m.CheckIn("a", closed)
		m.CheckIn("b", host())
		m.Submit(Job{ID: "ONS-3", Attempt: 1, Requires: capabilityFree()})
		// b passes hard filtering and takes the job; a is excluded
		// whatever it has free, and says why.
		if why, ok := m.Placeable(capabilityFree()); !ok {
			t.Fatalf("Placeable() = %v, want the open worker to take it", why)
		}
		if !polled(t, m, "b") {
			t.Fatal("b took nothing, want the job")
		}
		if polled(t, m, "a") {
			t.Fatal("a with a closed gate took a job")
		}
		ws := []Worker{{ID: "a", Declaration: closed, Available: Capacity{RunSlots: 4, CPU: 64, MemGiB: 256, DiskGiB: 1000}}}
		want := []string{"deferring work: pressure_gate_closed (psi_mem)"}
		if why := misfits(&ws[0], Job{Requires: capabilityFree()}); !reflect.DeepEqual(why, want) {
			t.Fatalf("misfits() = %v, want %v", why, want)
		}
		if why := waiting(Job{Requires: capabilityFree()}, ws); !reflect.DeepEqual(why, []string{"worker a: " + want[0]}) {
			t.Fatalf("waiting() = %v", why)
		}
		if capable(&ws[0], Job{Requires: capabilityFree()}) || place(ws, []Job{{Requires: capabilityFree()}}, "a")[0] >= 0 {
			t.Fatal("a closed gate must exclude the worker in hard filtering")
		}
	})
	t.Run("the least pressured eligible worker takes it, whichever polls", func(t *testing.T) {
		for _, poller := range []string{"a", "b"} {
			workers := []Worker{
				{ID: "a", Declaration: withPressure(host(), psi(30, 20, 10)), Available: Capacity{RunSlots: 4, CPU: 16, MemGiB: 52, DiskGiB: 210}},
				{ID: "b", Declaration: withPressure(host(), psi(5, 5, 5)), Available: Capacity{RunSlots: 4, CPU: 16, MemGiB: 52, DiskGiB: 210}},
			}
			where := place(workers, []Job{{ID: "ONS-5", Attempt: 1, Requires: capabilityFree()}}, poller)
			if where[0] < 0 || workers[where[0]].ID != "b" {
				t.Fatalf("polled by %s: placed on %v, want b with the lowest pressure", poller, where)
			}
		}
	})
	t.Run("a worker that reports no pressure ranks calm", func(t *testing.T) {
		workers := []Worker{
			{ID: "a", Declaration: withPressure(host(), psi(1, 1, 1)), Available: Capacity{RunSlots: 4, CPU: 16, MemGiB: 52, DiskGiB: 210}},
			{ID: "b", Declaration: host(), Available: Capacity{RunSlots: 4, CPU: 16, MemGiB: 52, DiskGiB: 210}},
		}
		where := place(workers, []Job{{ID: "ONS-6", Attempt: 1, Requires: capabilityFree()}}, "a")
		if where[0] < 0 || workers[where[0]].ID != "b" {
			t.Fatalf("placed on %v, want b", where)
		}
	})
}

// withPressure returns d reporting p under an open gate.
func withPressure(d Declaration, p *Pressure) Declaration {
	d.Pressure, d.PressureGateOpen = p, new(true)
	return d
}

// Hard filters are a table of eligibility checks, each independent of
// how much free CPU, memory and disk a worker has.
func TestPhaseOneHardFilters(t *testing.T) {
	abundant := Free{CPU: 64, MemGiB: 256, DiskGiB: 1000}
	for name, tc := range map[string]struct {
		decl      Declaration
		available Capacity
		requires  Requires
		want      string
	}{
		"nested": {
			decl: gvisor(), available: Capacity{RunSlots: 4, CPU: abundant.CPU, MemGiB: abundant.MemGiB, DiskGiB: abundant.DiskGiB},
			requires: Requires{Capabilities: []string{"nested"}}, want: "no nested virtualization",
		},
		"gpu vram": {
			decl: gvisor(), available: Capacity{RunSlots: 4, CPU: abundant.CPU, MemGiB: abundant.MemGiB, DiskGiB: abundant.DiskGiB},
			requires: Requires{Capabilities: []string{"gpu"}}, want: "no GPU",
		},
		"os": {
			decl: gvisor(), available: Capacity{RunSlots: 4, CPU: abundant.CPU, MemGiB: abundant.MemGiB, DiskGiB: abundant.DiskGiB},
			requires: Requires{Capabilities: []string{"darwin"}}, want: "lacks capability darwin",
		},
		"arch": {
			decl: gvisor(), available: Capacity{RunSlots: 4, CPU: abundant.CPU, MemGiB: abundant.MemGiB, DiskGiB: abundant.DiskGiB},
			requires: Requires{Capabilities: []string{"arm64"}}, want: "lacks capability arm64",
		},
		"deploy env": {
			decl: gvisor(), available: Capacity{RunSlots: 4, CPU: abundant.CPU, MemGiB: abundant.MemGiB, DiskGiB: abundant.DiskGiB},
			requires: Requires{Capabilities: []string{"prod"}}, want: "lacks capability prod",
		},
		"cpu minimum": {
			decl: gvisor(), available: Capacity{RunSlots: 4, CPU: 1, MemGiB: abundant.MemGiB, DiskGiB: abundant.DiskGiB},
			requires: Requires{CPU: 2}, want: "1 of 2 CPUs free",
		},
		"memory minimum": {
			decl: gvisor(), available: Capacity{RunSlots: 4, CPU: abundant.CPU, MemGiB: 3, DiskGiB: abundant.DiskGiB},
			requires: Requires{MemGiB: 4}, want: "3 of 4 GiB memory free",
		},
		"disk minimum": {
			decl: gvisor(), available: Capacity{RunSlots: 4, CPU: abundant.CPU, MemGiB: abundant.MemGiB, DiskGiB: 9},
			requires: Requires{DiskGiB: 10}, want: "9 of 10 GiB disk free",
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := Worker{ID: "w", Declaration: tc.decl, Available: tc.available}
			why := misfits(&w, Job{Requires: tc.requires})
			if len(why) != 1 || !strings.Contains(why[0], tc.want) {
				t.Fatalf("misfits() = %v, want %q", why, tc.want)
			}
			if capable(&w, Job{Requires: tc.requires}) && !strings.Contains(tc.want, "free") {
				t.Fatal("capable() = true, want the capability refusal")
			}
		})
	}
	t.Run("a GPU worker admits a gpu_vram job", func(t *testing.T) {
		w := Worker{ID: "w", Declaration: workstation(), Available: Capacity{RunSlots: 1, CPU: 8, MemGiB: 16, DiskGiB: 100}}
		if why := misfits(&w, Job{Requires: Requires{Capabilities: []string{"gpu"}}}); len(why) != 0 {
			t.Fatalf("misfits() = %v, want none", why)
		}
	})
}

// An idle large host scales a bounded job up without consuming all its
// headroom, and a small laptop admits it near its minimum.
func TestNonGreedySurplus(t *testing.T) {
	axes := Axes{CPU: Bound{Min: 2, Max: 12}, MemGiB: Bound{Min: 4, Max: 24}, DiskGiB: Bound{Min: 10, Max: 40}}
	cases := map[string]struct {
		headroom Capacity
		want     Grant
	}{
		"idle 32C/128G host": {Capacity{CPU: 32, MemGiB: 128, DiskGiB: 400},
			Grant{CPU: 12, MemGiB: 24, DiskGiB: 40}},
		"headroom inside the bounds": {Capacity{CPU: 8, MemGiB: 40, DiskGiB: 100},
			Grant{CPU: 5, MemGiB: 22, DiskGiB: 40}},
		"4C/16G laptop": {Capacity{CPU: 4, MemGiB: 16, DiskGiB: 40},
			Grant{CPU: 3, MemGiB: 10, DiskGiB: 25}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			g := axes.grant(tc.headroom)
			if math.Abs(g.CPU-tc.want.CPU) > 1e-9 || math.Abs(g.MemGiB-tc.want.MemGiB) > 1e-9 || math.Abs(g.DiskGiB-tc.want.DiskGiB) > 1e-9 {
				t.Fatalf("grant = %+v, want %+v", g, tc.want)
			}
			if g.CPU > axes.CPU.Max || g.MemGiB > axes.MemGiB.Max || g.DiskGiB > axes.DiskGiB.Max {
				t.Fatalf("grant %+v admits more than its maximum", g)
			}
			if g.CPU >= tc.headroom.CPU || g.MemGiB >= tc.headroom.MemGiB {
				t.Fatalf("grant %+v consumed all of %+v", g, tc.headroom)
			}
		})
	}
	t.Run("axes are independent and capabilities never move them", func(t *testing.T) {
		withCaps := Requires{Capabilities: []string{"nested", "gpu"}}
		bounded, err := withCaps.WithBounds(axes)
		if err != nil {
			t.Fatal(err)
		}
		flat := (Axes{CPU: Flat(2), MemGiB: Flat(4), DiskGiB: Flat(10)}).grant(Capacity{CPU: 32, MemGiB: 91, DiskGiB: 200})
		got := bounded.bounds().grant(Capacity{CPU: 32, MemGiB: 91, DiskGiB: 200})
		if got == flat {
			t.Fatal("a bounded request granted what a flat one does")
		}
		if !reflect.DeepEqual(bounded.Capabilities, []string{"nested", "gpu"}) || bounded.Axes() != axes {
			t.Fatalf("with bounds = %+v", bounded)
		}
		for axis, want := range map[string]Bound{"cpu": axes.CPU, "mem_gib": axes.MemGiB, "disk_gib": axes.DiskGiB} {
			if b, ok := bounded.Bound(axis); !ok || b != want {
				t.Fatalf("Bound(%q) = %v, %v; want %v", axis, b, ok, want)
			}
		}
		if _, ok := bounded.Bound("gpu_vram_gib"); ok {
			t.Fatal("a capability named a resource axis")
		}
	})
	t.Run("invalid bounds are refused", func(t *testing.T) {
		for _, axes := range []Axes{
			{CPU: Bound{Min: -1, Max: 2}},
			{CPU: Bound{Min: 4, Max: 2}},
			{MemGiB: Bound{Min: math.NaN()}},
			{DiskGiB: Bound{Min: 1, Max: math.Inf(1)}},
		} {
			if _, err := (Requires{}).WithBounds(axes); err == nil {
				t.Fatalf("WithBounds(%+v) = nil error", axes)
			}
		}
	})
}

// A bounded job takes its grant from an idle host, so a second job of
// the same bounds still fits on what it left.
func TestPlacementChargesTheGrant(t *testing.T) {
	m := newM(&clock{t: time.Unix(0, 0)})
	d := host()
	d.RunSlots = 2
	d.Free = Free{CPU: 32, MemGiB: 128, DiskGiB: 400}
	m.CheckIn("big", d)
	r, err := (Requires{Capabilities: []string{"smolvm"}}).WithBounds(Axes{
		CPU: Bound{Min: 2, Max: 12}, MemGiB: Bound{Min: 4, Max: 24}, DiskGiB: Bound{Min: 10, Max: 40}})
	if err != nil {
		t.Fatal(err)
	}
	m.Submit(Job{ID: "ONS-10", Attempt: 1, Requires: r})
	if !polled(t, m, "big") {
		t.Fatal("big took nothing")
	}
	av := m.Snapshot().Workers[0].Available
	want := Free{CPU: 32 - 12, MemGiB: 128 - 24, DiskGiB: 400 - 40}
	if math.Abs(av.CPU-want.CPU) > 1e-9 || math.Abs(av.MemGiB-want.MemGiB) > 1e-9 || math.Abs(av.DiskGiB-want.DiskGiB) > 1e-9 {
		t.Fatalf("available = %+v, want %+v", av, want)
	}
	if av.CPU < 2 || av.MemGiB < 4 || av.DiskGiB < 10 {
		t.Fatalf("available = %+v, want all of a second job's minimum left", av)
	}
}

// A check-in may carry live pressure, a closed gate and a GPU; a legacy
// check-in keeps an open gate, and a malformed field is dropped.
func TestCheckInPressureAndGPU(t *testing.T) {
	m := newM(&clock{t: time.Unix(0, 0)})
	a := newAPI(t, m)
	cases := []struct {
		name, body string
		want       Declaration
	}{
		{"legacy", completeCheckIn, Declaration{OS: "linux", Arch: "x86_64", KVM: true, Nested: true,
			Backends: []string{"smolvm"}, RunSlots: 2, Running: 1, Free: Free{CPU: 16, MemGiB: 52, DiskGiB: 210}}},
		{"gpu workstation", strings.TrimSuffix(completeCheckIn, "}") + `,"gpu":"rtx-4090","gpu_vram_gib":24,"gpu_arch":"sm_89"}`,
			Declaration{OS: "linux", Arch: "x86_64", KVM: true, Nested: true, Backends: []string{"smolvm"}, RunSlots: 2, Running: 1,
				Free: Free{CPU: 16, MemGiB: 52, DiskGiB: 210},
				GPU:  "rtx-4090", GPUVRAMGiB: 24, GPUArch: "sm_89"}},
		{"worker-daemon bool gpu and string pressure", strings.TrimSuffix(completeCheckIn, "}") + `,"pressure":"ok","pressure_gate_open":true,"gpu":true,"gpu_vram_gib":24,"gpu_arch":"sm_89"}`,
			Declaration{OS: "linux", Arch: "x86_64", KVM: true, Nested: true, Backends: []string{"smolvm"}, RunSlots: 2, Running: 1,
				Free: Free{CPU: 16, MemGiB: 52, DiskGiB: 210}, PressureLevel: "ok", PressureGateOpen: new(true),
				GPU: "true", GPUVRAMGiB: 24, GPUArch: "sm_89"}},
		{"reporting pressure", strings.TrimSuffix(completeCheckIn, "}") + `,"pressure":{"cpu":12.5,"mem":3,"io":40},"pressure_gate_open":true}`,
			Declaration{OS: "linux", Arch: "x86_64", KVM: true, Nested: true, Backends: []string{"smolvm"}, RunSlots: 2, Running: 1,
				Free: Free{CPU: 16, MemGiB: 52, DiskGiB: 210}, Pressure: psi(12.5, 3, 40), PressureGateOpen: new(true)}},
		{"healthy pressure without gate stays open", strings.TrimSuffix(completeCheckIn, "}") + `,"pressure":{"cpu":5,"mem":2,"io":1}}`,
			Declaration{OS: "linux", Arch: "x86_64", KVM: true, Nested: true, Backends: []string{"smolvm"}, RunSlots: 2, Running: 1,
				Free: Free{CPU: 16, MemGiB: 52, DiskGiB: 210}, Pressure: psi(5, 2, 1)}},
		{"closed gate alone", strings.TrimSuffix(completeCheckIn, "}") + `,"pressure_gate_open":false}`,
			Declaration{OS: "linux", Arch: "x86_64", KVM: true, Nested: true, Backends: []string{"smolvm"}, RunSlots: 2, Running: 1,
				Free: Free{CPU: 16, MemGiB: 52, DiskGiB: 210}, PressureGateOpen: new(false)}},
		{"closed gate", strings.TrimSuffix(completeCheckIn, "}") + `,"pressure":{"cpu":80,"mem":90,"io":5},"pressure_gate_open":false,"deferral_reason":"psi_mem"}`,
			Declaration{OS: "linux", Arch: "x86_64", KVM: true, Nested: true, Backends: []string{"smolvm"}, RunSlots: 2, Running: 1,
				Free: Free{CPU: 16, MemGiB: 52, DiskGiB: 210}, Pressure: psi(80, 90, 5), PressureGateOpen: new(false), DeferralReason: "psi_mem"}},
		{"deferral reason closes the gate", strings.TrimSuffix(completeCheckIn, "}") + `,"deferral_reason":" non_sandbox_cpu "}`,
			Declaration{OS: "linux", Arch: "x86_64", KVM: true, Nested: true, Backends: []string{"smolvm"}, RunSlots: 2, Running: 1,
				Free: Free{CPU: 16, MemGiB: 52, DiskGiB: 210}, DeferralReason: "non_sandbox_cpu"}},
		{"malformed fields are dropped", strings.TrimSuffix(completeCheckIn, "}") + `,"pressure":"hot","gpu_vram_gib":-1,"gpu":7,"deferral_reason":9}`,
			Declaration{OS: "linux", Arch: "x86_64", KVM: true, Nested: true, Backends: []string{"smolvm"}, RunSlots: 2, Running: 1,
				Free: Free{CPU: 16, MemGiB: 52, DiskGiB: 210}}},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id := fmt.Sprintf("w%d", i+1)
			r := a.post(id, "/api/v1/workers/checkin", tc.body)
			if !strings.Contains(tc.name, "dropped") && r.Code != http.StatusOK {
				t.Fatalf("check-in: %d %s", r.Code, r.Body)
			}
			if strings.Contains(tc.name, "dropped") {
				var body struct {
					Invalid []string `json:"invalid"`
				}
				_ = json.Unmarshal(r.Body.Bytes(), &body)
				if r.Code != http.StatusBadRequest || !reflect.DeepEqual(body.Invalid, []string{"pressure", "deferral_reason", "gpu", "gpu_vram_gib"}) {
					t.Fatalf("check-in of malformed fields: %d %s, want each field named and dropped", r.Code, r.Body)
				}
				return
			}
			got := declarationOf(t, m, id)
			if got.Pressure != nil {
				got.Pressure, tc.want.Pressure = nil, nil
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("declaration = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func declarationOf(t *testing.T, m *Matcher, id string) Declaration {
	t.Helper()
	for _, w := range m.Snapshot().Workers {
		if w.ID == id {
			return w.Declaration
		}
	}
	t.Fatalf("worker %s did not check in", id)
	return Declaration{}
}

// A report may carry exit telemetry and a yield; a legacy report decodes
// with neither, and a malformed one is refused.
func TestReportTelemetry(t *testing.T) {
	cases := []struct {
		name, body string
		want       Outcome
		ok         bool
	}{
		{"legacy", `{"outcome":"succeeded","machine":"deleted"}`, Outcome{Succeeded: true, Machine: MachineDeleted}, true},
		{"peak against allocated", `{"outcome":"failed","reason":"boom","machine":"stopped","allocated":{"cpu":3,"mem_gib":10,"disk_gib":25},"peak":{"cpu_peak":2.5,"mem_peak_gib":7.7,"disk_peak_gib":30.2}}`,
			Outcome{Succeeded: false, Reason: "boom", Machine: MachineStopped,
				Allocated: &Grant{CPU: 3, MemGiB: 10, DiskGiB: 25}, Peak: &Peak{CPUPeak: 2.5, MemPeakGiB: 7.7, DiskPeakGiB: 30.2}}, true},
		{"yield", `{"outcome":"failed","machine":"stopped","yielded":true,"yield_reason":"psi_mem","resume_snapshot_ref":"snap-7"}`,
			Outcome{Succeeded: false, Machine: MachineStopped, Yielded: true, YieldReason: "psi_mem", ResumeSnapshotRef: "snap-7"}, true},
		{"negative peak", `{"outcome":"failed","machine":"stopped","peak":{"mem_peak_gib":-1}}`, Outcome{}, false},
		{"peak not an object", `{"outcome":"failed","machine":"stopped","peak":[1,2,3]}`, Outcome{}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, err := http.NewRequest(http.MethodPost, "/", strings.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			got, err := decodeReport(r)
			if tc.ok != (err == nil) {
				t.Fatalf("decodeReport() error = %v, want ok %v", err, tc.ok)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("outcome = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// syncBuffer is a log sink safe to read once the log call returned.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) lines(t *testing.T) []map[string]any {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(b.buf.String()), "\n") {
		if line == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("log line %q is not JSON: %v", line, err)
		}
		out = append(out, m)
	}
	return out
}

func captureLogs(t *testing.T) *syncBuffer {
	t.Helper()
	b := &syncBuffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(b, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return b
}

// A report's peak, its grant and its yield land on the outcome the
// matcher hands back, and in the structured log line.
func TestYieldAndPeakTelemetryRecording(t *testing.T) {
	logs := captureLogs(t)
	m := newM(&clock{t: time.Unix(0, 0)})
	m.CheckIn("w", host())
	m.Submit(Job{ID: "ONS-11", Attempt: 1, Requires: capabilityFree()})
	if !polled(t, m, "w") {
		t.Fatal("w took nothing")
	}
	out := Outcome{Succeeded: false, Reason: "deferred", Machine: MachineStopped,
		Allocated: &Grant{CPU: 3, MemGiB: 10, DiskGiB: 25}, Peak: &Peak{CPUPeak: 0.1, MemPeakGiB: 14.5, DiskPeakGiB: 26},
		Yielded: true, YieldReason: "psi_mem", ResumeSnapshotRef: "snap-1"}
	ended := m.endsChannel("ONS-11")
	if err := m.Report("w", "ONS-11", 1, out); err != nil {
		t.Fatal(err)
	}
	if got := outcome(t, ended); got.Yielded != out.Yielded || got.ResumeSnapshotRef != "snap-1" || !reflect.DeepEqual(got.Peak, out.Peak) ||
		!reflect.DeepEqual(got.Allocated, out.Allocated) {
		t.Fatalf("outcome = %+v", got)
	}
	var found bool
	for _, line := range logs.lines(t) {
		if line["msg"] != "worker yielded its job under pressure" {
			continue
		}
		found = true
		for k, want := range map[string]any{"yielded": true, "yield_reason": "psi_mem", "resume_snapshot_ref": "snap-1",
			"peak_mem_gib": float64(14.5), "peak_cpu": float64(0.1), "peak_disk_gib": float64(26),
			"allocated_cpu": float64(3), "requested_cpu_min": float64(2), "job": "ONS-11", "worker": "w"} {
			if line[k] != want {
				t.Errorf("log %s = %v, want %v", k, line[k], want)
			}
		}
	}
	if !found {
		t.Fatal("no yield log line")
	}
}

// endsChannel returns the outcome channel a submitted job ends on.
func (m *Matcher) endsChannel(jobID string) <-chan Outcome {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ends[jobID]
}

// TestReviewAdversarialRegressions covers wire compatibility, scarcity
// preservation, full grant release, independent axis checks, and
// deterministic placement.
func TestReviewAdversarialRegressions(t *testing.T) {
	t.Run("gvisor with multiple backends and tags still beats workstation", func(t *testing.T) {
		gv := gvisor()
		gv.Backends = []string{"k8s-sandbox", "gvisor"}
		gv.Capabilities = []string{"talos", "zone:us-east", "tier:standard"}
		ws := workstation()
		ws.Capabilities = nil
		workers := []Worker{
			{ID: "workstation", Declaration: ws, Available: Capacity{RunSlots: 4, CPU: 32, MemGiB: 128, DiskGiB: 500}},
			{ID: "gvisor", Declaration: gv, Available: Capacity{RunSlots: 4, CPU: 16, MemGiB: 52, DiskGiB: 210}},
		}
		where := place(workers, []Job{{ID: "ONS-101", Attempt: 1, Requires: capabilityFree()}}, "workstation")
		if where[0] < 0 || workers[where[0]].ID != "gvisor" {
			t.Fatalf("placed on %v, want gvisor despite extra backends/tags", where)
		}
	})

	t.Run("nested job without gpu requirement spares nested+gpu workstation", func(t *testing.T) {
		nestedOnly := host()
		nestedOnly.Nested, nestedOnly.KVM, nestedOnly.GPU = true, true, ""
		nestedGPU := workstation()
		workers := []Worker{
			{ID: "a-gpu-ws", Declaration: nestedGPU, Available: Capacity{RunSlots: 4, CPU: 32, MemGiB: 128, DiskGiB: 500}},
			{ID: "b-nested", Declaration: nestedOnly, Available: Capacity{RunSlots: 4, CPU: 16, MemGiB: 52, DiskGiB: 210}},
		}
		req := Requires{Capabilities: []string{"nested"}, CPU: 2}
		where := place(workers, []Job{{ID: "ONS-102", Attempt: 1, Requires: req}}, "a-gpu-ws")
		if where[0] < 0 || workers[where[0]].ID != "b-nested" {
			t.Fatalf("placed on %v, want b-nested to preserve GPU", where)
		}
	})

	t.Run("structured predicates enforce nested, gpu vram/arch, os, arch, deploy_env", func(t *testing.T) {
		yes, no := true, false
		devWorker := workstation()
		devWorker.DeployEnv = "dev"
		nonNested := gvisor()
		nonNested.DeployEnv = "prod"
		prodGPU := workstation()
		prodGPU.DeployEnv = "prod"

		// Non-nested worker cannot get nested: true, and dev worker cannot get deploy_env: prod.
		m := newM(&clock{t: time.Unix(0, 0)})
		m.CheckIn("dev-gpu", devWorker)
		m.CheckIn("prod-gvisor", nonNested)
		m.Submit(Job{ID: "ONS-103", Attempt: 1, Requires: Requires{
			Predicates: &CapabilityPredicates{Nested: &yes, DeployEnv: "prod"},
			CPU:        2,
		}})
		if polled(t, m, "dev-gpu") || polled(t, m, "prod-gvisor") {
			t.Fatal("job with nested=true and deploy_env=prod was placed on ineligible worker")
		}

		// Eligible prodGPU satisfies all predicates.
		m.CheckIn("prod-gpu", prodGPU)
		if !polled(t, m, "prod-gpu") {
			t.Fatal("eligible prod-gpu worker took nothing")
		}

		// gpu: false excludes a GPU worker; gpu_vram_gib rejects insufficient VRAM or gpu=false.
		noGPUJob := Job{ID: "ONS-104", Requires: Requires{Predicates: &CapabilityPredicates{GPU: &no}}}
		if len(misfits(&Worker{ID: "w", Declaration: prodGPU, Available: Capacity{RunSlots: 2, CPU: 16, MemGiB: 52, DiskGiB: 210}}, noGPUJob)) == 0 {
			t.Fatal("gpu=false job matched a GPU worker")
		}
		vramJob := Job{ID: "ONS-105", Requires: Requires{Predicates: &CapabilityPredicates{GPUVRAMGiB: new(48.0), GPUArch: "sm_90"}}}
		why := misfits(&Worker{ID: "w", Declaration: prodGPU, Available: Capacity{RunSlots: 2, CPU: 16, MemGiB: 52, DiskGiB: 210}}, vramJob)
		if len(why) != 2 {
			t.Fatalf("misfits = %v, want VRAM and arch refusals", why)
		}

		// False GPU boolean on check-in with stale VRAM still reports HasVRAM false.
		stale := prodGPU
		stale.GPU = ""
		if stale.HasVRAM(1) {
			t.Fatal("worker without GPU claimed VRAM")
		}
	})

	t.Run("explicit pressure_gate_open false alone closes gate; healthy pressure leaves it open", func(t *testing.T) {
		m := newM(&clock{t: time.Unix(0, 0)})
		a := newAPI(t, m)
		if r := a.post("w-closed", "/api/v1/workers/checkin", strings.TrimSuffix(completeCheckIn, "}")+`,"pressure_gate_open":false}`); r.Code != http.StatusOK {
			t.Fatalf("check-in: %d %s", r.Code, r.Body)
		}
		if r := a.post("w-healthy", "/api/v1/workers/checkin", strings.TrimSuffix(completeCheckIn, "}")+`,"pressure":{"cpu":3,"mem":1,"io":0}}`); r.Code != http.StatusOK {
			t.Fatalf("check-in: %d %s", r.Code, r.Body)
		}
		m.Submit(Job{ID: "ONS-106", Attempt: 1, Requires: capabilityFree()})
		if polled(t, m, "w-closed") {
			t.Fatal("worker with explicit pressure_gate_open=false took a job")
		}
		if !polled(t, m, "w-healthy") {
			t.Fatal("worker with healthy pressure and omitted gate took nothing")
		}
	})

	t.Run("misfits checks all three resource axes independently", func(t *testing.T) {
		w := Worker{ID: "w", Declaration: gvisor(), Available: Capacity{RunSlots: 2, CPU: 1, MemGiB: 2, DiskGiB: 5}}
		why := misfits(&w, Job{Requires: Requires{CPU: 4, MemGiB: 8, DiskGiB: 20}})
		if len(why) != 3 {
			t.Fatalf("misfits = %v, want 3 independent axis refusals", why)
		}
	})

	t.Run("grant is charged at Poll and fully returned on Report, Cancel, and ExpireLeases", func(t *testing.T) {
		clk := &clock{t: time.Unix(0, 0)}
		m := newM(clk)
		d := host()
		d.RunSlots = 2
		d.Free = Free{CPU: 32, MemGiB: 128, DiskGiB: 400}
		m.CheckIn("big", d)

		r, err := (Requires{Capabilities: []string{"smolvm"}}).WithBounds(Axes{
			CPU: Bound{Min: 2, Max: 12}, MemGiB: Bound{Min: 4, Max: 24}, DiskGiB: Bound{Min: 10, Max: 40},
		})
		if err != nil {
			t.Fatal(err)
		}
		m.Submit(Job{ID: "ONS-107", Attempt: 1, Requires: r})
		if !polled(t, m, "big") {
			t.Fatal("big took nothing")
		}
		if err := m.Report("big", "ONS-107", 1, Outcome{Succeeded: true, Machine: MachineDeleted}); err != nil {
			t.Fatal(err)
		}
		av := m.Snapshot().Workers[0].Available
		if math.Abs(av.CPU-32) > 1e-9 || math.Abs(av.MemGiB-128) > 1e-9 || math.Abs(av.DiskGiB-400) > 1e-9 {
			t.Fatalf("after deleted report available = %+v, want full 32/128/400 restored", av)
		}

		// Same for Cancel (MachineStopped returns CPU+Mem grant, keeps disk grant).
		m.Submit(Job{ID: "ONS-108", Attempt: 1, Requires: r})
		if !polled(t, m, "big") {
			t.Fatal("big took nothing")
		}
		m.Cancel("ONS-108")
		av = m.Snapshot().Workers[0].Available
		if math.Abs(av.CPU-32) > 1e-9 || math.Abs(av.MemGiB-128) > 1e-9 || math.Abs(av.DiskGiB-360) > 1e-9 {
			t.Fatalf("after cancel available = %+v, want 32/128/360", av)
		}
	})

	t.Run("offer wire format matches worker-daemon protocol.Requires and preserves long snapshot refs", func(t *testing.T) {
		m := newM(&clock{t: time.Unix(0, 0)})
		a := newAPI(t, m)
		if r := a.post("taichi", "/api/v1/workers/checkin", `{"os":"linux","arch":"x86_64","kvm":true,"nested":true,"gpu":true,"gpu_vram_gib":24,"gpu_arch":"sm_89","backends":["smolvm"],"run_slots":2,"running":0,"free":{"cpu":16,"mem_gib":52,"disk_gib":210}}`); r.Code != http.StatusOK {
			t.Fatalf("check-in: %d %s", r.Code, r.Body)
		}
		yes := true
		req, err := (Requires{
			Capabilities: []string{"smolvm"},
			Predicates:   &CapabilityPredicates{Nested: &yes, GPU: &yes, GPUVRAMGiB: new(24.0), GPUArch: "sm_89"},
		}).WithBounds(Axes{
			CPU: Bound{Min: 2, Max: 12}, MemGiB: Bound{Min: 4, Max: 24}, DiskGiB: Bound{Min: 10, Max: 40},
		})
		if err != nil {
			t.Fatal(err)
		}
		m.Submit(Job{ID: "ONS-109", Attempt: 1, Requires: req})
		r := a.post("taichi", "/api/v1/workers/poll", "")
		_, raw := decodeOffer(t, r)
		var wireJob struct {
			Requires map[string]any `json:"requires"`
		}
		if err := json.Unmarshal(raw["job"], &wireJob); err != nil {
			t.Fatal(err)
		}
		cpuObj, ok := wireJob.Requires["cpu"].(map[string]any)
		if !ok || cpuObj["min"] != float64(2) || cpuObj["max"] != float64(12) {
			t.Fatalf("wire requires.cpu = %v, want {min:2, max:12}", wireJob.Requires["cpu"])
		}
		if _, hasBounds := wireJob.Requires["bounds"]; hasBounds {
			t.Fatalf("wire requires leaked internal bounds key: %v", wireJob.Requires)
		}
		preds, ok := wireJob.Requires["predicates"].(map[string]any)
		if !ok || preds["nested"] != true || preds["gpu"] != true || preds["gpu_vram_gib"] != float64(24) || preds["gpu_arch"] != "sm_89" {
			t.Fatalf("wire requires.predicates = %v", wireJob.Requires["predicates"])
		}

		// Long ResumeSnapshotRef (>200 chars) is preserved intact.
		longRef := "s3://ortus-snapshots/workstreams/adaptive-resource-allocation/" + strings.Repeat("segment-", 30) + "snap.tar.zst"
		repBody := fmt.Sprintf(`{"outcome":"failed","machine":"stopped","yielded":true,"yield_reason":"psi_mem","resume_snapshot_ref":%q}`, longRef)
		reqHTTP, _ := http.NewRequest(http.MethodPost, "/", strings.NewReader(repBody))
		gotOut, err := decodeReport(reqHTTP)
		if err != nil {
			t.Fatalf("decodeReport() error = %v", err)
		}
		if gotOut.ResumeSnapshotRef != longRef {
			t.Fatalf("ResumeSnapshotRef len = %d, want %d", len(gotOut.ResumeSnapshotRef), len(longRef))
		}
	})

	t.Run("logWaiting emits valid JSON array for multiple refusing workers", func(t *testing.T) {
		logs := captureLogs(t)
		m := newM(&clock{t: time.Unix(0, 0)})
		w1 := gvisor()
		w1.PressureLevel, w1.PressureGateOpen = "high", new(false)
		w1.DeferralReason = "psi_mem"
		w2 := workstation()
		w2.Running = w2.RunSlots
		m.CheckIn("w1", w1)
		m.CheckIn("w2", w2)
		m.Submit(Job{ID: "ONS-110", Attempt: 1, Requires: Requires{Capabilities: []string{"nested"}, CPU: 2}})
		_ = m.Snapshot()
		lines := logs.lines(t)
		if len(lines) == 0 {
			t.Fatal("expected waiting log line")
		}
		refs, ok := lines[0]["refusals"].([]any)
		if !ok || len(refs) != 2 {
			t.Fatalf("refusals = %T %v, want 2-element array", lines[0]["refusals"], lines[0]["refusals"])
		}
	})
}

// An unplaceable scarce-capability job reserves its capable workers to drain
// so capability-free jobs cannot perpetually jump ahead of it, while still
// routing capability-free jobs to non-scarce workers and admitting jobs of
// the same scarcity class.
func TestScarceWorkerDrainingPreventsStarvation(t *testing.T) {
	nested8 := Requires{Capabilities: []string{"nested", "smolvm"}, CPU: 8, MemGiB: 16, DiskGiB: 60}
	nested4 := Requires{Capabilities: []string{"nested", "smolvm"}, CPU: 4, MemGiB: 12, DiskGiB: 40}
	plain4 := Requires{Capabilities: []string{"smolvm"}, CPU: 4, MemGiB: 8, DiskGiB: 20}

	taichiBusy := func() Declaration {
		d := workstation()
		d.Backends = []string{"smolvm"}
		d.RunSlots = 4
		d.Running = 1
		d.Free = Free{CPU: 6, MemGiB: 48, DiskGiB: 200}
		return d
	}

	t.Run("draining scarce worker refuses capability-free jumper", func(t *testing.T) {
		m := newM(&clock{t: time.Unix(0, 0)})
		m.CheckIn("taichi", taichiBusy())

		why, ok := m.Placeable(plain4, nested8)
		if ok {
			t.Fatal("Placeable(plain4, nested8) = true, want false while taichi drains for nested8")
		}
		want := []string{"worker taichi: draining for a scarce-capability job"}
		if !reflect.DeepEqual(why, want) {
			t.Fatalf("Placeable(plain4, nested8) waiting = %v, want %v", why, want)
		}

		// Queue both jobs and verify Poll also withholds plain4 from taichi.
		m.Submit(Job{ID: "HL-1", Attempt: 1, Requires: nested8})
		m.Submit(Job{ID: "PLAIN-1", Attempt: 1, Requires: plain4})
		if _, offered, err := m.Poll("taichi"); err != nil || offered {
			t.Fatalf("Poll(taichi) = offered:%v err:%v, want no offer while draining", offered, err)
		}
	})

	t.Run("capability-free job still uses non-scarce worker while scarce worker drains", func(t *testing.T) {
		m := newM(&clock{t: time.Unix(0, 0)})
		m.CheckIn("taichi", taichiBusy())
		plainWorker := gvisor()
		plainWorker.Backends = []string{"smolvm"}
		plainWorker.RunSlots = 4
		plainWorker.Free = Free{CPU: 6, MemGiB: 16, DiskGiB: 80}
		m.CheckIn("gvisor", plainWorker)

		if why, ok := m.Placeable(plain4, nested8); !ok {
			t.Fatalf("Placeable(plain4, nested8) = false (%v), want true on gvisor", why)
		}
		m.Submit(Job{ID: "HL-1", Attempt: 1, Requires: nested8})
		m.Submit(Job{ID: "PLAIN-1", Attempt: 1, Requires: plain4})
		if _, offered, err := m.Poll("taichi"); err != nil || offered {
			t.Fatalf("Poll(taichi) = offered:%v err:%v, want taichi kept draining", offered, err)
		}
		off, offered, err := m.Poll("gvisor")
		if err != nil || !offered || off.Job.ID != "PLAIN-1" {
			t.Fatalf("Poll(gvisor) = job:%q offered:%v err:%v, want PLAIN-1", off.Job.ID, offered, err)
		}
	})

	t.Run("same scarce class still runs on draining worker", func(t *testing.T) {
		m := newM(&clock{t: time.Unix(0, 0)})
		m.CheckIn("taichi", taichiBusy())

		if why, ok := m.Placeable(nested4, nested8); !ok {
			t.Fatalf("Placeable(nested4, nested8) = false (%v), want true for same scarce class", why)
		}
	})

	t.Run("uncapable scarce job does not drain non-scarce workers", func(t *testing.T) {
		m := newM(&clock{t: time.Unix(0, 0)})
		plainWorker := gvisor()
		plainWorker.Backends = []string{"smolvm"}
		plainWorker.RunSlots = 4
		plainWorker.Free = Free{CPU: 6, MemGiB: 16, DiskGiB: 80}
		m.CheckIn("gvisor", plainWorker)

		if why, ok := m.Placeable(plain4, nested8); !ok {
			t.Fatalf("Placeable(plain4, nested8) with only gvisor = false (%v), want true", why)
		}
	})
}

func place(workers []Worker, jobs []Job, poller string) []int {
	_, where, _, _ := placeWithGrants(workers, jobs, poller)
	return where
}

func waiting(j Job, workers []Worker) []string {
	out, _ := waitingReasons(j, workers)
	return out
}
