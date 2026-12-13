// Package worker matches jobs to workers that dial out to Sortie. A
// worker checks in with its capabilities and free resources, polls for
// a job, and holds a lease on it that it renews by heartbeat until it
// reports the attempt's outcome. The rule that decides who holds a
// lease sits behind [Leaser].
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sortie-ai/sortie/internal/egress"
	"github.com/sortie-ai/sortie/internal/forge"
)

// Protocol is the worker API protocol version this package serves.
const Protocol = 1

// Errors reported by the matcher and the lease rule.
var (
	ErrUnknownWorker = errors.New("worker: unknown worker")
	ErrUnknownLease  = errors.New("worker: unknown lease")
	ErrLeaseHeld     = errors.New("worker: job already leased")
	ErrLeaseLost     = errors.New("worker: lease expired or held by another worker")
	// ErrJobGone reports a job attempt that ended, or that Sortie does
	// not hold; [GoneError] says which.
	ErrJobGone = errors.New("worker: job attempt gone")
	// ErrRecovering reports a job attempt Sortie does not know while it
	// is still adopting the runs a previous process left with workers.
	ErrRecovering = errors.New("worker: Sortie is still adopting the runs it restored")
)

// GoneError is [ErrJobGone] with why the attempt is gone.
type GoneError struct{ Reason string }

func (e *GoneError) Error() string { return "worker: job attempt gone: " + e.Reason }

// Is reports [ErrJobGone] as e's kind.
func (e *GoneError) Is(target error) bool { return target == ErrJobGone }

// Free is what a worker has free after its own reserve and floor: CPUs,
// memory in GiB and disk in GiB.
type Free struct {
	CPU     float64 `json:"cpu"`
	MemGiB  float64 `json:"mem_gib"`
	DiskGiB float64 `json:"disk_gib"`
}

// Declaration is what a worker states at check-in: its capabilities,
// its run slots and how many machines it runs, what it has free, and how
// pressured its host is. A running machine counts against the run slots;
// a stopped one only against the free disk.
type Declaration struct {
	OS       string   `json:"os"`
	Arch     string   `json:"arch"`
	KVM      bool     `json:"kvm"`
	Nested   bool     `json:"nested"`
	Backends []string `json:"backends"`
	RunSlots int      `json:"run_slots"`
	Running  int      `json:"running"`
	Free     Free     `json:"free"`
	// Used is what the worker's running jobs were promised; nil when the
	// worker does not say.
	Used *Free `json:"used,omitempty"`
	// Unmanaged lists the machines on the worker's host that no Sortie
	// started; nil when the worker does not say.
	Unmanaged []Unmanaged `json:"unmanaged,omitzero"`
	// Capabilities lists what else the worker offers a job, such as a
	// host it reaches that other workers' egress refuses; nil when it
	// says nothing more.
	Capabilities []string `json:"capabilities,omitzero"`
	// DeployEnv is the deployment environment the worker serves; empty
	// when it names none.
	DeployEnv string `json:"deploy_env,omitempty"`
	// Pressure is the worker's live host pressure, as a Pressure Sharing
	// Index reading in percent; nil when the worker does not report one.
	Pressure *Pressure `json:"pressure,omitempty"`
	// PressureLevel is the worker's qualitative pressure level (such as
	// "ok", "high", or "critical") when sent as a string.
	PressureLevel string `json:"pressure_level,omitempty"`
	// PressureGateOpen reports whether the worker admits new work under
	// its pressure policy. Nil defaults to open unless DeferralReason is
	// non-empty, so a worker that sends no gate keeps taking jobs while
	// an explicit false is always honored.
	PressureGateOpen *bool `json:"pressure_gate_open,omitempty"`
	// DeferralReason is why a worker with a closed gate defers work, such
	// as "psi_mem"; empty when it names none.
	DeferralReason string `json:"deferral_reason,omitempty"`
	// GPU is the GPU a worker offers a job, such as "rtx-4090" or "true";
	// empty when it offers none.
	GPU string `json:"gpu,omitempty"`
	// GPUVRAMGiB is the GPU's memory; zero when the worker offers no GPU
	// or does not say.
	GPUVRAMGiB float64 `json:"gpu_vram_gib,omitempty"`
	// GPUArch is the GPU's architecture, such as "sm_89"; empty when the
	// worker does not say.
	GPUArch string `json:"gpu_arch,omitempty"`
}

// Pressure is a worker's live host pressure on its three resource
// axes: what the kernel's Pressure Sharing Index reports, in percent. A
// reading over 100 is taken as it comes: it is an observation, not a
// promise.
type Pressure struct {
	CPU float64 `json:"cpu"`
	Mem float64 `json:"mem"`
	IO  float64 `json:"io"`
}

// Score is the pressure a placement ranks a worker by: the sum of its
// axes, so a host under memory pressure and one under CPU pressure count
// alike, and the least pressured host takes the job whichever axis bears
// it.
func (p Pressure) Score() float64 { return p.CPU + p.Mem + p.IO }

// HasVRAM reports whether the worker declares a GPU with at least n GiB
// of VRAM.
func (d Declaration) HasVRAM(n float64) bool {
	return d.GPU != "" && d.GPUVRAMGiB > 0 && d.GPUVRAMGiB >= n
}

// Satisfies reports whether d satisfies every capability and structured
// predicate required by r.
func (d Declaration) Satisfies(r Requires) bool {
	return len(lacksRequires(d, r)) == 0
}

// has reports whether the declaration includes capability c: its OS,
// its architecture, "kvm", "nested", "gpu", one of its backends, or one
// of its declared capabilities.
func (d Declaration) has(c string) bool {
	switch c {
	case "kvm":
		return d.KVM
	case "nested":
		return d.Nested
	case "gpu":
		return d.GPU != ""
	}
	return c == d.OS || c == d.Arch || slices.Contains(d.Backends, c) || slices.Contains(d.Capabilities, c)
}

// satisfies reports whether the declaration meets capability predicate
// c. Besides what [Declaration.has] admits, structured key:value strings
// match GPU, OS, arch, nested, and deploy_env predicates.
func (d Declaration) satisfies(c string) bool {
	kind, value, ok := strings.Cut(c, ":")
	if !ok {
		return d.has(c)
	}
	val := strings.TrimSpace(value)
	switch kind {
	case "gpu_vram_gib":
		n, err := strconv.ParseFloat(val, 64)
		if err != nil || math.IsNaN(n) || math.IsInf(n, 0) || n < 0 {
			return false
		}
		if n == 0 {
			return d.GPU != ""
		}
		return d.HasVRAM(n)
	case "gpu_arch":
		return d.GPU != "" && val != "" && d.GPUArch == val
	case "gpu_model":
		return d.GPU != "" && val != "" && d.GPU == val
	case "os":
		return val != "" && d.OS == val
	case "arch":
		return val != "" && d.Arch == val
	case "deploy_env":
		return val != "" && d.DeployEnv == val
	case "nested":
		if b, err := strconv.ParseBool(val); err == nil {
			return d.Nested == b
		}
	case "gpu":
		if b, err := strconv.ParseBool(val); err == nil {
			return (d.GPU != "") == b
		}
		return val != "" && d.GPU == val
	}
	return d.has(c)
}

// open reports whether the declaration's pressure gate is open. When
// PressureGateOpen is explicitly set it is authoritative; when omitted,
// the gate defaults open unless DeferralReason indicates a deferral.
func (d Declaration) open() bool {
	if d.PressureGateOpen != nil {
		return *d.PressureGateOpen
	}
	return d.DeferralReason == ""
}

// pressureScore is what a placement ranks the declaration by: its live
// numeric PSI score, else a qualitative pressure level fallback, or zero
// when neither is reported. Non-finite readings sort last.
func (d Declaration) pressureScore() float64 {
	if d.Pressure != nil {
		s := d.Pressure.Score()
		if math.IsNaN(s) || math.IsInf(s, 0) {
			return math.MaxFloat64
		}
		return s
	}
	switch strings.ToLower(d.PressureLevel) {
	case "", "ok", "none", "low":
		return 0
	case "elevated", "medium", "moderate", "warn":
		return 25
	case "high":
		return 50
	case "critical":
		return 100
	default:
		return 25
	}
}

// unusedScarcity returns a weighted penalty for scarce capabilities
// (nested virtualization, GPU, KVM) that the worker offers and the job
// does not require, preserving scarce workstations for jobs that need
// them.
func (d Declaration) unusedScarcity(r Requires) int {
	p := 0
	if d.Nested && !r.needsNested() {
		p += 4
	}
	if d.GPU != "" && !r.needsGPU() {
		p += 2
	}
	if d.KVM && !r.needsKVM() {
		p++
	}
	return p
}

// spare counts the distinct capabilities the declaration includes that r
// does not require.
func (d Declaration) spare(r Requires) int {
	seen := make(map[string]struct{}, len(d.Backends)+len(d.Capabilities)+5)
	add := func(c string) {
		if c != "" {
			seen[c] = struct{}{}
		}
	}
	add(d.OS)
	add(d.Arch)
	for _, b := range d.Backends {
		add(b)
	}
	for _, c := range d.Capabilities {
		add(c)
	}
	if d.KVM {
		add("kvm")
	}
	if d.Nested {
		add("nested")
	}
	if d.GPU != "" {
		add("gpu")
	}
	n := 0
	for c := range seen {
		if !r.requiresCapability(c) {
			n++
		}
	}
	return n
}

// Capacity is what the matcher counts a worker as having free now: the
// latest declaration, less the jobs offered since, plus what reports
// since returned.
type Capacity struct {
	RunSlots int     `json:"run_slots"`
	CPU      float64 `json:"cpu"`
	MemGiB   float64 `json:"mem_gib"`
	DiskGiB  float64 `json:"disk_gib"`
}

// Worker is a checked-in worker.
type Worker struct {
	ID          string         `json:"id"`
	Declaration Declaration    `json:"declaration"`
	LastCheckIn time.Time      `json:"last_check_in"`
	Available   Capacity       `json:"available"`
	Pressure    PressureView   `json:"pressure"`
	Runs        []RunTelemetry `json:"runs"`
	// Gone reports that the worker has not checked in for more than
	// [GoneHeartbeats] heartbeat intervals. A gone worker takes no new
	// job until it checks in again; the jobs it holds keep their leases.
	Gone bool `json:"gone"`
}

// PressureView is a worker's live pressure and admission gate as the
// state API shows it, and what its machines last used.
type PressureView struct {
	// Listeners reports whether the worker sent a pressure reading.
	Listeners bool `json:"listeners"`
	// CPU, Mem and IO are the Pressure Sharing Index in percent, each
	// zero when the worker sent none.
	CPU float64 `json:"cpu"`
	Mem float64 `json:"mem"`
	IO  float64 `json:"io"`
	// Score is the sum of the three, what a placement ranks by.
	Score float64 `json:"score"`
	// GateOpen reports whether the worker admits new work.
	GateOpen bool `json:"gate_open"`
	// DeferralReason is why a worker with a closed gate defers, such as
	// "psi_mem".
	DeferralReason string `json:"deferral_reason,omitempty"`
}

// pressureView returns w's live pressure and gate.
func (w *Worker) pressureView() PressureView {
	v := PressureView{Listeners: w.Declaration.Pressure != nil, GateOpen: w.Declaration.open(),
		DeferralReason: w.Declaration.DeferralReason, Score: w.Declaration.pressureScore()}
	if p := w.Declaration.Pressure; p != nil {
		v.CPU, v.Mem, v.IO = p.CPU, p.Mem, p.IO
	}
	return v
}

// RunTelemetry is one job a worker holds, its grant and peak as far as
// Sortie knows them.
type RunTelemetry struct {
	Job     string `json:"job"`
	Attempt int    `json:"attempt"`
	Grant
	// Requested is the job's resource bounds.
	Requested Axes `json:"requested"`
	// Peak is what the machine used, once it reported; nil before.
	Peak *Peak `json:"peak,omitempty"`
}

// runTelemetry returns what w holds, ordered by job.
func (m *Matcher) runTelemetry(w *Worker) []RunTelemetry {
	out := []RunTelemetry{}
	for id, g := range m.charged {
		if g.Worker != w.ID {
			continue
		}
		rt := RunTelemetry{Job: id, Grant: g.Grant}
		if j, ok := m.leased[id]; ok {
			rt.Attempt, rt.Requested = j.Attempt, j.Requires.bounds()
		}
		if h, ok := m.handoff[id]; ok && h.Attempt == rt.Attempt {
			rt.Peak = h.Peak
		}
		out = append(out, rt)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Job < out[j].Job })
	return out
}

// GoneHeartbeats is how many heartbeat intervals may pass without a
// check-in before a worker counts as gone.
const GoneHeartbeats = 3

// CapabilityPredicates are structured hard capability predicates on a
// worker. They remain strictly orthogonal to resource bounds and never
// alter CPU, memory, or disk sizes.
type CapabilityPredicates struct {
	Nested     *bool    `json:"nested,omitempty"`
	GPU        *bool    `json:"gpu,omitempty"`
	GPUModel   string   `json:"gpu_model,omitempty"`
	GPUVRAMGiB *float64 `json:"gpu_vram_gib,omitempty"`
	GPUArch    string   `json:"gpu_arch,omitempty"`
	OS         string   `json:"os,omitempty"`
	Arch       string   `json:"arch,omitempty"`
	DeployEnv  string   `json:"deploy_env,omitempty"`
}

// Empty reports whether no structured predicate is set.
func (p CapabilityPredicates) Empty() bool {
	return p.Nested == nil && p.GPU == nil && p.GPUModel == "" && p.GPUVRAMGiB == nil &&
		p.GPUArch == "" && p.OS == "" && p.Arch == "" && p.DeployEnv == ""
}

// Clone returns a deep copy of p, or nil when p is nil.
func (p *CapabilityPredicates) Clone() *CapabilityPredicates {
	if p == nil {
		return nil
	}
	cp := *p
	if p.Nested != nil {
		cp.Nested = new(*p.Nested)
	}
	if p.GPU != nil {
		cp.GPU = new(*p.GPU)
	}
	if p.GPUVRAMGiB != nil {
		cp.GPUVRAMGiB = new(*p.GPUVRAMGiB)
	}
	return &cp
}

// CapabilityLabels returns the human-readable list of capabilities and
// structured predicates required by r.
func (r Requires) CapabilityLabels() []string {
	out := slices.Clone(r.Capabilities)
	add := func(label string) {
		if label != "" && !slices.Contains(out, label) {
			out = append(out, label)
		}
	}
	if r.Predicates == nil {
		return out
	}
	p := r.Predicates
	if p.Nested != nil {
		if *p.Nested {
			add("nested")
		} else {
			add("non-nested")
		}
	}
	if p.GPU != nil {
		if *p.GPU {
			add("gpu")
		} else {
			add("no gpu")
		}
	}
	if p.GPUModel != "" {
		add("gpu_model=" + p.GPUModel)
	}
	if p.GPUVRAMGiB != nil {
		add(fmt.Sprintf("gpu_vram>=%gGiB", *p.GPUVRAMGiB))
	}
	if p.GPUArch != "" {
		add("gpu_arch=" + p.GPUArch)
	}
	if p.OS != "" {
		add(p.OS)
	}
	if p.Arch != "" {
		add(p.Arch)
	}
	if p.DeployEnv != "" {
		add("deploy_env=" + p.DeployEnv)
	}
	return out
}

// Requires is what a job needs of a worker: every capability listed, every
// structured predicate, and on each of three independent resource axes at
// least its minimum free, besides a run slot. CPUs, memory and disk are
// each a bound between a minimum and a maximum, where a flat scalar has
// min == max; a requirement that sets only the flat fields has that
// bound on each axis. Capability predicates never tighten or loosen a
// bound.
type Requires struct {
	Capabilities []string `json:"capabilities"`
	// Predicates holds optional structured capability predicates; nil
	// when unset.
	Predicates *CapabilityPredicates `json:"predicates,omitempty"`
	// CPU, MemGiB and DiskGiB are each the axis's minimum in the flat
	// form; they equal Bounds()' minima, and the grant may exceed them
	// up to each bound's maximum.
	CPU     float64 `json:"cpu"`
	MemGiB  float64 `json:"mem_gib"`
	DiskGiB float64 `json:"disk_gib"`
	// Bounds are the axes as bounds; nil when every axis is flat, which
	// is the form a requirement built before bounds existed has.
	Bounds *Axes `json:"bounds,omitempty"`
}

// WithBounds returns r with its resource axes set to axes, keeping its
// capabilities and predicates. A bound that is no bound is refused, and
// r is returned unchanged. When every axis is flat (min == max), Bounds
// stays nil so requirements without ranged axes keep their protocol 1
// form.
func (r Requires) WithBounds(axes Axes) (Requires, error) {
	for _, v := range []Bound{axes.CPU, axes.MemGiB, axes.DiskGiB} {
		if err := v.Err(); err != nil {
			return r, err
		}
	}
	r.CPU, r.MemGiB, r.DiskGiB = axes.CPU.Min, axes.MemGiB.Min, axes.DiskGiB.Min
	if axes.CPU.Flat() && axes.MemGiB.Flat() && axes.DiskGiB.Flat() {
		r.Bounds = nil
	} else {
		r.Bounds = &axes
	}
	return r, nil
}

func (r Requires) needsNested() bool {
	if slices.Contains(r.Capabilities, "nested") {
		return true
	}
	if slices.ContainsFunc(r.Capabilities, func(c string) bool { return strings.TrimSpace(c) == "nested:true" }) {
		return true
	}
	return r.Predicates != nil && r.Predicates.Nested != nil && *r.Predicates.Nested
}

func (r Requires) needsGPU() bool {
	if slices.ContainsFunc(r.Capabilities, func(c string) bool {
		kind, value, hasColon := strings.Cut(c, ":")
		if !hasColon {
			return kind == "gpu"
		}
		if kind == "gpu" {
			return !strings.EqualFold(strings.TrimSpace(value), "false")
		}
		return kind == "gpu_vram_gib" || kind == "gpu_arch" || kind == "gpu_model"
	}) {
		return true
	}
	if r.Predicates == nil {
		return false
	}
	p := r.Predicates
	return (p.GPU != nil && *p.GPU) || p.GPUModel != "" || (p.GPUVRAMGiB != nil && *p.GPUVRAMGiB > 0) || p.GPUArch != ""
}

func (r Requires) needsKVM() bool {
	return slices.Contains(r.Capabilities, "kvm")
}

const (
	scarceNested uint8 = 1 << iota
	scarceGPU
	scarceKVM
)

// scarceMask returns the bitmask of scarce capabilities (nested, GPU,
// KVM) required by r.
func (r Requires) scarceMask() uint8 {
	var m uint8
	if r.needsNested() {
		m |= scarceNested
	}
	if r.needsGPU() {
		m |= scarceGPU
	}
	if r.needsKVM() {
		m |= scarceKVM
	}
	return m
}

// Scarce reports whether r requires at least one scarce capability
// (nested virtualization, GPU, or KVM).
func (r Requires) Scarce() bool {
	return r.scarceMask() != 0
}

func (r Requires) requiresCapability(c string) bool {
	if slices.ContainsFunc(r.Capabilities, func(k string) bool {
		if k == c {
			return true
		}
		kind, value, hasColon := strings.Cut(k, ":")
		if !hasColon {
			return false
		}
		return kind == c && strings.TrimSpace(value) != "" && !strings.EqualFold(strings.TrimSpace(value), "false")
	}) {
		return true
	}
	switch c {
	case "nested":
		return r.needsNested()
	case "gpu":
		return r.needsGPU()
	}
	if r.Predicates == nil {
		return false
	}
	p := r.Predicates
	return (p.OS != "" && c == p.OS) || (p.Arch != "" && c == p.Arch)
}

// Issue names the issue a job runs.
type Issue struct {
	ID         string `json:"id"`
	Identifier string `json:"identifier"`
	Title      string `json:"title"`
}

// Run is the run descriptor a worker receives with an offer: what to
// start, never a credential. A credential the agent needs appears in
// Env only as a placeholder the egress proxy replaces; a flow's token
// travels apart, in [Offer.Flows].
type Run struct {
	Backend        string            `json:"backend"`
	Image          string            `json:"image"`
	Command        string            `json:"command"`
	Args           []string          `json:"args"`
	Env            map[string]string `json:"env"`
	StallTimeoutMS int               `json:"stall_timeout_ms"`
	// SeedPath is where the workspace seed is fetched, a path on the
	// bundles flow.
	SeedPath    string          `json:"seed_path"`
	Credentials []RunCredential `json:"credentials"`
	// Egress is what the job's machine may reach. A worker runs no job
	// whose offer lacks it.
	Egress Egress `json:"egress"`
	// Forge is the job's GitHub access. It holds no token.
	Forge Forge `json:"forge"`
}

// Forge is the GitHub access of a job: what its repository's
// declaration grants, read at the tip of the repository's base branch
// and within the workflow's forge ceiling, grouped by owner, since a
// token reaches one owner only. It names repositories and permissions,
// never a token.
type Forge struct {
	Source ForgeSource        `json:"source"`
	Owners []forge.OwnerGrant `json:"owners"`
}

// ForgeSource names where the declaration was read: the repository's
// name, its base branch, the commit read and the file. Declared is false
// when the commit holds no file, and the job has the default access, a
// read of its own repository. Empty for a job with no repository.
type ForgeSource struct {
	Repository string `json:"repository"`
	Branch     string `json:"branch"`
	Commit     string `json:"commit"`
	File       string `json:"file"`
	Declared   bool   `json:"declared"`
}

// Egress is the egress policy of a job: the policy of its agent harness,
// the workflow's, and of its repository, read at the tip of the
// repository's base branch, with the hosts of the workflow's credential
// bindings. It holds no credential.
type Egress struct {
	Source          EgressSource  `json:"source"`
	Harness         egress.Policy `json:"harness"`
	Repository      egress.Policy `json:"repository"`
	CredentialHosts []string      `json:"credential_hosts"`
}

// EgressSource names where the repository policy was read: the
// repository's name, its base branch, the commit read and the file.
// Empty for a job with no repository.
type EgressSource struct {
	Repository string `json:"repository"`
	Branch     string `json:"branch"`
	Commit     string `json:"commit"`
	File       string `json:"file"`
}

// RunCredential tells the worker which variable stands for a
// credential, the placeholder it holds, and the hosts the egress proxy
// replaces it on. It never holds the value.
type RunCredential struct {
	Name        string   `json:"name"`
	Env         string   `json:"env"`
	Placeholder string   `json:"placeholder"`
	Hosts       []string `json:"hosts"`
	Header      string   `json:"header,omitempty"`
}

// SeedPath returns the path, on the bundles flow, of the workspace seed
// of a job's attempt.
func SeedPath(jobID string, attempt int) string {
	return "/jobs/" + url.PathEscape(jobID) + "/attempts/" + strconv.Itoa(attempt) + "/seed"
}

// JobKindCheck is the kind of a job that runs one check a session could
// not run itself: the worker runs the run descriptor's command in the
// job's machine, with no agent, no seed and no flows, and reports
// whether it exited zero.
const JobKindCheck = "check"

// Job is one attempt of a run handed to the matcher by the remote
// environment kind. Its ID is the issue identifier, or for a check job
// the check's own ID.
type Job struct {
	ID      string `json:"id"`
	Attempt int    `json:"attempt"`
	// WorkstreamID optionally binds the job to a parent workstream for
	// proxy quota accounting; empty defaults to ID at introspection time.
	WorkstreamID string `json:"-"`
	// Kind is empty for an agent run and [JobKindCheck] for a check.
	Kind string `json:"kind,omitempty"`
	// Priority is the plan priority; lower runs first and nil runs
	// after every set priority.
	Priority *int     `json:"priority"`
	Issue    Issue    `json:"issue"`
	Requires Requires `json:"requires"`
	// Flows maps each data-plane flow to its URL; the offer adds the
	// flow's token.
	Flows    map[string]string `json:"-"`
	Run      Run               `json:"-"`
	QueuedAt time.Time         `json:"-"`
}

// Lease is the right of one worker to run one job until Expires.
type Lease struct {
	JobID    string    `json:"job"`
	WorkerID string    `json:"worker"`
	Expires  time.Time `json:"expires"`
}

// Expiry is a lease as the worker sees it: when it ends unless renewed.
type Expiry struct {
	Expires time.Time `json:"expires"`
}

// FlowAccess is where a run reaches a flow and the token that admits it.
type FlowAccess struct {
	URL   string `json:"url"`
	Token string `json:"token"`
}

// Offer is what a poll hands a worker.
type Offer struct {
	Job   Job                   `json:"job"`
	Lease Expiry                `json:"lease"`
	Run   Run                   `json:"run"`
	Flows map[string]FlowAccess `json:"flows"`
}

// Tokens issues the flow tokens of an attempt; it is the one place they
// come from. The matcher calls Mint once when it grants the attempt's
// lease, for a token per flow of the job, and Void as soon as the
// attempt ends, by report, lease expiry or cancel, after which those
// tokens must be refused. Implementations must be safe for concurrent
// use; the matcher calls them under its lock.
type Tokens interface {
	Mint(job Job) (map[string]string, error)
	Void(jobID string)
}

// NoTokens is the issuer used when job tokens are off: every token is
// empty.
type NoTokens struct{}

// Mint implements [Tokens] with no tokens.
func (NoTokens) Mint(Job) (map[string]string, error) { return nil, nil }

// Void implements [Tokens].
func (NoTokens) Void(string) {}

// Machine is the state of a job's machine when the worker reports.
type Machine string

// Machine states a report names.
const (
	MachineRunning Machine = "running"
	MachineStopped Machine = "stopped"
	MachineDeleted Machine = "deleted"
)

// Outcome is how a job's attempt ended.
type Outcome struct {
	// Succeeded is the worker's report of success.
	Succeeded bool
	// Reason is the worker's free-text reason, or why Sortie ended it.
	Reason string
	// Machine is the state the worker left the job's machine in.
	Machine Machine
	// Expired reports that the lease expired before a report.
	Expired bool
	// Cancelled reports that Sortie withdrew the job.
	Cancelled bool
	// Allocated is what the placement granted the job on each axis; nil
	// when Sortie ended the attempt without a report.
	Allocated *Grant
	// Peak is what the job's machine used at its height, as the worker
	// measured it; nil when the worker does not say.
	Peak *Peak
	// Yielded reports that the worker gave the job up under pressure
	// instead of finishing it, to run it again elsewhere.
	Yielded bool
	// YieldReason is why the worker yielded, such as "psi_mem".
	YieldReason string
	// ResumeSnapshotRef names the snapshot a yielded job resumes from on
	// its next host: the handoff metadata a requeue carries across hosts.
	ResumeSnapshotRef string
}

// Peak is what a job's machine used at its height.
type Peak struct {
	CPUPeak     float64 `json:"cpu_peak"`
	MemPeakGiB  float64 `json:"mem_peak_gib"`
	DiskPeakGiB float64 `json:"disk_peak_gib"`
}

// String names what g granted, for a log line.
func (g *Grant) String() string {
	if g == nil {
		return "none"
	}
	return fmt.Sprintf("%g CPUs, %g GiB memory, %g GiB disk", g.CPU, g.MemGiB, g.DiskGiB)
}

// peakAttrs returns the report's telemetry as slog attributes for its
// structured log line: what the job was granted, what its machine peaked
// at, and, for a job that yielded, why and from which snapshot it
// resumes.
func (out Outcome) peakAttrs() []slog.Attr {
	attrs := []slog.Attr{}
	if p := out.Peak; p != nil {
		attrs = append(attrs, slog.Float64("peak_cpu", p.CPUPeak), slog.Float64("peak_mem_gib", p.MemPeakGiB),
			slog.Float64("peak_disk_gib", p.DiskPeakGiB))
	}
	if out.Yielded {
		attrs = append(attrs, slog.Bool("yielded", true), slog.String("yield_reason", out.YieldReason),
			slog.String("resume_snapshot_ref", out.ResumeSnapshotRef))
	}
	return attrs
}

type waitingRefusal struct {
	Worker           string  `json:"worker"`
	PressureGateOpen bool    `json:"pressure_gate_open"`
	PSICPU           float64 `json:"psi_cpu,omitempty"`
	PSIMem           float64 `json:"psi_mem,omitempty"`
	PSIIO            float64 `json:"psi_io,omitempty"`
	PSI              float64 `json:"psi,omitempty"`
	PressureLevel    string  `json:"pressure_level,omitempty"`
	DeferralReason   string  `json:"deferral_reason,omitempty"`
	GPU              string  `json:"gpu,omitempty"`
}

func newWaitingRefusal(id string, d Declaration) waitingRefusal {
	r := waitingRefusal{
		Worker:           id,
		PressureGateOpen: d.open(),
		PressureLevel:    d.PressureLevel,
		DeferralReason:   d.DeferralReason,
		GPU:              d.GPU,
	}
	if d.Pressure != nil {
		r.PSICPU = d.Pressure.CPU
		r.PSIMem = d.Pressure.Mem
		r.PSIIO = d.Pressure.IO
		r.PSI = d.Pressure.Score()
	}
	return r
}

// Leaser is the lease rule: who holds a job and until when. Only one
// worker holds a job at a time. Implementations must be safe for
// concurrent use.
type Leaser interface {
	// Acquire grants jobID to workerID, or returns [ErrLeaseHeld] while
	// an unexpired lease on it exists.
	Acquire(jobID, workerID string, now time.Time) (Lease, error)
	// Renew extends the lease, or returns [ErrLeaseLost].
	Renew(jobID, workerID string, now time.Time) (Lease, error)
	// Release drops the lease.
	Release(jobID, workerID string) error
	// Expired removes and returns the leases that ended before now.
	Expired(now time.Time) []Lease
	// Leases returns the current leases ordered by job.
	Leases() []Lease
	// TTL is how long a lease lasts without renewal.
	TTL() time.Duration
}

// TTLLeaser is the fixed-duration rule: a lease lasts TTL from its
// grant or last renewal, and a missed renewal ends it.
type TTLLeaser struct {
	mu     sync.Mutex
	ttl    time.Duration
	leases map[string]Lease
}

// NewTTLLeaser returns a leaser whose leases last ttl.
func NewTTLLeaser(ttl time.Duration) *TTLLeaser {
	return &TTLLeaser{ttl: ttl, leases: map[string]Lease{}}
}

// SetTTL changes the duration of leases granted or renewed from now on.
func (l *TTLLeaser) SetTTL(ttl time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ttl = ttl
}

// TTL implements [Leaser].
func (l *TTLLeaser) TTL() time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ttl
}

// Acquire implements [Leaser].
func (l *TTLLeaser) Acquire(jobID, workerID string, now time.Time) (Lease, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if cur, ok := l.leases[jobID]; ok && now.Before(cur.Expires) {
		return Lease{}, ErrLeaseHeld
	}
	ls := Lease{JobID: jobID, WorkerID: workerID, Expires: now.Add(l.ttl)}
	l.leases[jobID] = ls
	return ls, nil
}

// Renew implements [Leaser].
func (l *TTLLeaser) Renew(jobID, workerID string, now time.Time) (Lease, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	cur, ok := l.leases[jobID]
	if !ok || cur.WorkerID != workerID || !now.Before(cur.Expires) {
		return Lease{}, ErrLeaseLost
	}
	cur.Expires = now.Add(l.ttl)
	l.leases[jobID] = cur
	return cur, nil
}

// Release implements [Leaser].
func (l *TTLLeaser) Release(jobID, workerID string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	cur, ok := l.leases[jobID]
	if !ok || cur.WorkerID != workerID {
		return ErrUnknownLease
	}
	delete(l.leases, jobID)
	return nil
}

// Expired implements [Leaser].
func (l *TTLLeaser) Expired(now time.Time) []Lease {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []Lease
	for id, ls := range l.leases {
		if !now.Before(ls.Expires) {
			out = append(out, ls)
			delete(l.leases, id)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].JobID < out[j].JobID })
	return out
}

// Leases implements [Leaser].
func (l *TTLLeaser) Leases() []Lease {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]Lease, 0, len(l.leases))
	for _, ls := range l.leases {
		out = append(out, ls)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].JobID < out[j].JobID })
	return out
}

// LeaseView is a live lease as the state API shows it.
type LeaseView struct {
	Job     string    `json:"job"`
	Attempt int       `json:"attempt"`
	Worker  string    `json:"worker"`
	Expires time.Time `json:"expires"`
	Step
}

// Queued is a job waiting for a worker and why it waits.
type Queued struct {
	Job      Job       `json:"job"`
	QueuedAt time.Time `json:"queued_at"`
	Waiting  []string  `json:"waiting"`
}

// State is a snapshot of workers, queued jobs and leases. It holds no
// token.
type State struct {
	Workers []Worker    `json:"workers"`
	Queue   []Queued    `json:"queue"`
	Leases  []LeaseView `json:"leases"`
	// RefusedWorkers lists the workers whose last check-in was refused
	// for its deployment environment.
	RefusedWorkers []RefusedWorker `json:"refused_workers"`
}

// Matcher holds queued jobs and hands each to a worker that polls and
// can run it.
type Matcher struct {
	leaser Leaser
	now    func() time.Time
	tokens Tokens

	mu      sync.Mutex
	workers map[string]*Worker
	pending []Job
	leased  map[string]Job
	ends    map[string]chan Outcome
	// granted holds, per submitted job until it ends, the channel its
	// worker's ID arrives on when it is leased.
	granted map[string]chan string
	// charged holds, per leased job until it ends, what the worker that
	// took it was charged on its resource axes, so a stopped or deleted
	// machine hands back its grant rather than the requirement's minimum.
	charged map[string]*chargedGrant
	// handoff holds, per job that ended, the metadata its last attempt
	// left for the job's next host.
	handoff map[string]Handoff
	// steps holds the step each leased job last reported.
	steps map[string]Step
	// gone holds, per job, its last attempt a worker held that ended,
	// and why.
	endedJobs map[string]endedAttempt
	// recovering reports that the runs a previous process left with
	// workers are not all adopted yet.
	recovering bool
	// onResume records each job whose attempt a worker resumed.
	onResume func(jobID string) error
	// deployEnv is the deployment environment a worker must declare to
	// check in; empty admits any.
	deployEnv string
	// refused holds, by worker ID, each worker whose last check-in was
	// refused for its deployment environment.
	refused map[string]RefusedWorker
	// onRefuse is told of each worker newly refused.
	onRefuse func(RefusedWorker)
}

// endedAttempt is an attempt that ended and why.
type endedAttempt struct {
	attempt int
	reason  string
}

// chargedGrant is what a worker was charged for a leased job: the
// placement's grant and the worker that took it.
type chargedGrant struct {
	Grant
	Worker string
}

// Handoff is what an attempt that ended leaves the job's next host: the
// grant it ran under, the peak it reached, and, for a job its worker
// yielded under pressure, why and the snapshot it resumes from. A
// requeue reads it so the next attempt starts from where this one was
// without crowding out the host it lands on.
type Handoff struct {
	Job     string `json:"job"`
	Attempt int    `json:"attempt"`
	// Allocated is the grant the placement charged for the attempt.
	Allocated Grant `json:"allocated"`
	// Peak is what the attempt's machine used at its height; nil when
	// the worker did not say.
	Peak *Peak `json:"peak,omitempty"`
	// Yielded reports that the worker gave the attempt up under
	// pressure rather than finishing it.
	Yielded bool `json:"yielded"`
	// YieldReason is why it did, such as "psi_mem".
	YieldReason string `json:"yield_reason,omitempty"`
	// ResumeSnapshotRef is the snapshot the next attempt resumes from.
	ResumeSnapshotRef string `json:"resume_snapshot_ref,omitempty"`
	// At is when the attempt ended.
	At time.Time `json:"at"`
}

// Handoff returns what jobID's last ended attempt left for its next host,
// and whether it ended at all.
func (m *Matcher) Handoff(jobID string) (Handoff, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	h, ok := m.handoff[jobID]
	return h, ok
}

// NewMatcher returns a matcher using leaser, clock now and token issuer
// tokens; a nil tokens selects [NoTokens].
func NewMatcher(leaser Leaser, now func() time.Time, tokens Tokens) *Matcher {
	if tokens == nil {
		tokens = NoTokens{}
	}
	return &Matcher{leaser: leaser, now: now, tokens: tokens,
		workers: map[string]*Worker{}, leased: map[string]Job{}, ends: map[string]chan Outcome{},
		granted: map[string]chan string{}, steps: map[string]Step{}, endedJobs: map[string]endedAttempt{},
		charged: map[string]*chargedGrant{}, handoff: map[string]Handoff{}, refused: map[string]RefusedWorker{}}
}

// Recovering marks the matcher as restarted: until [Matcher.Recovered],
// a heartbeat or report for a job it does not know returns
// [ErrRecovering], since the job may yet be adopted.
func (m *Matcher) Recovering() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recovering = true
}

// Recovered marks the adoption of the restored runs done: from now on a
// job the matcher does not know is gone.
func (m *Matcher) Recovered() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recovering = false
}

// Timings returns how often a worker should check in and renew, and how
// long a lease lasts without renewal. The heartbeat is a third of the
// lease, so two may be lost before it expires.
func (m *Matcher) Timings() (heartbeat, lease time.Duration) {
	lease = m.leaser.TTL()
	return lease / 3, lease
}

// gone reports whether w last checked in more than [GoneHeartbeats]
// heartbeat intervals ago.
func (m *Matcher) gone(w *Worker) bool {
	heartbeat, _ := m.Timings()
	return m.now().Sub(w.LastCheckIn) > GoneHeartbeats*heartbeat
}

// workersLocked returns a copy of each worker ordered by ID, with Gone
// set as of now.
func (m *Matcher) workersLocked() []Worker {
	out := make([]Worker, 0, len(m.workers))
	for _, w := range m.workers {
		c := *w
		c.Gone = m.gone(w)
		c.Pressure = w.pressureView()
		c.Runs = m.runTelemetry(w)
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Submit queues a job and returns the channel its outcome arrives on,
// once.
func (m *Matcher) Submit(j Job) <-chan Outcome {
	m.mu.Lock()
	defer m.mu.Unlock()
	if j.QueuedAt.IsZero() {
		j.QueuedAt = m.now()
	}
	ch := make(chan Outcome, 1)
	m.ends[j.ID] = ch
	m.granted[j.ID] = make(chan string, 1)
	m.pending = append(m.pending, j)
	sort.SliceStable(m.pending, func(a, b int) bool { return before(m.pending[a], m.pending[b]) })
	return ch
}

// Granted returns the channel the ID of the worker that leases the
// submitted job arrives on, once; nil for a job not submitted or already
// ended. A call after the grant still returns it, with the ID waiting, so
// a poll between Submit and Granted loses nothing.
func (m *Matcher) Granted(jobID string) <-chan string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.granted[jobID]
}

// Adopt holds j as leased by workerID from now on, as if a poll had
// granted it, and returns the channel its outcome arrives on, once. A
// process that restarts adopts each job a worker still runs for it: the
// lease lasts its TTL, so the worker's next heartbeat keeps it and a
// worker that is gone lets it expire. It returns [ErrLeaseHeld] while
// another lease on j exists.
func (m *Matcher) Adopt(j Job, workerID string) (<-chan Outcome, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.leaser.Acquire(j.ID, workerID, m.now()); err != nil {
		return nil, err
	}
	m.leased[j.ID] = j
	m.charged[j.ID] = &chargedGrant{Grant: Grant{CPU: j.Requires.CPU, MemGiB: j.Requires.MemGiB, DiskGiB: j.Requires.DiskGiB}, Worker: workerID}
	delete(m.steps, j.ID)
	ch := make(chan Outcome, 1)
	m.ends[j.ID] = ch
	return ch, nil
}

// before orders jobs by priority, a set priority ahead of none, then
// by age.
func before(a, b Job) bool {
	switch {
	case a.Priority != nil && b.Priority == nil:
		return true
	case a.Priority == nil && b.Priority != nil:
		return false
	case a.Priority != nil && *a.Priority != *b.Priority:
		return *a.Priority < *b.Priority
	}
	return a.QueuedAt.Before(b.QueuedAt)
}

// CheckIn records a worker's declaration, which replaces the previous
// one and what the matcher counted since: a worker declares what it has
// free after every machine it holds, the ones of jobs taken here
// included. A declaration of another deployment environment is refused
// as [Matcher.Admit] refuses it, and the state lists the refusal.
func (m *Matcher) CheckIn(id string, d Declaration) {
	_ = m.Admit(id, d)
}

func (m *Matcher) checkInLocked(id string, d Declaration) {
	m.workers[id] = &Worker{ID: id, Declaration: d, LastCheckIn: m.now(), Available: Capacity{
		RunSlots: d.RunSlots - d.Running, CPU: d.Free.CPU, MemGiB: d.Free.MemGiB, DiskGiB: d.Free.DiskGiB}}
}

// take charges a worker for a job's machine, running, as g takes.
func (w *Worker) take(g Grant) {
	w.Available.RunSlots--
	w.Available.CPU -= g.CPU
	w.Available.MemGiB -= g.MemGiB
	w.Available.DiskGiB -= g.DiskGiB
}

// release returns what a job's machine in state machine no longer
// holds: a stopped machine keeps its disk, a deleted one nothing, and a
// running one everything.
func (w *Worker) release(g Grant, machine Machine) {
	if machine == MachineRunning {
		return
	}
	w.Available.RunSlots++
	w.Available.CPU += g.CPU
	w.Available.MemGiB += g.MemGiB
	if machine == MachineDeleted {
		w.Available.DiskGiB += g.DiskGiB
	}
}

// misfits reports what the hard-filter pass refuses a job for on w; none
// means the worker is eligible. The hard filters apply in order: a gone
// worker, a capability or predicate the job requires and the worker
// lacks, a closed pressure gate, a free run slot, and each resource axis
// checked independently against its minimum. A worker's free resources
// never outweigh a capability it lacks.
func misfits(w *Worker, j Job) []string {
	capability, gate, slots, axes := misfitKinds(w, j)
	return slices.Concat(capability, gate, slots, axes)
}

// misfitKinds is [misfits] by kind, so a log can count each typed reason
// on its own: the capabilities the worker lacks, its closed gate, its
// used run slots, and each resource axis under its minimum.
func misfitKinds(w *Worker, j Job) (capability, gate, slots, axes []string) {
	if w.Gone {
		return []string{"no check-in since " + w.LastCheckIn.UTC().Format(time.RFC3339)}, nil, nil, nil
	}
	capability = lacksRequires(w.Declaration, j.Requires)
	if !w.Declaration.open() {
		reason := "pressure_gate_closed"
		if w.Declaration.DeferralReason != "" {
			reason += " (" + w.Declaration.DeferralReason + ")"
		}
		gate = []string{"deferring work: " + reason}
	}
	if w.Available.RunSlots < 1 {
		slots = []string{fmt.Sprintf("all %d run slots in use", w.Declaration.RunSlots)}
	}
	a, b := w.Available, j.Requires.bounds()
	if !b.CPU.Valid() || !b.MemGiB.Valid() || !b.DiskGiB.Valid() {
		axes = append(axes, "invalid resource bounds")
		return capability, gate, slots, axes
	}
	if a.CPU < b.CPU.Min {
		axes = append(axes, fmt.Sprintf("%g of %g CPUs free", hundredths(a.CPU), b.CPU.Min))
	}
	if a.MemGiB < b.MemGiB.Min {
		axes = append(axes, fmt.Sprintf("%g of %g GiB memory free", hundredths(a.MemGiB), b.MemGiB.Min))
	}
	if a.DiskGiB < b.DiskGiB.Min {
		axes = append(axes, fmt.Sprintf("%g of %g GiB disk free", hundredths(a.DiskGiB), b.DiskGiB.Min))
	}
	return capability, gate, slots, axes
}

// hundredths rounds what is free to hundredths, as a worker declares it:
// charging jobs against it leaves float noise (11.430000000000007).
func hundredths(x float64) float64 { return math.Round(x*100) / 100 }

// capable reports whether w is not gone, satisfies every capability and
// predicate j requires, and has an open pressure gate, whatever it has
// free. Placement counts eligible workers by this hard-filter check so
// jobs fewer workers can run are placed first.
func capable(w *Worker, j Job) bool {
	return !w.Gone && w.Declaration.open() && len(lacksRequires(w.Declaration, j.Requires)) == 0
}

// lacks returns why d does not offer each capability of caps, in order;
// none means it offers them all.
func lacks(d Declaration, caps []string) []string {
	var out []string
	for _, c := range caps {
		if d.satisfies(c) {
			continue
		}
		switch {
		case c == "nested":
			out = append(out, "no nested virtualization")
		case c == "kvm":
			out = append(out, "no KVM")
		case c == "gpu":
			out = append(out, "no GPU")
		case strings.HasPrefix(c, "gpu_vram_gib:"):
			out = append(out, "no GPU of "+strings.TrimPrefix(c, "gpu_vram_gib:")+" GiB VRAM")
		case strings.HasPrefix(c, "gpu_arch:"):
			out = append(out, "no GPU of architecture "+strings.TrimPrefix(c, "gpu_arch:"))
		default:
			out = append(out, "lacks capability "+c)
		}
	}
	return out
}

// lacksRequires reports why d fails any legacy capability or structured
// predicate in r; none means d satisfies all capability predicates.
func lacksRequires(d Declaration, r Requires) []string {
	out := lacks(d, r.Capabilities)
	p := r.Predicates
	if p == nil {
		return out
	}
	appendUnique := func(msg string) {
		if !slices.Contains(out, msg) {
			out = append(out, msg)
		}
	}
	if p.Nested != nil {
		if *p.Nested && !d.Nested {
			appendUnique("no nested virtualization")
		} else if !*p.Nested && d.Nested {
			appendUnique("nested virtualization not allowed")
		}
	}
	if p.GPU != nil {
		if *p.GPU && d.GPU == "" {
			appendUnique("no GPU")
		} else if !*p.GPU && d.GPU != "" {
			appendUnique("GPU present when none allowed")
		}
	}
	if p.GPUModel != "" {
		if d.GPU == "" {
			appendUnique("no GPU")
		} else if d.GPU != p.GPUModel {
			appendUnique("lacks GPU " + p.GPUModel)
		}
	}
	if p.GPUVRAMGiB != nil && *p.GPUVRAMGiB > 0 {
		if d.GPU == "" {
			appendUnique("no GPU")
		} else if !d.HasVRAM(*p.GPUVRAMGiB) {
			appendUnique(fmt.Sprintf("%g of %g GiB GPU VRAM available", hundredths(d.GPUVRAMGiB), *p.GPUVRAMGiB))
		}
	}
	if p.GPUArch != "" {
		if d.GPU == "" {
			appendUnique("no GPU")
		} else if d.GPUArch != p.GPUArch {
			appendUnique("lacks GPU arch " + p.GPUArch)
		}
	}
	if p.OS != "" && d.OS != p.OS {
		appendUnique("lacks OS " + p.OS)
	}
	if p.Arch != "" && d.Arch != p.Arch {
		appendUnique("lacks arch " + p.Arch)
	}
	if p.DeployEnv != "" && d.DeployEnv != p.DeployEnv {
		if d.DeployEnv == "" {
			appendUnique("no deploy_env " + p.DeployEnv)
		} else {
			appendUnique(fmt.Sprintf("deploy_env %s != %s", d.DeployEnv, p.DeployEnv))
		}
	}
	return out
}

// placeWithGrants decides which of workers takes each of jobs now, charging
// each worker what its grant takes, and returns the placement evaluation
// order, the index of its worker per job (-1 for a job that waits), per-job
// granted resources (zero for a job that waits), and per-worker
// scarce-capability drain masks for unplaceable scarce jobs.
//
// Placement runs in two deterministic passes. The hard-filter pass
// eliminates any worker that is gone, lacks a required capability or
// predicate, has a closed pressure gate, lacks a free run slot, or has
// less headroom than the job's minimum on any independent resource axis.
// Jobs fewer workers are capable of are placed first, then in queue
// order, so a job only a scarce worker can run never waits behind jobs
// another worker can run.
//
// The scoring pass ranks eligible workers by unused scarce-capability
// penalty (preserving nested, GPU, and KVM workstations for jobs that
// need them), then fewest spare capabilities the job does not need,
// then lowest live PSI pressure, then the polling worker, then
// lexicographical worker ID.
func placeWithGrants(workers []Worker, jobs []Job, poller string) (order, where []int, grants []Grant, draining []uint8) {
	capableOf := make([]int, len(jobs))
	order = make([]int, len(jobs))
	for k, j := range jobs {
		order[k] = k
		for i := range workers {
			if capable(&workers[i], j) {
				capableOf[k]++
			}
		}
	}
	sort.SliceStable(order, func(a, b int) bool { return capableOf[order[a]] < capableOf[order[b]] })
	where = make([]int, len(jobs))
	grants = make([]Grant, len(jobs))
	// draining tracks scarce capabilities for which each worker is reserved
	// to drain after an unplaceable scarce job earlier in order, so jobs
	// lacking those capabilities do not perpetually steal its headroom.
	draining = make([]uint8, len(workers))
	for _, k := range order {
		reqMask := jobs[k].Requires.scarceMask()
		best, bestScore := -1, candidate{}
		for i := range workers {
			if draining[i]&^reqMask != 0 {
				continue
			}
			if len(misfits(&workers[i], jobs[k])) > 0 {
				continue
			}
			s := score(&workers[i], jobs[k])
			if best < 0 || s.better(bestScore, workers[i].ID == poller, workers[best].ID == poller, workers[i].ID, workers[best].ID) {
				best, bestScore = i, s
			}
		}
		where[k] = best
		if best >= 0 && best < len(workers) {
			g := jobs[k].Requires.bounds().grant(workers[best].Available)
			workers[best].take(g)
			grants[k] = g
		} else if reqMask != 0 && capableOf[k] > 0 {
			b := jobs[k].Requires.bounds()
			if b.CPU.Valid() && b.MemGiB.Valid() && b.DiskGiB.Valid() {
				for i := range workers {
					if capable(&workers[i], jobs[k]) {
						draining[i] |= reqMask
					}
				}
			}
		}
	}
	return order, where, grants, draining
}

// candidate is a worker's scoring vector for one job: lower is better on
// every member.
type candidate struct {
	scarce int
	spare  int
	psi    float64
}

// better reports whether c ranks ahead of b deterministically.
func (c candidate) better(b candidate, cPolls, bPolls bool, cID, bID string) bool {
	if c.scarce != b.scarce {
		return c.scarce < b.scarce
	}
	if c.spare != b.spare {
		return c.spare < b.spare
	}
	if c.psi != b.psi {
		return c.psi < b.psi
	}
	if cPolls != bPolls {
		return cPolls
	}
	return cID < bID
}

// score ranks w for j by unused scarce-capability penalty, spare
// capabilities, and live PSI pressure.
func score(w *Worker, j Job) candidate {
	return candidate{
		scarce: w.Declaration.unusedScarcity(j.Requires),
		spare:  w.Declaration.spare(j.Requires),
		psi:    w.Declaration.pressureScore(),
	}
}

// chargeGrantLocked records what worker w is charged for leased job id.
func (m *Matcher) chargeGrantLocked(w *Worker, id string, grant Grant) {
	m.charged[id] = &chargedGrant{Grant: grant, Worker: w.ID}
	w.take(grant)
}

// Poll offers the worker the first queued job that placement gives it,
// charging a run slot and the job's granted resources until its next
// check-in: a job another worker without a capability the job does not
// need can take now is left to that worker. It returns false when no
// job is the worker's, the worker is gone or its check-in was refused,
// and [ErrUnknownWorker] before the worker's first check-in.
func (m *Matcher) Poll(workerID string) (Offer, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	w, ok := m.workers[workerID]
	if !ok {
		if _, refused := m.refused[workerID]; refused {
			return Offer{}, false, nil
		}
		return Offer{}, false, ErrUnknownWorker
	}
	if m.gone(w) {
		return Offer{}, false, nil
	}
	workers := m.workersLocked()
	order, where, grants, _ := placeWithGrants(workers, m.pending, workerID)
	for _, i := range order {
		if where[i] < 0 || workers[where[i]].ID != workerID {
			continue
		}
		j := m.pending[i]
		ls, err := m.leaser.Acquire(j.ID, workerID, m.now())
		if err != nil {
			continue
		}
		toks, err := m.tokens.Mint(j)
		if err != nil {
			_ = m.leaser.Release(j.ID, workerID)
			m.tokens.Void(j.ID)
			return Offer{}, false, fmt.Errorf("worker: minting job tokens: %w", err)
		}
		m.pending = append(m.pending[:i:i], m.pending[i+1:]...)
		m.leased[j.ID] = j
		delete(m.steps, j.ID)
		if ch, ok := m.granted[j.ID]; ok {
			// Buffered for the one grant of the submission, which left
			// the queue above; endLocked drops the channel.
			ch <- workerID
		}
		m.chargeGrantLocked(w, j.ID, grants[i])
		flows := make(map[string]FlowAccess, len(j.Flows))
		for name, u := range j.Flows {
			flows[name] = FlowAccess{URL: u, Token: toks[name]}
		}
		return Offer{Job: j, Lease: Expiry{Expires: ls.Expires.UTC()}, Run: j.Run, Flows: flows}, true, nil
	}
	return Offer{}, false, nil
}

// Placeable reports whether a checked-in worker that is not gone could
// take a job that requires r now, placed with the queued jobs as a poll
// places them ([placeWithGrants]), and else why it waits, per worker. A job
// that waits here is better not submitted: no worker would take it.
//
// ahead is what jobs dispatched but not yet queued require: each is
// placed after the queued jobs, so a dispatch that sees one free slot
// sends one job to it, not one per issue it reads.
func (m *Matcher) Placeable(r Requires, ahead ...Requires) ([]string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	workers := m.workersLocked()
	jobs := slices.Clone(m.pending)
	for _, a := range ahead {
		jobs = append(jobs, Job{Requires: a})
	}
	probe := Job{Requires: r}
	jobs = append(jobs, probe)
	_, where, _, draining := placeWithGrants(workers, jobs, "")
	if where[len(jobs)-1] >= 0 {
		return nil, true
	}
	return waitingWithDraining(probe, workers, draining), false
}

// Capable reports whether a checked-in worker that is not gone declares
// every capability in caps, whatever it has free now. A job that no
// such worker exists for would wait for a worker that may never come.
func (m *Matcher) Capable(caps []string) bool {
	return m.CapableRequires(Requires{Capabilities: caps})
}

// CapableRequires reports whether a checked-in worker that is not gone
// satisfies every capability and structured predicate in r, whatever it
// has free now.
func (m *Matcher) CapableRequires(r Requires) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, w := range m.workersLocked() {
		if !w.Gone && w.Declaration.Satisfies(r) {
			return true
		}
	}
	return false
}

// Queued reports whether jobID waits in the queue: submitted, and no
// worker leased it yet.
func (m *Matcher) Queued(jobID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.ContainsFunc(m.pending, func(j Job) bool { return j.ID == jobID })
}

// Holds reports whether jobID is queued or leased.
func (m *Matcher) Holds(jobID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, leased := m.leased[jobID]
	return leased || slices.ContainsFunc(m.pending, func(j Job) bool { return j.ID == jobID })
}

// held returns the leased job when workerID holds a live lease on
// jobID's attempt. It returns [ErrLeaseLost] while that attempt is
// leased but not to workerID, or under a lease not yet swept, and else
// what [Matcher.goneLocked] does.
func (m *Matcher) held(workerID, jobID string, attempt int) (Job, error) {
	j, ok := m.leased[jobID]
	if !ok || j.Attempt != attempt {
		return Job{}, m.goneLocked(jobID, attempt)
	}
	for _, ls := range m.leaser.Leases() {
		if ls.JobID == jobID && ls.WorkerID == workerID && m.now().Before(ls.Expires) {
			return j, nil
		}
	}
	return Job{}, ErrLeaseLost
}

// goneLocked returns why no worker holds jobID's attempt: a
// [GoneError], or [ErrRecovering] for a job the matcher does not know
// before [Matcher.Recovered].
func (m *Matcher) goneLocked(jobID string, attempt int) error {
	if e, ok := m.endedJobs[jobID]; ok && e.attempt == attempt {
		return &GoneError{Reason: e.reason}
	}
	_, leased := m.leased[jobID]
	_, ended := m.endedJobs[jobID]
	known := leased || ended || slices.ContainsFunc(m.pending, func(j Job) bool { return j.ID == jobID })
	if m.recovering && !known {
		return ErrRecovering
	}
	return &GoneError{Reason: fmt.Sprintf("Sortie holds no attempt %d of job %s", attempt, jobID)}
}

// Heartbeat renews the caller's lease on the job's attempt, or returns
// [ErrLeaseLost] when the attempt is held otherwise and [ErrJobGone]
// when no worker holds it.
func (m *Matcher) Heartbeat(workerID, jobID string, attempt int) (Expiry, error) {
	return m.HeartbeatStep(workerID, jobID, attempt, Step{})
}

// HeartbeatStep renews the lease as [Matcher.Heartbeat] does and keeps
// the step the job reports; an empty step keeps the last one.
func (m *Matcher) HeartbeatStep(workerID, jobID string, attempt int, step Step) (Expiry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.held(workerID, jobID, attempt); err != nil {
		return Expiry{}, err
	}
	ls, err := m.leaser.Renew(jobID, workerID, m.now())
	if err != nil {
		return Expiry{}, err
	}
	if !step.empty() {
		m.steps[jobID] = step
	}
	return Expiry{Expires: ls.Expires.UTC()}, nil
}

// OnResume sets f to record, outside the matcher's lock, each job whose
// attempt a worker resumes with new tokens, before the worker gets them:
// an error refuses the resume, and the worker asks again.
func (m *Matcher) OnResume(f func(jobID string) error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onResume = f
}

// Resume hands the worker that holds a live lease on the job's attempt
// the attempt's offer again, with new flow tokens, as a worker that
// restarted and kept the job's machine needs it: the tokens it held
// ended with its process, and it never keeps one at rest. The earlier
// tokens of the attempt end. The lease is renewed. It returns the errors
// of [Matcher.Heartbeat] for an attempt the worker does not hold.
func (m *Matcher) Resume(workerID, jobID string, attempt int) (Offer, error) {
	m.mu.Lock()
	j, err := m.held(workerID, jobID, attempt)
	if err != nil {
		m.mu.Unlock()
		return Offer{}, err
	}
	ls, err := m.leaser.Renew(jobID, workerID, m.now())
	if err != nil {
		m.mu.Unlock()
		return Offer{}, err
	}
	toks, err := m.tokens.Mint(j)
	if err != nil {
		m.mu.Unlock()
		return Offer{}, fmt.Errorf("worker: minting job tokens: %w", err)
	}
	hook := m.onResume
	m.mu.Unlock()
	flows := make(map[string]FlowAccess, len(j.Flows))
	for name, u := range j.Flows {
		flows[name] = FlowAccess{URL: u, Token: toks[name]}
	}
	if hook != nil {
		if err := hook(jobID); err != nil {
			return Offer{}, err
		}
	}
	return Offer{Job: j, Lease: Expiry{Expires: ls.Expires.UTC()}, Run: j.Run, Flows: flows}, nil
}

// Report ends the job's attempt with the worker's outcome and releases
// its lease, or returns, changing nothing, the error of
// [Matcher.Heartbeat] when the caller holds no live lease on that
// attempt. The machine's state
// decides what returns to the worker's count until its next check-in.
func (m *Matcher) Report(workerID, jobID string, attempt int, out Outcome) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, err := m.held(workerID, jobID, attempt)
	if err != nil {
		return err
	}
	if err := m.leaser.Release(jobID, workerID); err != nil {
		return ErrLeaseLost
	}
	delete(m.leased, jobID)
	delete(m.steps, jobID)
	m.tokens.Void(jobID)
	if w := m.workers[workerID]; w != nil {
		w.release(m.chargedOf(jobID, j), out.Machine)
	}
	m.endedJobs[jobID] = endedAttempt{attempt: attempt, reason: fmt.Sprintf("worker %s reported attempt %d of job %s", workerID, attempt, jobID)}
	h := m.handoffOf(j, jobID, attempt, out)
	delete(m.charged, jobID)
	m.handoff[jobID] = h
	logReport(j, workerID, h, out)
	m.endLocked(jobID, out)
	return nil
}

// chargedOf returns what jobID's worker was charged, or the job's
// requirement's minimum where nothing recorded a grant.
func (m *Matcher) chargedOf(jobID string, j Job) Grant {
	if g, ok := m.charged[jobID]; ok {
		return g.Grant
	}
	return j.Requires.bounds().grant(Capacity{})
}

// handoffOf is what an attempt that ended leaves the job's next host.
// When the worker reports its actual allocated resources, prefer that over
// Sortie's initial placement estimate.
func (m *Matcher) handoffOf(j Job, jobID string, attempt int, out Outcome) Handoff {
	alloc := m.chargedOf(jobID, j)
	if out.Allocated != nil {
		alloc = *out.Allocated
	}
	return Handoff{Job: jobID, Attempt: attempt, Allocated: alloc, Peak: out.Peak,
		Yielded: out.Yielded, YieldReason: out.YieldReason, ResumeSnapshotRef: out.ResumeSnapshotRef, At: m.now().UTC()}
}

// logReport logs how a reported attempt ended with the bounds it asked
// for, what it was granted and what its machine peaked at, under the
// field names a log pipeline indexes, and a worker's yield with why and
// from which snapshot the job resumes.
func logReport(j Job, workerID string, h Handoff, out Outcome) {
	attrs := []slog.Attr{
		slog.String("job", j.ID), slog.Int("attempt", j.Attempt), slog.String("worker", workerID),
		slog.Bool("succeeded", out.Succeeded), slog.String("machine", string(out.Machine)),
	}
	if r := out.Reason; r != "" {
		attrs = append(attrs, slog.String("reason", r))
	}
	b := j.Requires.bounds()
	attrs = append(attrs, slog.Float64("requested_cpu_min", b.CPU.Min), slog.Float64("requested_cpu_max", b.CPU.Max),
		slog.Float64("requested_mem_gib_min", b.MemGiB.Min), slog.Float64("requested_mem_gib_max", b.MemGiB.Max),
		slog.Float64("requested_disk_gib_min", b.DiskGiB.Min), slog.Float64("requested_disk_gib_max", b.DiskGiB.Max))
	attrs = append(attrs, slog.Float64("allocated_cpu", h.Allocated.CPU), slog.Float64("allocated_mem_gib", h.Allocated.MemGiB),
		slog.Float64("allocated_disk_gib", h.Allocated.DiskGiB))
	attrs = append(attrs, out.peakAttrs()...)
	if out.Yielded {
		slog.LogAttrs(context.Background(), slog.LevelWarn, "worker yielded its job under pressure", attrs...)
		return
	}
	slog.LogAttrs(context.Background(), slog.LevelInfo, "worker reported its job", attrs...)
}

func (m *Matcher) endLocked(jobID string, out Outcome) {
	delete(m.granted, jobID)
	if ch, ok := m.ends[jobID]; ok {
		delete(m.ends, jobID)
		ch <- out
	}
}

// Cancel withdraws a job, queued or leased, and ends it as cancelled.
// A worker's later heartbeat or report for it returns [ErrJobGone], and
// the worker releases its machine.
func (m *Matcher) Cancel(jobID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pending = slices.DeleteFunc(m.pending, func(j Job) bool { return j.ID == jobID })
	if j, ok := m.leased[jobID]; ok {
		for _, ls := range m.leaser.Leases() {
			if ls.JobID != jobID {
				continue
			}
			_ = m.leaser.Release(jobID, ls.WorkerID)
			if w := m.workers[ls.WorkerID]; w != nil {
				w.release(m.chargedOf(jobID, j), MachineStopped)
			}
		}
		delete(m.leased, jobID)
		delete(m.steps, jobID)
		m.tokens.Void(jobID)
		m.endedJobs[jobID] = endedAttempt{attempt: j.Attempt, reason: fmt.Sprintf("Sortie withdrew attempt %d of job %s", j.Attempt, jobID)}
	}
	delete(m.charged, jobID)
	m.endLocked(jobID, Outcome{Cancelled: true, Reason: "job withdrawn"})
}

// ExpireLeases ends, as failed, the attempt of every job whose lease
// expired, and returns those jobs. The worker stops the machine when
// its next heartbeat is refused, so the machine counts as stopped.
func (m *Matcher) ExpireLeases() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var ids []string
	for _, ls := range m.leaser.Expired(m.now()) {
		j, ok := m.leased[ls.JobID]
		if !ok {
			continue
		}
		delete(m.leased, ls.JobID)
		delete(m.steps, ls.JobID)
		m.tokens.Void(ls.JobID)
		if w := m.workers[ls.WorkerID]; w != nil {
			w.release(m.chargedOf(ls.JobID, j), MachineStopped)
		}
		delete(m.charged, ls.JobID)
		reason := fmt.Sprintf("lease held by worker %s expired", ls.WorkerID)
		m.endedJobs[ls.JobID] = endedAttempt{attempt: j.Attempt, reason: fmt.Sprintf("the %s on attempt %d of job %s", reason, j.Attempt, ls.JobID)}
		m.endLocked(ls.JobID, Outcome{Expired: true, Machine: MachineStopped, Reason: reason})
		ids = append(ids, ls.JobID)
	}
	return ids
}

// Snapshot returns the state of workers, queued jobs and leases.
func (m *Matcher) Snapshot() State {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := State{Workers: m.workersLocked(), Queue: []Queued{}, Leases: []LeaseView{}, RefusedWorkers: m.refusedLocked()}
	for _, j := range m.pending {
		w, reasons := waitingReasons(j, s.Workers)
		s.Queue = append(s.Queue, Queued{Job: j, QueuedAt: j.QueuedAt, Waiting: w})
		if len(w) > 0 && !slices.Contains(w, waitingForPoll) {
			logWaiting(j, s.Workers, w, reasons)
		}
	}
	for _, ls := range m.leaser.Leases() {
		if j, ok := m.leased[ls.JobID]; ok {
			s.Leases = append(s.Leases, LeaseView{Job: ls.JobID, Attempt: j.Attempt, Worker: ls.WorkerID, Expires: ls.Expires.UTC(),
				Step: m.steps[ls.JobID]})
		}
	}
	return s
}

// waitingForPoll is why a job waits when no worker's hard-filter pass
// refuses it: every eligible worker is taken by the jobs ahead of it.
const waitingForPoll = "waiting for a worker to poll"

// waitingWithDraining says why j waits per worker, additionally reporting
// any worker withheld to drain for an unplaceable scarce-capability job
// ahead of j.
func waitingWithDraining(j Job, workers []Worker, draining []uint8) []string {
	if len(workers) == 0 {
		return []string{"no worker has checked in"}
	}
	reqMask := j.Requires.scarceMask()
	var out []string
	for i := range workers {
		capability, gate, slots, axes := misfitKinds(&workers[i], j)
		why := slices.Concat(capability, gate, slots, axes)
		if len(why) == 0 && i < len(draining) && draining[i]&^reqMask != 0 {
			why = []string{"draining for a scarce-capability job"}
		}
		if len(why) == 0 {
			continue
		}
		out = append(out, fmt.Sprintf("worker %s: %s", workers[i].ID, strings.Join(why, ", ")))
	}
	if len(out) == 0 {
		out = []string{waitingForPoll}
	}
	return out
}

// waitingReasons says why j waits per worker along with each refusal's
// typed reasons, so a log can count them by kind: a missing capability, a
// closed pressure gate, a used run slot, or an axis under its minimum.
func waitingReasons(j Job, workers []Worker) ([]string, []string) {
	if len(workers) == 0 {
		return []string{"no worker has checked in"}, nil
	}
	var out, reasons []string
	for i := range workers {
		capability, gate, slots, axes := misfitKinds(&workers[i], j)
		why := slices.Concat(capability, gate, slots, axes)
		if len(why) == 0 {
			continue
		}
		out = append(out, fmt.Sprintf("worker %s: %s", workers[i].ID, strings.Join(why, ", ")))
		reasons = append(reasons, refusalReasons(&workers[i], j, capability, gate, slots, axes)...)
	}
	if len(out) == 0 {
		out = []string{waitingForPoll}
	}
	return out, reasons
}

// refusalReasons names what hard filtering refused j to w for, each a
// typed reason a log counts and a calibration folds: "capability:<c>"
// for a capability or predicate w lacks, "psi_gate" for a closed gate,
// with the worker's own reason as "deferral:<r>", "run_slots" for none
// free, and "cpu_min", "mem_min" or "disk_min" for each axis under its
// minimum.
func refusalReasons(w *Worker, j Job, capability, gate, slots, axes []string) []string {
	var out []string
	for _, why := range capability {
		out = append(out, "capability:"+predicateOf(why))
	}
	if len(gate) > 0 {
		if r := w.Declaration.DeferralReason; r != "" {
			out = append(out, "deferral:"+r)
		}
		out = append(out, "psi_gate")
	}
	if len(slots) > 0 {
		out = append(out, "run_slots")
	}
	if len(axes) > 0 {
		b := j.Requires.bounds()
		for _, axis := range []struct {
			name string
			free float64
			min  float64
		}{{"cpu", w.Available.CPU, b.CPU.Min}, {"mem", w.Available.MemGiB, b.MemGiB.Min}, {"disk", w.Available.DiskGiB, b.DiskGiB.Min}} {
			if axis.free < axis.min {
				out = append(out, axis.name+"_min")
			}
		}
	}
	return out
}

// predicateOf returns the capability predicate a refusal of lacks names.
func predicateOf(why string) string {
	switch {
	case why == "no nested virtualization" || why == "nested virtualization not allowed":
		return "nested"
	case why == "no GPU" || why == "GPU present when none allowed":
		return "gpu"
	case why == "no KVM":
		return "kvm"
	case strings.HasPrefix(why, "no GPU of ") && strings.HasSuffix(why, " GiB VRAM"):
		return "gpu_vram_gib:" + strings.TrimSuffix(strings.TrimPrefix(why, "no GPU of "), " GiB VRAM")
	case strings.HasSuffix(why, " GiB GPU VRAM available"):
		return "gpu_vram_gib"
	case strings.HasPrefix(why, "no GPU of architecture "):
		return "gpu_arch:" + strings.TrimPrefix(why, "no GPU of architecture ")
	case strings.HasPrefix(why, "lacks GPU arch "):
		return "gpu_arch:" + strings.TrimPrefix(why, "lacks GPU arch ")
	case strings.HasPrefix(why, "lacks GPU "):
		return "gpu_model:" + strings.TrimPrefix(why, "lacks GPU ")
	case strings.HasPrefix(why, "lacks OS "):
		return "os:" + strings.TrimPrefix(why, "lacks OS ")
	case strings.HasPrefix(why, "lacks arch "):
		return "arch:" + strings.TrimPrefix(why, "lacks arch ")
	case strings.HasPrefix(why, "no deploy_env "):
		return "deploy_env:" + strings.TrimPrefix(why, "no deploy_env ")
	case strings.HasPrefix(why, "deploy_env "):
		return "deploy_env"
	}
	return strings.TrimPrefix(why, "lacks capability ")
}

// logWaiting logs why a placed-none job waits as structured fields a log
// pipeline can count by reason: the job and its minimum on each axis, its
// waiting, its typed refusal reasons, and what each worker that refused
// it said of its pressure.
func logWaiting(j Job, workers []Worker, why, reasons []string) {
	b := j.Requires.bounds()
	refusals := make([]waitingRefusal, 0, len(workers))
	for i := range workers {
		if len(misfits(&workers[i], j)) == 0 {
			continue
		}
		refusals = append(refusals, newWaitingRefusal(workers[i].ID, workers[i].Declaration))
	}
	attrs := []slog.Attr{
		slog.String("job", j.ID), slog.Int("attempt", j.Attempt),
		slog.Float64("cpu_min", b.CPU.Min), slog.Float64("mem_gib_min", b.MemGiB.Min), slog.Float64("disk_gib_min", b.DiskGiB.Min),
		slog.Any("waiting", why),
	}
	if len(reasons) > 0 {
		attrs = append(attrs, slog.Any("reasons", reasons))
	}
	if len(refusals) > 0 {
		attrs = append(attrs, slog.Any("refusals", refusals))
	}
	slog.LogAttrs(context.Background(), slog.LevelInfo, "job waits for a worker", attrs...)
}
