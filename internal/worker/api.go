package worker

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"
	"strings"
)

// DefaultIdentityHeader is the request header that names the worker
// when worker.identity_header is unset.
const DefaultIdentityHeader = "X-Sortie-Worker-Identity"

// ProtocolHeader is the request header every worker API request
// carries with the protocol version it speaks.
const ProtocolHeader = "X-Sortie-Worker-Protocol"

// Prefix is the path every worker API route sits under.
const Prefix = "/api/v1/workers/"

// Handler serves worker API protocol 1. Workers dial Sortie; Sortie
// never dials a worker. Every request carries [ProtocolHeader]; the
// worker's identity is the value of the identityHeader request header,
// never a path segment or body field. A refused request changes no
// state, except a check-in refused for its deploy_env, which
// [Matcher.Admit] records.
//
//	POST /api/v1/workers/checkin                                  body Declaration; 200 {heartbeat_ms, lease_ms}, 403 for another deploy_env
//	POST /api/v1/workers/poll                                     200 Offer or 204
//	POST /api/v1/workers/jobs/{job}/attempts/{attempt}/heartbeat  optional body Step; 200 {expires}
//	POST /api/v1/workers/jobs/{job}/attempts/{attempt}/report     body {outcome, reason, machine}; 204
//	POST /api/v1/workers/jobs/{job}/attempts/{attempt}/resume     200 Offer, with new tokens
//
// A heartbeat, report or resume answers 409 while the attempt is held by
// another worker or under a lease not yet swept, 410 for an attempt that
// ended or that Sortie does not hold, and 503 for a job Sortie does not
// know while it still adopts the runs it restored.
func Handler(m *Matcher, identityHeader string) http.Handler {
	if identityHeader == "" {
		identityHeader = DefaultIdentityHeader
	}
	mux := http.NewServeMux()
	identified := func(h func(w http.ResponseWriter, r *http.Request, id string)) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			id := r.Header.Get(identityHeader)
			if id == "" {
				problem(w, http.StatusUnauthorized, "missing_identity", "the "+identityHeader+" header names no worker")
				return
			}
			h(w, r, id)
		}
	}
	mux.HandleFunc("POST /api/v1/workers/checkin", identified(func(w http.ResponseWriter, r *http.Request, id string) {
		d, missing, invalid, err := decodeDeclaration(r)
		switch {
		case err != nil:
			problem(w, http.StatusBadRequest, "invalid_checkin", err.Error())
			return
		case len(missing) > 0 || len(invalid) > 0:
			msg := "check-in declaration"
			if len(missing) > 0 {
				msg += " is missing " + strings.Join(missing, ", ")
			}
			if len(invalid) > 0 {
				if len(missing) > 0 {
					msg += ";"
				}
				msg += " has invalid " + strings.Join(invalid, ", ")
			}
			body := errorBody("invalid_checkin", msg)
			body["missing"] = nonNil(missing)
			body["invalid"] = nonNil(invalid)
			reply(w, http.StatusBadRequest, body)
			return
		}
		if err := m.Admit(id, d); err != nil {
			var envErr *DeployEnvError
			if !errors.As(err, &envErr) {
				fail(w, err)
				return
			}
			body := errorBody("deploy_env_mismatch", strings.TrimPrefix(err.Error(), "worker: "))
			body["expected"] = envErr.Expected
			if envErr.Declared == "" {
				body["declared"] = nil
				body["missing"] = []string{"deploy_env"}
			} else {
				body["declared"] = envErr.Declared
			}
			reply(w, http.StatusForbidden, body)
			return
		}
		heartbeat, lease := m.Timings()
		reply(w, http.StatusOK, map[string]int64{"heartbeat_ms": heartbeat.Milliseconds(), "lease_ms": lease.Milliseconds()})
	}))
	mux.HandleFunc("POST /api/v1/workers/poll", identified(func(w http.ResponseWriter, r *http.Request, id string) {
		offer, ok, err := m.Poll(id)
		if err != nil {
			fail(w, err)
			return
		}
		if !ok {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		reply(w, http.StatusOK, offer)
	}))
	mux.HandleFunc("POST /api/v1/workers/jobs/{job}/attempts/{attempt}/heartbeat", identified(func(w http.ResponseWriter, r *http.Request, id string) {
		attempt, err := strconv.Atoi(r.PathValue("attempt"))
		if err != nil {
			problem(w, http.StatusBadRequest, "invalid_attempt", "attempt must be an integer")
			return
		}
		exp, err := m.HeartbeatStep(id, r.PathValue("job"), attempt, decodeStep(r.Body))
		if err != nil {
			fail(w, err)
			return
		}
		reply(w, http.StatusOK, exp)
	}))
	mux.HandleFunc("POST /api/v1/workers/jobs/{job}/attempts/{attempt}/resume", identified(func(w http.ResponseWriter, r *http.Request, id string) {
		attempt, err := strconv.Atoi(r.PathValue("attempt"))
		if err != nil {
			problem(w, http.StatusBadRequest, "invalid_attempt", "attempt must be an integer")
			return
		}
		offer, err := m.Resume(id, r.PathValue("job"), attempt)
		if err != nil {
			fail(w, err)
			return
		}
		reply(w, http.StatusOK, offer)
	}))
	mux.HandleFunc("POST /api/v1/workers/jobs/{job}/attempts/{attempt}/report", identified(func(w http.ResponseWriter, r *http.Request, id string) {
		attempt, err := strconv.Atoi(r.PathValue("attempt"))
		if err != nil {
			problem(w, http.StatusBadRequest, "invalid_attempt", "attempt must be an integer")
			return
		}
		out, err := decodeReport(r)
		if err != nil {
			problem(w, http.StatusBadRequest, "invalid_report", err.Error())
			return
		}
		if err := m.Report(id, r.PathValue("job"), attempt, out); err != nil {
			fail(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if v := r.Header.Get(ProtocolHeader); v != strconv.Itoa(Protocol) {
			body := errorBody("unsupported_protocol", "worker API protocol "+strconv.Quote(v)+" is not served; supported versions: "+strconv.Itoa(Protocol)+"; send "+ProtocolHeader+": "+strconv.Itoa(Protocol))
			body["supported"] = []int{Protocol}
			reply(w, http.StatusBadRequest, body)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

// decodeDeclaration reads a check-in body. It names, by dotted path,
// each field that is absent or null and each whose value is invalid.
func decodeDeclaration(r *http.Request) (Declaration, []string, []string, error) {
	var raw map[string]json.RawMessage
	if err := json.NewDecoder(r.Body).Decode(&raw); err != nil || raw == nil {
		return Declaration{}, nil, nil, errors.New("check-in body is not a JSON object")
	}
	var d Declaration
	var missing, invalid []string
	field := func(obj map[string]json.RawMessage, key, path string, dst any) {
		v, ok := obj[key]
		if !ok || bytes.Equal(bytes.TrimSpace(v), []byte("null")) {
			missing = append(missing, path)
			return
		}
		if err := json.Unmarshal(v, dst); err != nil {
			invalid = append(invalid, path)
		}
	}
	field(raw, "os", "os", &d.OS)
	field(raw, "arch", "arch", &d.Arch)
	field(raw, "kvm", "kvm", &d.KVM)
	field(raw, "nested", "nested", &d.Nested)
	field(raw, "backends", "backends", &d.Backends)
	field(raw, "run_slots", "run_slots", &d.RunSlots)
	field(raw, "running", "running", &d.Running)
	var free map[string]json.RawMessage
	field(raw, "free", "free", &free)
	if free != nil {
		field(free, "cpu", "free.cpu", &d.Free.CPU)
		field(free, "mem_gib", "free.mem_gib", &d.Free.MemGiB)
		field(free, "disk_gib", "free.disk_gib", &d.Free.DiskGiB)
	}
	for _, n := range []struct {
		path string
		v    float64
	}{
		{"run_slots", float64(d.RunSlots)}, {"running", float64(d.Running)},
		{"free.cpu", d.Free.CPU}, {"free.mem_gib", d.Free.MemGiB}, {"free.disk_gib", d.Free.DiskGiB},
	} {
		if n.v < 0 {
			invalid = append(invalid, n.path)
		}
	}
	if d.Backends == nil {
		d.Backends = []string{}
	}
	if v, ok := raw["deploy_env"]; ok && !isNull(v) {
		if json.Unmarshal(v, &d.DeployEnv) != nil {
			invalid = append(invalid, "deploy_env")
		}
		d.DeployEnv = cleanText(d.DeployEnv)
	}
	decodePressure(raw, &d, &invalid)
	decodeActivity(raw, &d)
	return d, missing, invalid, nil
}

// decodePressure reads a check-in's optional live pressure and GPU
// fields. A field that is present but malformed is named in invalid so
// the check-in is refused cleanly without altering prior worker state;
// absent fields leave defaults (an open gate unless deferral_reason is
// set) so legacy check-ins and worker-daemon check-ins both succeed.
func decodePressure(raw map[string]json.RawMessage, d *Declaration, invalid *[]string) {
	drop := func(key string) (json.RawMessage, bool) {
		v, ok := raw[key]
		if !ok || isNull(v) {
			return nil, false
		}
		return v, true
	}
	read := func(key string, dst any) bool {
		v, ok := drop(key)
		if !ok {
			return false
		}
		if json.Unmarshal(v, dst) != nil {
			*invalid = append(*invalid, key)
			return false
		}
		return true
	}
	var gate bool
	if read("pressure_gate_open", &gate) {
		d.PressureGateOpen = &gate
	}
	if v, ok := drop("pressure"); ok {
		trimmed := bytes.TrimSpace(v)
		switch {
		case len(trimmed) > 0 && trimmed[0] == '"':
			var lvl string
			if json.Unmarshal(trimmed, &lvl) != nil {
				*invalid = append(*invalid, "pressure")
			} else if lvl = strings.ToLower(cleanText(lvl)); !isValidPressureLevel(lvl) {
				*invalid = append(*invalid, "pressure")
			} else {
				d.PressureLevel = lvl
			}
		case len(trimmed) > 0 && trimmed[0] == '{':
			var p Pressure
			if json.Unmarshal(trimmed, &p) != nil || !isFiniteNonNegative(p.CPU) || !isFiniteNonNegative(p.Mem) || !isFiniteNonNegative(p.IO) {
				*invalid = append(*invalid, "pressure")
			} else {
				d.Pressure = &p
			}
		default:
			*invalid = append(*invalid, "pressure")
		}
	}
	if read("deferral_reason", &d.DeferralReason) {
		d.DeferralReason = cleanText(d.DeferralReason)
	}
	if v, ok := drop("gpu"); ok {
		trimmed := bytes.TrimSpace(v)
		switch {
		case bytes.Equal(trimmed, []byte("true")):
			d.GPU = "true"
		case bytes.Equal(trimmed, []byte("false")):
			d.GPU = ""
		case len(trimmed) > 0 && trimmed[0] == '"':
			var gpu string
			if json.Unmarshal(trimmed, &gpu) != nil {
				*invalid = append(*invalid, "gpu")
			} else {
				d.GPU = cleanText(gpu)
			}
		default:
			*invalid = append(*invalid, "gpu")
		}
	}
	if read("gpu_vram_gib", &d.GPUVRAMGiB) && !isFiniteNonNegative(d.GPUVRAMGiB) {
		d.GPUVRAMGiB = 0
		*invalid = append(*invalid, "gpu_vram_gib")
	}
	if read("gpu_arch", &d.GPUArch) {
		d.GPUArch = cleanText(d.GPUArch)
	}
}

func isFiniteNonNegative(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0
}

func isValidPressureLevel(lvl string) bool {
	switch lvl {
	case "", "ok", "none", "low", "moderate", "medium", "elevated", "warn", "high", "critical":
		return true
	}
	return false
}

// decodeReport reads a report body: outcome and machine are required;
// reason, the exit telemetry of allocated and peak, and a yield's reason
// and resume snapshot are optional, so a report that sends none decodes
// as before. A malformed telemetry object is refused, never silently
// dropped: it is what calibrates the job's bounds.
func decodeReport(r *http.Request) (Outcome, error) {
	body := reportBody{}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		return Outcome{}, errors.New(`report body must be {"outcome", "reason", "machine"}`)
	}
	if body.Outcome == nil || (*body.Outcome != "succeeded" && *body.Outcome != "failed") {
		return Outcome{}, errors.New(`outcome must be "succeeded" or "failed"`)
	}
	if body.Machine == nil {
		return Outcome{}, errors.New(`machine must be "running", "stopped" or "deleted"`)
	}
	switch m := Machine(*body.Machine); m {
	case MachineRunning, MachineStopped, MachineDeleted:
	default:
		return Outcome{}, errors.New(`machine must be "running", "stopped" or "deleted"`)
	}
	out := Outcome{Succeeded: *body.Outcome == "succeeded", Machine: Machine(*body.Machine)}
	if body.Reason != nil {
		out.Reason = *body.Reason
	}
	if g := body.Allocated; g != nil {
		for _, item := range []struct {
			axis string
			v    *float64
		}{{"allocated.cpu", g.CPU}, {"allocated.mem_gib", g.MemGiB}, {"allocated.disk_gib", g.DiskGiB}} {
			if item.v != nil && !isFiniteNonNegative(*item.v) {
				return Outcome{}, errors.New(item.axis + " must not be negative")
			}
		}
		out.Allocated = &Grant{CPU: zeroIfNil(g.CPU), MemGiB: zeroIfNil(g.MemGiB), DiskGiB: zeroIfNil(g.DiskGiB)}
	}
	if p := body.Peak; p != nil {
		for _, item := range []struct {
			axis string
			v    *float64
		}{{"peak.cpu_peak", p.CPUPeak}, {"peak.mem_peak_gib", p.MemPeakGiB}, {"peak.disk_peak_gib", p.DiskPeakGiB}} {
			if item.v != nil && !isFiniteNonNegative(*item.v) {
				return Outcome{}, errors.New(item.axis + " must not be negative")
			}
		}
		out.Peak = &Peak{CPUPeak: zeroIfNil(p.CPUPeak), MemPeakGiB: zeroIfNil(p.MemPeakGiB), DiskPeakGiB: zeroIfNil(p.DiskPeakGiB)}
	}
	if body.Yielded != nil {
		out.Yielded = *body.Yielded
	}
	if body.YieldReason != nil {
		out.YieldReason = cleanText(*body.YieldReason)
	}
	if body.ResumeSnapshotRef != nil {
		out.ResumeSnapshotRef = cleanBoundedText(*body.ResumeSnapshotRef, maxSnapshotRef)
	}
	return out, nil
}

// reportBody is the JSON body of a report. Its telemetry is pointers so
// a report that sends none is told apart from one of zeros, and so a
// malformed sub-object is refused rather than read as empty.
type reportBody struct {
	Outcome           *string      `json:"outcome"`
	Reason            *string      `json:"reason"`
	Machine           *string      `json:"machine"`
	Allocated         *ReportGrant `json:"allocated"`
	Peak              *ReportPeak  `json:"peak"`
	Yielded           *bool        `json:"yielded"`
	YieldReason       *string      `json:"yield_reason"`
	ResumeSnapshotRef *string      `json:"resume_snapshot_ref"`
}

// ReportGrant is a report's allocated telemetry: what the placement
// granted the job on each axis.
type ReportGrant struct {
	CPU     *float64 `json:"cpu"`
	MemGiB  *float64 `json:"mem_gib"`
	DiskGiB *float64 `json:"disk_gib"`
}

// ReportPeak is a report's peak telemetry: what the job's machine used
// at its height.
type ReportPeak struct {
	CPUPeak     *float64 `json:"cpu_peak"`
	MemPeakGiB  *float64 `json:"mem_peak_gib"`
	DiskPeakGiB *float64 `json:"disk_peak_gib"`
}

// zeroIfNil returns v, or zero when the report omits it.
func zeroIfNil(v *float64) float64 {
	if v == nil {
		return 0
	}
	return *v
}

func nonNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

func reply(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func errorBody(code, msg string) map[string]any {
	return map[string]any{"error": map[string]any{"code": code, "message": msg}}
}

func problem(w http.ResponseWriter, code int, kind, msg string) {
	reply(w, code, errorBody(kind, msg))
}

func fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrUnknownWorker):
		problem(w, http.StatusConflict, "not_checked_in", "check in before polling")
	case errors.Is(err, ErrLeaseLost), errors.Is(err, ErrUnknownLease):
		problem(w, http.StatusConflict, "lease_lost", err.Error())
	case errors.Is(err, ErrJobGone):
		problem(w, http.StatusGone, "job_gone", err.Error())
	case errors.Is(err, ErrRecovering):
		w.Header().Set("Retry-After", "1")
		problem(w, http.StatusServiceUnavailable, "recovering", err.Error())
	default:
		problem(w, http.StatusInternalServerError, "internal", err.Error())
	}
}
