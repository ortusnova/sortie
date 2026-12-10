package config

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"net/url"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/sortie-ai/sortie/internal/egress"
	"github.com/sortie-ai/sortie/internal/forge"
)

const (
	// DefaultWorkerIdentityHeader names the worker of a worker API
	// request when worker.identity_header is unset.
	DefaultWorkerIdentityHeader = "X-Sortie-Worker-Identity"

	// DefaultRemoteBackend is environment.remote.backend when unset.
	DefaultRemoteBackend = "smolvm"

	defaultRemoteLeaseTTLMS = 60000

	remoteField = environmentField + ".remote"
)

// RemoteFlows names the data-plane flows of a remote job, in the order
// an offer documents them. Each needs a URL in environment.remote.flows.
var RemoteFlows = []string{"stdio", "egress", "mcp", "bundles", "usage"}

var remoteBoundFields = []FieldDef{
	{Name: "min", Type: FieldNumber},
	{Name: "max", Type: FieldNumber},
}

// remoteSchemaFields are the known keys of environment.remote.
var remoteSchemaFields = []FieldDef{
	{Name: "image", Type: FieldString},
	{Name: "backend", Type: FieldString},
	{Name: "requires", Type: FieldMap, Nested: []FieldDef{
		{Name: "capabilities", Type: FieldStringList},
		{Name: "nested", Type: FieldBool},
		{Name: "gpu", Type: FieldBoolOrString},
		{Name: "gpu_vram_gib", Type: FieldNumber},
		{Name: "gpu_arch", Type: FieldString},
		{Name: "os", Type: FieldString},
		{Name: "arch", Type: FieldString},
		{Name: "deploy_env", Type: FieldString},
		{Name: "cpu", Type: FieldNumberOrMap, Nested: remoteBoundFields},
		{Name: "mem_gib", Type: FieldNumberOrMap, Nested: remoteBoundFields},
		{Name: "disk_gib", Type: FieldNumberOrMap, Nested: remoteBoundFields},
	}},
	{Name: "credentials", Type: FieldSequence},
	{Name: "flows", Type: FieldMap, Nested: func() []FieldDef {
		out := make([]FieldDef, 0, len(RemoteFlows))
		for _, f := range RemoteFlows {
			out = append(out, FieldDef{Name: f, Type: FieldMap, Nested: []FieldDef{{Name: "url", Type: FieldString}}})
		}
		return out
	}()},
	{Name: "lease_ttl_ms", Type: FieldInt},
	{Name: "deploy_env", Type: FieldString},
	{Name: "repository", Type: FieldMap},
	{Name: "repositories", Type: FieldSequence},
	{Name: "default_repository", Type: FieldString},
	{Name: "egress", Type: FieldMap},
	{Name: "forge_ceiling", Type: FieldMap},
	{Name: "forge_app", Type: FieldMap, Nested: []FieldDef{
		{Name: "app_id", Type: FieldInt},
		{Name: "private_key_file", Type: FieldString},
		{Name: "api_url", Type: FieldString},
	}},
	{Name: "forge_gate", Type: FieldMap, Nested: []FieldDef{
		{Name: "url", Type: FieldString},
	}},
	{Name: "profiles", Type: FieldMap},
}

// remoteRepositoryKeys are the keys of a remote repository entry.
var remoteRepositoryKeys = []string{
	"name", "url", "base", "branch_prefix", "provider", "project", "max_bundle_mib",
	"dispatch", "image", "requires",
}

// RemoteConfig holds the environment.remote settings and the worker
// identity header the remote kind's worker API reads.
type RemoteConfig struct {
	// IdentityHeader is worker.identity_header: the request header that
	// names the worker of a worker API request.
	IdentityHeader string

	// Requires is what a worker must declare to take a job of a
	// repository that sets no requires of its own.
	Requires RemoteRequirements

	// Backend is the isolation backend the worker starts the machine
	// with. A job also requires it as a capability.
	Backend string

	// Image is the machine image reference the worker starts for a job
	// of a repository that sets no image of its own. Empty only when
	// every repository sets one.
	Image string

	// Credentials lists the credentials the agent needs. The machine
	// sees each only as a placeholder that the egress proxy replaces;
	// Sortie never reads their values.
	Credentials []RemoteCredential

	// Flows maps each name of [RemoteFlows] to the URL a worker reaches
	// that flow at.
	Flows map[string]string

	// LeaseTTLMS is how long a lease lasts without a heartbeat.
	LeaseTTLMS int

	// DeployEnv is environment.remote.deploy_env: the deployment
	// environment a worker must declare at check-in. Empty admits a
	// worker whatever it declares.
	DeployEnv string

	// Repository is the host-owned repository a job's workspace is
	// seeded from and whose issue branch comes back from the worker as
	// a bundle: the single repository block, or the default_repository
	// entry of the repositories list, until an issue's run sets it to
	// the issue's own. Nil when neither is set, and for a repositories
	// list that names no default.
	Repository *Repository

	// Repositories lists every repository Sortie may open, in written
	// order: the repositories list, or the single repository block as
	// its one entry. Nil when neither is set: Sortie then serves no
	// seed and pushes nothing.
	Repositories []Repository

	// DefaultRepository names the entry of Repositories an issue that
	// names no repository runs in.
	DefaultRepository string

	// Egress is environment.remote.egress: the hosts every job needs for
	// its agent harness, whatever its repository. Empty, with its lists
	// not nil, when the workflow declares none.
	Egress egress.Policy

	// ForgeCeiling is environment.remote.forge_ceiling: for each
	// repository, by its name, the GitHub repositories its jobs may be
	// granted and the highest permission on each. A repository's
	// .sortie/forge.yaml above it holds the repository's jobs. Nil when
	// the workflow declares none: then no repository may declare any
	// access.
	ForgeCeiling forge.Ceiling

	// ForgeApp is environment.remote.forge_app: the GitHub App Sortie
	// mints each attempt's GitHub tokens from. Nil when the workflow
	// names none: then Sortie mints no token.
	ForgeApp *ForgeApp

	// ForgeGate is environment.remote.forge_gate: the egress gate Sortie
	// hands each attempt's GitHub tokens to. Nil when the workflow names
	// none.
	ForgeGate *ForgeGate

	// Profiles is environment.remote.profiles: the job profiles a
	// supervisor fix run or live-proof request may name, by name. Nil
	// when the workflow declares none.
	Profiles map[string]JobProfile
}

// JobProfile is a job profile: the image and requirements a job that
// names it runs with, in place of its repository's.
type JobProfile struct {
	// Image is the machine image of the job; empty keeps the
	// repository's.
	Image string
	// Requires is what a worker must declare to take the job. It
	// replaces the repository's whole; the backend is still required.
	Requires RemoteRequirements
}

// JobProfile returns the profile named name, and whether the workflow
// declares it.
func (c RemoteConfig) JobProfile(name string) (JobProfile, bool) {
	p, ok := c.Profiles[name]
	return p, ok
}

// JobImage returns the image a job of repo runs in: repo's own, or
// Image when repo is nil or sets none.
func (c RemoteConfig) JobImage(repo *Repository) string {
	if repo != nil && repo.Image != "" {
		return repo.Image
	}
	return c.Image
}

// JobRequires returns what a worker must declare to take a job of repo:
// repo's own requirements, or Requires when repo is nil or sets none.
func (c RemoteConfig) JobRequires(repo *Repository) RemoteRequirements {
	if repo != nil && repo.Requires != nil {
		return *repo.Requires
	}
	return c.Requires
}

// ForgeApp is the GitHub App Sortie mints installation tokens from. Its
// private key is read once, at start.
type ForgeApp struct {
	// AppID is the App's ID, digits.
	AppID string
	// PrivateKeyFile is the absolute path of the App's PEM private key,
	// a file only its owner may read.
	PrivateKeyFile string
	// APIURL is GitHub's REST API; empty is https://api.github.com.
	APIURL string
}

// ForgeGate is the egress gate that takes each attempt's GitHub tokens.
type ForgeGate struct {
	// URL is the gate's base URL, as Sortie reaches it.
	URL string
}

// RemoteRequirements is what each remote job needs of a worker: every
// capability listed, every structured capability predicate, and on each of
// three independent resource axes at least the bound's minimum free. The
// axes sit strictly apart from the capabilities: a capability never
// raises or lowers a bound.
type RemoteRequirements struct {
	Capabilities []string
	// Predicates holds optional structured capability predicates; nil when
	// none are configured.
	Predicates *RemotePredicates
	// CPU, MemGiB and DiskGiB are each the least a job is admitted with;
	// a flat scalar written in the workflow has Min == Max.
	CPU     Bounds
	MemGiB  Bounds
	DiskGiB Bounds
}

// RemotePredicates holds structured capability predicates parsed from a
// workflow's requires block. Each is a hard eligibility test on workers
// and never alters resource bounds.
type RemotePredicates struct {
	Nested     *bool
	GPU        *bool
	GPUModel   string
	GPUVRAMGiB *float64
	GPUArch    string
	OS         string
	Arch       string
	DeployEnv  string
}

// Bounds is one resource axis of a job's requirements, as a workflow
// writes it: a flat scalar, which sets Min and Max alike, or a mapping
// {min, max}, which asks for min free and may take up to max when the
// worker has the room to spare. Neither may be negative, nor max below
// min, and both must be finite.
type Bounds struct {
	// Min is the least a job is admitted with.
	Min float64
	// Max is the most a job may take when its worker has room to spare.
	Max float64
}

// Bound returns the bounds a flat scalar sets: min == max == n.
func Bound(n float64) Bounds { return Bounds{Min: n, Max: n} }

// Validate checks the resource axes and capability predicates of a
// requirement that was built rather than read from a workflow.
func (r RemoteRequirements) Validate() error {
	for _, axis := range []struct {
		field string
		b     Bounds
	}{{remoteField + ".requires.cpu", r.CPU}, {remoteField + ".requires.mem_gib", r.MemGiB},
		{remoteField + ".requires.disk_gib", r.DiskGiB}} {
		if !axis.b.Valid() {
			return &ConfigError{Field: axis.field, Message: fmt.Sprintf("needs finite 0 <= min <= max, got {min: %v, max: %v}", axis.b.Min, axis.b.Max)}
		}
	}
	if r.Predicates != nil {
		return r.Predicates.validate(remoteField + ".requires")
	}
	return nil
}

func (p RemotePredicates) validate(field string) error {
	if p.GPUVRAMGiB != nil {
		v := *p.GPUVRAMGiB
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return &ConfigError{Field: field + ".gpu_vram_gib", Message: fmt.Sprintf("must be a finite non-negative number, got %v", v)}
		}
	}
	for _, s := range []struct {
		key string
		val string
	}{{"gpu_model", p.GPUModel}, {"gpu_arch", p.GPUArch}, {"os", p.OS}, {"arch", p.Arch}, {"deploy_env", p.DeployEnv}} {
		if s.val != "" && strings.TrimSpace(s.val) != s.val {
			return &ConfigError{Field: field + "." + s.key, Message: fmt.Sprintf("must not have surrounding spaces, got %q", s.val)}
		}
	}
	if p.GPU != nil && !*p.GPU && (p.GPUModel != "" || (p.GPUVRAMGiB != nil && *p.GPUVRAMGiB > 0) || p.GPUArch != "") {
		return &ConfigError{Field: field + ".gpu", Message: "cannot forbid a GPU while requiring GPU model, VRAM, or architecture"}
	}
	return nil
}

// Valid reports whether b is a finite bound a job may run with.
func (b Bounds) Valid() bool {
	return !math.IsNaN(b.Min) && !math.IsInf(b.Min, 0) &&
		!math.IsNaN(b.Max) && !math.IsInf(b.Max, 0) &&
		b.Min >= 0 && b.Max >= b.Min
}

// remoteBoundsKeys are the keys of a {min, max} bound.
var remoteBoundsKeys = []string{"min", "max"}

// parseRemoteBounds reads one resource axis of a requires mapping: a flat
// scalar, which normalizes to min == max, or a {min, max} mapping.
func parseRemoteBounds(raw any, field string) (Bounds, error) {
	switch v := raw.(type) {
	case nil:
		return Bounds{}, nil
	case map[string]any:
		if err := refuseUnknownKeys(v, field, remoteBoundsKeys); err != nil {
			return Bounds{}, err
		}
		var b Bounds
		for _, end := range []struct {
			key string
			dst *float64
		}{{"min", &b.Min}, {"max", &b.Max}} {
			raw, exists := v[end.key]
			if !exists || raw == nil {
				return Bounds{}, &ConfigError{Field: field + "." + end.key, Message: "is required: a bound names both min and max"}
			}
			n, ok := number(raw)
			if !ok {
				return Bounds{}, typeError(field+"."+end.key, "number", raw)
			}
			*end.dst = n
		}
		if !b.Valid() {
			return Bounds{}, &ConfigError{Field: field, Message: fmt.Sprintf("needs finite 0 <= min <= max, got {min: %v, max: %v}", b.Min, b.Max)}
		}
		return b, nil
	default:
		n, ok := number(raw)
		if !ok {
			return Bounds{}, typeError(field, "number or mapping {min, max}", raw)
		}
		if math.IsNaN(n) || math.IsInf(n, 0) {
			return Bounds{}, &ConfigError{Field: field, Message: fmt.Sprintf("must be finite, got %v", n)}
		}
		if n < 0 {
			return Bounds{}, &ConfigError{Field: field, Message: fmt.Sprintf("must not be negative, got %v", n)}
		}
		return Bounds{Min: n, Max: n}, nil
	}
}

// RemoteCredential names a credential the agent needs under the remote
// kind. Env is set to a placeholder in the machine; the egress proxy
// replaces it on requests to Hosts.
type RemoteCredential struct {
	Name   string
	Env    string
	Hosts  []string
	Header string
}

// buildRemoteConfig parses environment.remote and worker.identity_header
// for the remote kind.
func buildRemoteConfig(value any, worker map[string]any) (RemoteConfig, error) {
	var m map[string]any
	if value != nil {
		var ok bool
		m, ok = value.(map[string]any)
		if !ok {
			return RemoteConfig{}, typeError(remoteField, "mapping", value)
		}
	}
	if err := refuseUnknownKeys(m, remoteField, remoteSchemaFieldNames()); err != nil {
		return RemoteConfig{}, err
	}
	cfg := RemoteConfig{IdentityHeader: DefaultWorkerIdentityHeader, Backend: DefaultRemoteBackend, LeaseTTLMS: defaultRemoteLeaseTTLMS}
	header, present, err := requireStringField(worker, "identity_header", "worker.identity_header")
	if err != nil {
		return RemoteConfig{}, err
	}
	if present {
		if header == "" || strings.ContainsAny(header, " \t:") {
			return RemoteConfig{}, &ConfigError{Field: "worker.identity_header", Message: fmt.Sprintf("must be an HTTP header name, got %q", header)}
		}
		cfg.IdentityHeader = header
	}
	if cfg.Requires, err = parseRemoteRequirements(m["requires"], remoteField+".requires"); err != nil {
		return RemoteConfig{}, err
	}
	backend, present, err := requireStringField(m, "backend", remoteField+".backend")
	if err != nil {
		return RemoteConfig{}, err
	}
	if present {
		if backend == "" {
			return RemoteConfig{}, &ConfigError{Field: remoteField + ".backend", Message: "must not be an empty string; remove the key for the default"}
		}
		cfg.Backend = backend
	}
	image, present, err := requireStringField(m, "image", remoteField+".image")
	if err != nil {
		return RemoteConfig{}, err
	}
	if present && image == "" {
		return RemoteConfig{}, &ConfigError{Field: remoteField + ".image", Message: "must not be an empty string"}
	}
	cfg.Image = image
	deployEnv, present, err := requireStringField(m, "deploy_env", remoteField+".deploy_env")
	if err != nil {
		return RemoteConfig{}, err
	}
	if present && (deployEnv == "" || strings.TrimSpace(deployEnv) != deployEnv) {
		return RemoteConfig{}, &ConfigError{Field: remoteField + ".deploy_env", Message: fmt.Sprintf("must be a non-empty name without surrounding spaces, got %q; remove the key to admit every worker", deployEnv)}
	}
	cfg.DeployEnv = deployEnv
	if cfg.Credentials, err = parseRemoteCredentials(m["credentials"]); err != nil {
		return RemoteConfig{}, err
	}
	if cfg.Flows, err = parseRemoteFlows(m["flows"]); err != nil {
		return RemoteConfig{}, err
	}
	if cfg.Egress, err = parseRemoteEgress(m["egress"]); err != nil {
		return RemoteConfig{}, err
	}
	if cfg.Profiles, err = parseRemoteProfiles(m["profiles"]); err != nil {
		return RemoteConfig{}, err
	}
	if v, exists := m["lease_ttl_ms"]; exists && v != nil {
		n, err := coerceIntField(m, "lease_ttl_ms", remoteField+".lease_ttl_ms")
		if err != nil {
			return RemoteConfig{}, err
		}
		if n <= 0 {
			return RemoteConfig{}, &ConfigError{Field: remoteField + ".lease_ttl_ms", Message: fmt.Sprintf("must be positive, got %d", n)}
		}
		cfg.LeaseTTLMS = n
	}
	single, err := parseRemoteRepository(m["repository"])
	if err != nil {
		return RemoteConfig{}, err
	}
	var set RepositorySet
	if err := parseRepositoryList(m, remoteField, single, parseRemoteRepositoryEntry, &set); err != nil {
		return RemoteConfig{}, err
	}
	cfg.Repository, cfg.Repositories, cfg.DefaultRepository = set.Repository, set.Repositories, set.DefaultRepository
	if cfg.ForgeCeiling, err = parseRemoteForgeCeiling(m["forge_ceiling"], cfg.Repositories); err != nil {
		return RemoteConfig{}, err
	}
	if cfg.ForgeApp, err = parseRemoteForgeApp(m["forge_app"]); err != nil {
		return RemoteConfig{}, err
	}
	if cfg.ForgeGate, err = parseRemoteForgeGate(m["forge_gate"]); err != nil {
		return RemoteConfig{}, err
	}
	if cfg.ForgeApp != nil {
		if err := refuseForgeCredentialNames(cfg.Credentials); err != nil {
			return RemoteConfig{}, err
		}
	}
	if cfg.Image == "" {
		if err := requireRemoteImage(cfg); err != nil {
			return RemoteConfig{}, err
		}
	}
	return cfg, nil
}

// requireRemoteImage refuses a remote block without image unless every
// repository sets its own.
func requireRemoteImage(cfg RemoteConfig) error {
	const field = remoteField + ".image"
	if len(cfg.Repositories) == 0 {
		return &ConfigError{Field: field, Message: "is required and must be a non-empty string"}
	}
	for i, r := range cfg.Repositories {
		if r.Image == "" {
			name := r.Name
			if name == "" {
				name = "the repository block"
			}
			return &ConfigError{Field: field, Message: fmt.Sprintf("is required: %s (%s) sets no image of its own", name, cfg.repositoryField(i))}
		}
	}
	return nil
}

// repositoryField returns the setting path of the repository at index
// i of Repositories.
func (c RemoteConfig) repositoryField(i int) string {
	if c.DefaultRepository == "" && c.Repository != nil {
		return remoteField + ".repository"
	}
	return fmt.Sprintf("%s.repositories[%d]", remoteField, i)
}

// parseRemoteRepository reads environment.remote.repository with the
// fields and defaults of a remote repositories entry, except dispatch.
func parseRemoteRepository(raw any) (*Repository, error) {
	const field = remoteField + ".repository"
	if raw == nil {
		return nil, nil
	}
	entry, ok := raw.(map[string]any)
	if !ok {
		return nil, typeError(field, "mapping", raw)
	}
	if _, set := entry["dispatch"]; set {
		return nil, &ConfigError{Field: field + ".dispatch", Message: "applies to repositories entries, not to the single repository block"}
	}
	return parseRemoteRepositoryEntry(entry, field)
}

// parseRemoteRepositoryEntry reads one remote repository mapping at
// field: the fields and defaults of a repository, and the image
// and requires of its jobs.
func parseRemoteRepositoryEntry(entry map[string]any, field string) (*Repository, error) {
	if err := refuseUnknownKeys(entry, field, remoteRepositoryKeys); err != nil {
		return nil, err
	}
	repo, err := parseRepositoryEntry(entry, field)
	if err != nil {
		return nil, err
	}
	image, present, err := requireStringField(entry, "image", field+".image")
	if err != nil {
		return nil, err
	}
	if present && image == "" {
		return nil, &ConfigError{Field: field + ".image", Message: "must not be an empty string; remove the key to take environment.remote.image"}
	}
	repo.Image = image
	if raw, set := entry["requires"]; set && raw != nil {
		req, err := parseRemoteRequirements(raw, field+".requires")
		if err != nil {
			return nil, err
		}
		repo.Requires = &req
	}
	return repo, nil
}

// refuseRemoteHooks refuses a workspace hook under the remote kind,
// which runs nothing but the agent in a job's workspace.
func refuseRemoteHooks(env EnvironmentConfig, hooks HooksConfig) error {
	if env.Kind != EnvironmentKindRemote {
		return nil
	}
	for _, h := range []struct{ key, script string }{
		{"after_create", hooks.AfterCreate},
		{"before_run", hooks.BeforeRun},
		{"after_run", hooks.AfterRun},
		{"before_remove", hooks.BeforeRemove},
	} {
		if strings.TrimSpace(h.script) != "" {
			return &ConfigError{
				Field:   "hooks." + h.key,
				Message: "is not run under environment.kind remote, where only the agent runs in the job's workspace; remove the hook",
			}
		}
	}
	return nil
}

// remoteSchemaFieldNames lists the keys of environment.remote.
func remoteSchemaFieldNames() []string {
	names := make([]string, 0, len(remoteSchemaFields))
	for _, f := range remoteSchemaFields {
		names = append(names, f.Name)
	}
	return names
}

// refuseUnknownKeys returns a [*ConfigError] naming the first key of m,
// in sorted order, that known does not list.
func refuseUnknownKeys(m map[string]any, field string, known []string) error {
	keys := make([]string, 0, len(m))
	for key := range m {
		if !slices.Contains(known, key) {
			keys = append(keys, key)
		}
	}
	if len(keys) == 0 {
		return nil
	}
	slices.Sort(keys)
	return &ConfigError{
		Field:   field + "." + keys[0],
		Message: "unknown key: the remote kind does not support it; valid: " + strings.Join(known, ", "),
	}
}

// RepositorySet returns the repository settings of the kind c selects:
// the remote block's own. Every other kind configures none.
func (c EnvironmentConfig) RepositorySet() RepositorySet {
	if c.Kind != EnvironmentKindRemote {
		return RepositorySet{}
	}
	return RepositorySet{Repository: c.Remote.Repository, Repositories: c.Remote.Repositories, DefaultRepository: c.Remote.DefaultRepository}
}

// SetRepository makes repo the repository of the kind c selects, the one
// an issue's run uses.
func (c *EnvironmentConfig) SetRepository(repo *Repository) {
	if c.Kind == EnvironmentKindRemote {
		c.Remote.Repository = repo
	}
}

// RepositoryField returns the setting path of the repository at index i
// of [EnvironmentConfig.RepositorySet], for an error about it.
func (c EnvironmentConfig) RepositoryField(i int) string {
	return c.Remote.repositoryField(i)
}

var remoteRequiresKeys = []string{
	"capabilities", "nested", "gpu", "gpu_vram_gib", "gpu_arch", "os", "arch", "deploy_env",
	"cpu", "mem_gib", "disk_gib",
}

// parseRemoteRequirements reads the requires mapping at field: that of
// environment.remote or of one of its repositories.
func parseRemoteRequirements(value any, field string) (RemoteRequirements, error) {
	var req RemoteRequirements
	if value == nil {
		return req, nil
	}
	m, ok := value.(map[string]any)
	if !ok {
		return req, typeError(field, "mapping", value)
	}
	if err := refuseUnknownKeys(m, field, remoteRequiresKeys); err != nil {
		return req, err
	}
	if raw, exists := m["capabilities"]; exists && raw != nil {
		items, ok := raw.([]any)
		if !ok {
			return req, typeError(field+".capabilities", "list", raw)
		}
		for i, item := range items {
			s, ok := item.(string)
			if !ok || s == "" {
				return req, &ConfigError{Field: fmt.Sprintf("%s.capabilities[%d]", field, i), Message: "must be a non-empty string"}
			}
			req.Capabilities = append(req.Capabilities, s)
		}
	}
	preds, err := parseRemotePredicates(m, field)
	if err != nil {
		return req, err
	}
	req.Predicates = preds
	for _, axis := range []struct {
		key string
		dst *Bounds
	}{{"cpu", &req.CPU}, {"mem_gib", &req.MemGiB}, {"disk_gib", &req.DiskGiB}} {
		b, err := parseRemoteBounds(m[axis.key], field+"."+axis.key)
		if err != nil {
			return req, err
		}
		*axis.dst = b
	}
	return req, nil
}

func parseRemotePredicates(m map[string]any, field string) (*RemotePredicates, error) {
	var p RemotePredicates
	hasAny := false
	if raw, exists := m["nested"]; exists && raw != nil {
		b, ok := raw.(bool)
		if !ok {
			return nil, typeError(field+".nested", "boolean", raw)
		}
		p.Nested = &b
		hasAny = true
	}
	if raw, exists := m["gpu"]; exists && raw != nil {
		switch v := raw.(type) {
		case bool:
			p.GPU = &v
		case string:
			if v == "" || strings.TrimSpace(v) != v {
				return nil, &ConfigError{Field: field + ".gpu", Message: fmt.Sprintf("must be a non-empty GPU model without surrounding spaces, got %q", v)}
			}
			t := true
			p.GPU = &t
			if !strings.EqualFold(v, "any") {
				p.GPUModel = v
			}
		default:
			return nil, typeError(field+".gpu", "boolean or string", raw)
		}
		hasAny = true
	}
	if raw, exists := m["gpu_vram_gib"]; exists && raw != nil {
		n, ok := number(raw)
		if !ok {
			return nil, typeError(field+".gpu_vram_gib", "number", raw)
		}
		p.GPUVRAMGiB = &n
		hasAny = true
	}
	for _, sf := range []struct {
		key string
		dst *string
	}{{"gpu_arch", &p.GPUArch}, {"os", &p.OS}, {"arch", &p.Arch}, {"deploy_env", &p.DeployEnv}} {
		s, present, err := requireStringField(m, sf.key, field+"."+sf.key)
		if err != nil {
			return nil, err
		}
		if present {
			if s == "" || strings.TrimSpace(s) != s {
				return nil, &ConfigError{Field: field + "." + sf.key, Message: fmt.Sprintf("must be a non-empty string without surrounding spaces, got %q", s)}
			}
			*sf.dst = s
			hasAny = true
		}
	}
	if !hasAny {
		return nil, nil
	}
	if err := p.validate(field); err != nil {
		return nil, err
	}
	return &p, nil
}

// number reads an integer, a float or a string-encoded number, as
// [FieldNumber] admits.
func number(v any) (float64, bool) {
	switch n := v.(type) {
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint64:
		return float64(n), true
	case float64:
		return n, true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f, err == nil
	}
	return 0, false
}

// parseRemoteCredentials reads environment.remote.credentials.
func parseRemoteCredentials(value any) ([]RemoteCredential, error) {
	const field = remoteField + ".credentials"
	if value == nil {
		return nil, nil
	}
	list, ok := value.([]any)
	if !ok {
		return nil, typeError(field, "list", value)
	}
	var creds []RemoteCredential
	seen := map[string]int{}
	for i, elem := range list {
		entryField := fmt.Sprintf("%s[%d]", field, i)
		entry, ok := elem.(map[string]any)
		if !ok {
			return nil, typeError(entryField, "mapping", elem)
		}
		name, err := requiredString(entry, "name", entryField+".name")
		if err != nil {
			return nil, err
		}
		if !credentialNamePattern.MatchString(name) {
			return nil, &ConfigError{Field: entryField + ".name", Message: fmt.Sprintf("invalid credential name %q; use letters, digits, '_' and '-'", name)}
		}
		if first, dup := seen[name]; dup {
			return nil, &ConfigError{Field: entryField + ".name", Message: fmt.Sprintf("credential name %q is already used by %s[%d]", name, field, first)}
		}
		seen[name] = i
		env, err := requiredString(entry, "env", entryField+".env")
		if err != nil {
			return nil, err
		}
		if !envVarNamePattern.MatchString(env) {
			return nil, &ConfigError{Field: entryField + ".env", Message: fmt.Sprintf("invalid environment variable name %q", env)}
		}
		hosts, err := parseHostList(entry, "hosts", entryField+".hosts", true)
		if err != nil {
			return nil, err
		}
		header, present, err := requireStringField(entry, "header", entryField+".header")
		if err != nil {
			return nil, err
		}
		if present && header == "" {
			return nil, &ConfigError{Field: entryField + ".header", Message: "must not be an empty string; remove the key for the default"}
		}
		for _, key := range []string{"file", "command"} {
			if _, set := entry[key]; set {
				return nil, &ConfigError{Field: entryField + "." + key, Message: "is not accepted under the remote kind, where Sortie reads no credential value: the worker's egress proxy holds it"}
			}
		}
		if err := refuseUnknownKeys(entry, entryField, []string{"name", "env", "hosts", "header"}); err != nil {
			return nil, err
		}
		creds = append(creds, RemoteCredential{Name: name, Env: env, Hosts: hosts, Header: header})
	}
	return creds, nil
}

// refuseForgeCredentialNames refuses a credential that takes a name or a
// variable Sortie binds for each owner's GitHub token when it mints
// them: github-<owner> and SORTIE_GITHUB_TOKEN_<OWNER>.
func refuseForgeCredentialNames(creds []RemoteCredential) error {
	for i, c := range creds {
		field := fmt.Sprintf("%s.credentials[%d]", remoteField, i)
		if strings.HasPrefix(strings.ToLower(c.Name), "github-") {
			return &ConfigError{Field: field + ".name", Message: fmt.Sprintf("%q is taken: with forge_app, Sortie binds github-<owner> to each owner's GitHub token", c.Name)}
		}
		if strings.HasPrefix(c.Env, "SORTIE_GITHUB_TOKEN_") {
			return &ConfigError{Field: field + ".env", Message: fmt.Sprintf("%q is taken: with forge_app, Sortie sets SORTIE_GITHUB_TOKEN_<OWNER> to each owner's placeholder", c.Env)}
		}
	}
	return nil
}

// parseRemoteProfiles reads environment.remote.profiles: a mapping of
// profile names, each to its optional image and its required requires.
func parseRemoteProfiles(value any) (map[string]JobProfile, error) {
	const field = remoteField + ".profiles"
	if value == nil {
		return nil, nil
	}
	m, ok := value.(map[string]any)
	if !ok {
		return nil, typeError(field, "mapping", value)
	}
	out := make(map[string]JobProfile, len(m))
	for _, name := range slices.Sorted(maps.Keys(m)) {
		entryField := field + "." + name
		if !repositoryNamePattern.MatchString(name) {
			return nil, &ConfigError{Field: entryField, Message: "a profile name must match [a-z0-9]+(-[a-z0-9]+)*"}
		}
		entry, ok := m[name].(map[string]any)
		if !ok {
			return nil, typeError(entryField, "mapping", m[name])
		}
		if err := refuseUnknownKeys(entry, entryField, []string{"image", "requires"}); err != nil {
			return nil, err
		}
		image, present, err := requireStringField(entry, "image", entryField+".image")
		if err != nil {
			return nil, err
		}
		if present && image == "" {
			return nil, &ConfigError{Field: entryField + ".image", Message: "must not be an empty string; remove the key to keep the repository's image"}
		}
		raw, set := entry["requires"]
		if !set || raw == nil {
			return nil, &ConfigError{Field: entryField + ".requires", Message: "is required: a profile names what a worker must declare to take its job"}
		}
		req, err := parseRemoteRequirements(raw, entryField+".requires")
		if err != nil {
			return nil, err
		}
		out[name] = JobProfile{Image: image, Requires: req}
	}
	return out, nil
}

// parseRemoteEgress reads environment.remote.egress, the harness's
// egress policy, in the format of a repository's egress file. Absent, it
// is the empty policy.
func parseRemoteEgress(value any) (egress.Policy, error) {
	const field = remoteField + ".egress"
	if value == nil {
		return egress.Empty(), nil
	}
	p, err := egress.FromValue(value, field)
	if err != nil {
		if perr, ok := errors.AsType[*egress.Error](err); ok {
			return egress.Policy{}, &ConfigError{Field: perr.Entry, Message: perr.Message}
		}
		return egress.Policy{}, &ConfigError{Field: field, Message: err.Error()}
	}
	return p, nil
}

// ForgeCeilingField is the path of the forge ceiling in the workflow.
const ForgeCeilingField = remoteField + ".forge_ceiling"

// parseRemoteForgeCeiling reads environment.remote.forge_ceiling. Each
// key must name a repository of repos, by its name or, for a block with
// no name, its project. Absent, it is nil.
func parseRemoteForgeCeiling(value any, repos []Repository) (forge.Ceiling, error) {
	if value == nil {
		return nil, nil
	}
	c, err := forge.CeilingFromValue(value, ForgeCeilingField)
	if err != nil {
		if perr, ok := errors.AsType[*forge.Error](err); ok {
			return nil, &ConfigError{Field: perr.Entry, Message: perr.Message}
		}
		return nil, &ConfigError{Field: ForgeCeilingField, Message: err.Error()}
	}
	var names []string
	for _, r := range repos {
		if label := r.Label(); label != "" {
			names = append(names, label)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(c)) {
		if !slices.Contains(names, key) {
			return nil, &ConfigError{Field: ForgeCeilingField + "." + key,
				Message: fmt.Sprintf("names no repository of %s; valid: %s", remoteField, strings.Join(names, ", "))}
		}
	}
	return c, nil
}

// appIDPattern is a GitHub App's ID.
var appIDPattern = regexp.MustCompile(`^[1-9][0-9]*$`)

// parseRemoteForgeApp reads environment.remote.forge_app. Absent, it is
// nil.
func parseRemoteForgeApp(value any) (*ForgeApp, error) {
	const field = remoteField + ".forge_app"
	if value == nil {
		return nil, nil
	}
	m, ok := value.(map[string]any)
	if !ok {
		return nil, typeError(field, "mapping", value)
	}
	if err := refuseUnknownKeys(m, field, []string{"app_id", "private_key_file", "api_url"}); err != nil {
		return nil, err
	}
	app := &ForgeApp{}
	switch id := m["app_id"].(type) {
	case nil:
		return nil, &ConfigError{Field: field + ".app_id", Message: "is required: the GitHub App's ID"}
	case string:
		app.AppID = strings.TrimSpace(id)
	case int:
		app.AppID = strconv.Itoa(id)
	default:
		return nil, typeError(field+".app_id", "string or integer", id)
	}
	if !appIDPattern.MatchString(app.AppID) {
		return nil, &ConfigError{Field: field + ".app_id", Message: fmt.Sprintf("must be the App's numeric ID, got %q", app.AppID)}
	}
	key, err := requiredString(m, "private_key_file", field+".private_key_file")
	if err != nil {
		return nil, err
	}
	if !filepath.IsAbs(key) {
		return nil, &ConfigError{Field: field + ".private_key_file", Message: fmt.Sprintf("must be an absolute path, got %q", key)}
	}
	app.PrivateKeyFile = key
	api, present, err := requireStringField(m, "api_url", field+".api_url")
	if err != nil {
		return nil, err
	}
	if present {
		if err := checkServiceURL(api, field+".api_url"); err != nil {
			return nil, err
		}
		app.APIURL = api
	}
	return app, nil
}

// parseRemoteForgeGate reads environment.remote.forge_gate. Absent, it
// is nil.
func parseRemoteForgeGate(value any) (*ForgeGate, error) {
	const field = remoteField + ".forge_gate"
	if value == nil {
		return nil, nil
	}
	m, ok := value.(map[string]any)
	if !ok {
		return nil, typeError(field, "mapping", value)
	}
	if err := refuseUnknownKeys(m, field, []string{"url"}); err != nil {
		return nil, err
	}
	u, err := requiredString(m, "url", field+".url")
	if err != nil {
		return nil, err
	}
	if err := checkServiceURL(u, field+".url"); err != nil {
		return nil, err
	}
	return &ForgeGate{URL: u}, nil
}

// checkServiceURL refuses a URL that is not absolute http or https, or
// that holds user information.
func checkServiceURL(raw, field string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return &ConfigError{Field: field, Message: fmt.Sprintf("must be an absolute http or https URL without user information, got %q", raw)}
	}
	return nil
}

// parseRemoteFlows reads environment.remote.flows: a URL for each of
// [RemoteFlows], and nothing else.
func parseRemoteFlows(value any) (map[string]string, error) {
	const field = remoteField + ".flows"
	var m map[string]any
	if value != nil {
		var ok bool
		if m, ok = value.(map[string]any); !ok {
			return nil, typeError(field, "mapping", value)
		}
	}
	for key := range m {
		if !slices.Contains(RemoteFlows, key) {
			return nil, &ConfigError{Field: field + "." + key, Message: "unknown flow; valid: " + strings.Join(RemoteFlows, ", ")}
		}
	}
	out := make(map[string]string, len(RemoteFlows))
	for _, flow := range RemoteFlows {
		flowField := field + "." + flow
		raw, exists := m[flow]
		if !exists || raw == nil {
			return nil, &ConfigError{Field: flowField + ".url", Message: "is required: each data-plane flow needs the URL a worker reaches it at"}
		}
		entry, ok := raw.(map[string]any)
		if !ok {
			return nil, typeError(flowField, "mapping", raw)
		}
		if err := refuseUnknownKeys(entry, flowField, []string{"url"}); err != nil {
			return nil, err
		}
		u, err := requiredString(entry, "url", flowField+".url")
		if err != nil {
			return nil, err
		}
		parsed, err := url.Parse(u)
		if err != nil || parsed.Host == "" || !slices.Contains([]string{"http", "https", "ws", "wss"}, parsed.Scheme) || parsed.User != nil {
			return nil, &ConfigError{Field: flowField + ".url", Message: fmt.Sprintf("must be an absolute http, https, ws or wss URL without credentials, got %q", u)}
		}
		out[flow] = u
	}
	return out, nil
}
