package config

import (
	"errors"
	"maps"
	"reflect"
	"strings"
	"testing"

	"github.com/sortie-ai/sortie/internal/egress"
	"github.com/sortie-ai/sortie/internal/forge"
)

func remoteFlowsRaw() map[string]any {
	out := map[string]any{}
	for _, f := range RemoteFlows {
		out[f] = map[string]any{"url": "https://edge.example/" + f}
	}
	return out
}

func remoteFlowsWant() map[string]string {
	out := map[string]string{}
	for _, f := range RemoteFlows {
		out[f] = "https://edge.example/" + f
	}
	return out
}

func remoteRaw(extra map[string]any) map[string]any {
	remote := map[string]any{"image": "ghcr.io/ortusnova/agent:1", "flows": remoteFlowsRaw()}
	maps.Copy(remote, extra)
	return map[string]any{"environment": map[string]any{"kind": "remote", "remote": remote}}
}

func TestEnvironmentConfig_Remote(t *testing.T) {
	t.Parallel()

	raw := remoteRaw(map[string]any{
		"requires": map[string]any{"capabilities": []any{"nested", "x86_64"}, "cpu": 2, "mem_gib": 7.5, "disk_gib": 40},
		"backend":  "firecracker",
		"credentials": []any{map[string]any{
			"name": "anthropic", "env": "ANTHROPIC_API_KEY", "hosts": []any{"api.anthropic.com"}, "header": "x-api-key",
		}},
		"lease_ttl_ms": 30000,
		"deploy_env":   "dev",
	})
	raw["worker"] = map[string]any{"identity_header": "X-Forwarded-User"}
	cfg, err := NewServiceConfig(raw)
	if err != nil {
		t.Fatalf("NewServiceConfig() error = %v", err)
	}
	want := RemoteConfig{
		IdentityHeader: "X-Forwarded-User",
		Requires:       RemoteRequirements{Capabilities: []string{"nested", "x86_64"}, CPU: Bound(2), MemGiB: Bound(7.5), DiskGiB: Bound(40)},
		Backend:        "firecracker",
		Image:          "ghcr.io/ortusnova/agent:1",
		Credentials:    []RemoteCredential{{Name: "anthropic", Env: "ANTHROPIC_API_KEY", Hosts: []string{"api.anthropic.com"}, Header: "x-api-key"}},
		Flows:          remoteFlowsWant(),
		LeaseTTLMS:     30000,
		DeployEnv:      "dev",
		Egress:         egress.Empty(),
	}
	if cfg.Environment.Kind != EnvironmentKindRemote || !reflect.DeepEqual(cfg.Environment.Remote, want) {
		t.Fatalf("Environment = %+v, want remote %+v", cfg.Environment, want)
	}
}

func TestEnvironmentConfig_RemoteDefaults(t *testing.T) {
	t.Parallel()

	cfg, err := NewServiceConfig(remoteRaw(nil))
	if err != nil {
		t.Fatalf("NewServiceConfig() error = %v", err)
	}
	want := RemoteConfig{IdentityHeader: "X-Sortie-Worker-Identity", Backend: "smolvm", Image: "ghcr.io/ortusnova/agent:1",
		Flows: remoteFlowsWant(), LeaseTTLMS: 60000, Egress: egress.Empty()}
	if !reflect.DeepEqual(cfg.Environment.Remote, want) {
		t.Fatalf("Remote = %+v, want %+v", cfg.Environment.Remote, want)
	}
}

func TestEnvironmentConfig_RemoteRejects(t *testing.T) {
	t.Parallel()

	withoutFlow := remoteFlowsRaw()
	delete(withoutFlow, "usage")
	extraFlow := remoteFlowsRaw()
	extraFlow["git"] = map[string]any{"url": "https://edge.example/git"}
	badURL := remoteFlowsRaw()
	badURL["egress"] = map[string]any{"url": "edge.example:3128"}
	withUser := remoteFlowsRaw()
	withUser["bundles"] = map[string]any{"url": "https://u:p@edge.example/b"}
	for name, tc := range map[string]struct {
		raw   map[string]any
		field string
	}{
		"ssh hosts": {map[string]any{
			"environment": remoteRaw(nil)["environment"],
			"worker":      map[string]any{"ssh_hosts": []any{"h"}},
		}, "environment.kind"},
		"bad header": {map[string]any{
			"environment": remoteRaw(nil)["environment"],
			"worker":      map[string]any{"identity_header": "X: y"},
		}, "worker.identity_header"},
		"no image":            {map[string]any{"environment": map[string]any{"kind": "remote", "remote": map[string]any{"flows": remoteFlowsRaw()}}}, "environment.remote.image"},
		"no flows":            {map[string]any{"environment": map[string]any{"kind": "remote", "remote": map[string]any{"image": "i"}}}, "environment.remote.flows.stdio.url"},
		"missing flow":        {remoteRaw(map[string]any{"flows": withoutFlow}), "environment.remote.flows.usage.url"},
		"unknown flow":        {remoteRaw(map[string]any{"flows": extraFlow}), "environment.remote.flows.git"},
		"relative flow url":   {remoteRaw(map[string]any{"flows": badURL}), "environment.remote.flows.egress.url"},
		"flow url with user":  {remoteRaw(map[string]any{"flows": withUser}), "environment.remote.flows.bundles.url"},
		"negative cpu":        {remoteRaw(map[string]any{"requires": map[string]any{"cpu": -1}}), "environment.remote.requires.cpu"},
		"mem not a number":    {remoteRaw(map[string]any{"requires": map[string]any{"mem_gib": "8G"}}), "environment.remote.requires.mem_gib"},
		"old cpus key":        {remoteRaw(map[string]any{"requires": map[string]any{"cpus": 2}}), "environment.remote.requires.cpus"},
		"requires not a map":  {remoteRaw(map[string]any{"requires": []any{"linux"}}), "environment.remote.requires"},
		"capability not text": {remoteRaw(map[string]any{"requires": map[string]any{"capabilities": []any{1}}}), "environment.remote.requires.capabilities[0]"},
		"empty backend":       {remoteRaw(map[string]any{"backend": ""}), "environment.remote.backend"},
		"zero lease":          {remoteRaw(map[string]any{"lease_ttl_ms": 0}), "environment.remote.lease_ttl_ms"},
		"empty deploy_env":    {remoteRaw(map[string]any{"deploy_env": ""}), "environment.remote.deploy_env"},
		"spaced deploy_env":   {remoteRaw(map[string]any{"deploy_env": " dev"}), "environment.remote.deploy_env"},
		"deploy_env not text": {remoteRaw(map[string]any{"deploy_env": 7}), "environment.remote.deploy_env"},
		"credential no hosts": {remoteRaw(map[string]any{"credentials": []any{map[string]any{"name": "a", "env": "A"}}}), "environment.remote.credentials[0].hosts"},
		"credential file":     {remoteRaw(map[string]any{"credentials": []any{map[string]any{"name": "a", "env": "A", "hosts": []any{"h.example"}, "file": "/t"}}}), "environment.remote.credentials[0].file"},
		"credential command":  {remoteRaw(map[string]any{"credentials": []any{map[string]any{"name": "a", "env": "A", "hosts": []any{"h.example"}, "command": "t"}}}), "environment.remote.credentials[0].command"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := NewServiceConfig(tc.raw)
			var ce *ConfigError
			if !errors.As(err, &ce) || ce.Field != tc.field {
				t.Fatalf("error = %v, want a ConfigError on %s", err, tc.field)
			}
		})
	}
}

// remoteRepositoriesRaw is the remote block of a homelab story and a
// Sortie story at once: homelab runs in its own image on a worker that
// declares nested, sortie is the default, and a third repository is
// closed to dispatch.
func remoteRepositoriesRaw() map[string]any {
	return remoteRaw(map[string]any{
		"repositories": []any{
			map[string]any{
				"name": "homelab", "url": "https://example.com/o/homelab.git", "base": "trunk",
				"provider": "github", "project": "o/homelab", "image": "ghcr.io/ortusnova/homelab:1",
				"requires": map[string]any{"capabilities": []any{"nested"}, "cpu": 4},
			},
			map[string]any{
				"name": "sortie", "url": "https://example.com/o/sortie.git", "base": "main",
				"provider": "github", "project": "o/sortie", "image": "ghcr.io/ortusnova/sortie:1",
			},
			map[string]any{"name": "attic", "url": "https://example.com/o/attic.git", "base": "main", "dispatch": false},
		},
		"default_repository": "sortie",
	})
}

// remote-runs: each repository decides its job's seed, image and
// requirements, and the default takes an issue that names none.
func TestEnvironmentConfig_RemoteRepositories(t *testing.T) {
	t.Parallel()

	cfg, err := NewServiceConfig(remoteRepositoriesRaw())
	if err != nil {
		t.Fatalf("NewServiceConfig() error = %v", err)
	}
	rc := cfg.Environment.Remote
	if rc.DefaultRepository != "sortie" || rc.Repository == nil || rc.Repository.Name != "sortie" {
		t.Fatalf("default = %q, Repository = %+v, want sortie", rc.DefaultRepository, rc.Repository)
	}
	set := cfg.Environment.RepositorySet()
	if got := set.RepositoryNames(); !reflect.DeepEqual(got, []string{"homelab", "sortie", "attic"}) {
		t.Fatalf("RepositoryNames() = %v", got)
	}

	homelab, err := set.DispatchRepository([]string{"sortie-repository:homelab"})
	if err != nil {
		t.Fatalf("DispatchRepository(homelab) error = %v", err)
	}
	want := Repository{
		Name: "homelab", URL: "https://example.com/o/homelab.git", Base: "trunk", BranchPrefix: defaultRepoBranchPrefix,
		Provider: "github", Project: "o/homelab", MaxBundleMiB: defaultRepoMaxBundleMiB,
		Image: "ghcr.io/ortusnova/homelab:1", Requires: &RemoteRequirements{Capabilities: []string{"nested"}, CPU: Bound(4)},
	}
	if !reflect.DeepEqual(*homelab, want) {
		t.Errorf("homelab = %+v, want %+v", *homelab, want)
	}
	if rc.JobImage(homelab) != "ghcr.io/ortusnova/homelab:1" || !reflect.DeepEqual(rc.JobRequires(homelab).Capabilities, []string{"nested"}) {
		t.Errorf("homelab job: image %q requires %+v", rc.JobImage(homelab), rc.JobRequires(homelab))
	}

	sortie, err := set.DispatchRepository(nil)
	if err != nil || sortie.Name != "sortie" {
		t.Fatalf("DispatchRepository(no label) = %+v, %v, want sortie", sortie, err)
	}
	if rc.JobImage(sortie) != "ghcr.io/ortusnova/sortie:1" || !reflect.DeepEqual(rc.JobRequires(sortie), RemoteRequirements{}) {
		t.Errorf("sortie job: image %q requires %+v, want its own image and the block's requirements", rc.JobImage(sortie), rc.JobRequires(sortie))
	}

	if _, err := set.DispatchRepository([]string{"sortie-repository:attic"}); !errors.Is(err, ErrNotDispatched) {
		t.Errorf("DispatchRepository(attic) error = %v, want ErrNotDispatched", err)
	}
	if got := cfg.Environment.RepositoryField(0); got != "environment.remote.repositories[0]" {
		t.Errorf("RepositoryField(0) = %q", got)
	}
	for _, w := range ValidateFrontMatter(remoteRepositoriesRaw(), ServiceConfig{}) {
		if strings.Contains(w.Field, "repositor") {
			t.Errorf("unexpected warning %+v", w)
		}
	}
}

// The block's image is required only for a repository without its own.
func TestEnvironmentConfig_RemoteImageFallsBack(t *testing.T) {
	t.Parallel()

	own := map[string]any{"name": "a", "url": "u", "base": "main", "image": "ghcr.io/o/a:1"}
	cfg, err := NewServiceConfig(map[string]any{"environment": map[string]any{"kind": "remote", "remote": map[string]any{
		"flows": remoteFlowsRaw(), "repositories": []any{own}, "default_repository": "a",
	}}})
	if err != nil {
		t.Fatalf("NewServiceConfig() error = %v", err)
	}
	if rc := cfg.Environment.Remote; rc.Image != "" || rc.JobImage(rc.Repository) != "ghcr.io/o/a:1" {
		t.Errorf("image %q, job image %q", rc.Image, rc.JobImage(rc.Repository))
	}

	cfg, err = NewServiceConfig(remoteRaw(map[string]any{"repository": map[string]any{"url": "u", "base": "main"}}))
	if err != nil {
		t.Fatalf("NewServiceConfig() error = %v", err)
	}
	if rc := cfg.Environment.Remote; rc.JobImage(rc.Repository) != "ghcr.io/ortusnova/agent:1" || len(rc.Repositories) != 1 || rc.DefaultRepository != "" {
		t.Errorf("single repository block: %+v", rc)
	}
}

// remote-runs: A key the remote kind does not run. A key environment.remote
// does not know, at any depth, fails validation naming the key.
func TestEnvironmentConfig_RemoteRefusesUnknownKeys(t *testing.T) {
	t.Parallel()

	repo := func(extra map[string]any) map[string]any {
		r := map[string]any{"name": "a", "url": "u", "base": "main"}
		maps.Copy(r, extra)
		return r
	}
	extraFlow := remoteFlowsRaw()
	extraFlow["stdio"] = map[string]any{"url": "https://edge.example/stdio", "token": "t"}
	noImage := map[string]any{"environment": map[string]any{"kind": "remote", "remote": map[string]any{
		"flows": remoteFlowsRaw(), "repositories": []any{repo(map[string]any{"image": "i"}), repo(map[string]any{"name": "b"})},
	}}}
	closed := repo(map[string]any{"dispatch": false})
	for name, tc := range map[string]struct {
		raw   map[string]any
		field string
	}{
		"pass_env":              {remoteRaw(map[string]any{"pass_env": []any{"HOME"}}), "environment.remote.pass_env"},
		"allow_hosts":           {remoteRaw(map[string]any{"allow_hosts": []any{"example.com"}}), "environment.remote.allow_hosts"},
		"smolvm key":            {remoteRaw(map[string]any{"pack": "/p"}), "environment.remote.pack"},
		"repository entry key":  {remoteRaw(map[string]any{"repositories": []any{repo(map[string]any{"pass_env": []any{"A"}})}}), "environment.remote.repositories[0].pass_env"},
		"single block key":      {remoteRaw(map[string]any{"repository": repo(map[string]any{"mounts": []any{}})}), "environment.remote.repository.mounts"},
		"repository requires":   {remoteRaw(map[string]any{"repositories": []any{repo(map[string]any{"requires": map[string]any{"gpu": 1}})}}), "environment.remote.repositories[0].requires.gpu"},
		"credential key":        {remoteRaw(map[string]any{"credentials": []any{map[string]any{"name": "a", "env": "A", "hosts": []any{"h.example"}, "value": "x"}}}), "environment.remote.credentials[0].value"},
		"flow key":              {remoteRaw(map[string]any{"flows": extraFlow}), "environment.remote.flows.stdio.token"},
		"repository image":      {noImage, "environment.remote.image"},
		"empty repo image":      {remoteRaw(map[string]any{"repositories": []any{repo(map[string]any{"image": ""})}}), "environment.remote.repositories[0].image"},
		"single block dispatch": {remoteRaw(map[string]any{"repository": repo(map[string]any{"dispatch": false})}), "environment.remote.repository.dispatch"},
		"closed default":        {remoteRaw(map[string]any{"repositories": []any{closed}, "default_repository": "a"}), "environment.remote.default_repository"},
		"unlisted default":      {remoteRaw(map[string]any{"repositories": []any{repo(nil)}, "default_repository": "b"}), "environment.remote.default_repository"},
		"both forms":            {remoteRaw(map[string]any{"repositories": []any{repo(nil)}, "repository": repo(nil)}), "environment.remote.repositories"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := NewServiceConfig(tc.raw)
			var ce *ConfigError
			if !errors.As(err, &ce) || ce.Field != tc.field {
				t.Fatalf("error = %v, want a ConfigError on %s", err, tc.field)
			}
		})
	}
}

// remote-runs: A key the remote kind does not run. A workspace hook under
// the remote kind fails validation naming the hook; the other kinds keep
// their hooks.
func TestEnvironmentConfig_RemoteRefusesHooks(t *testing.T) {
	t.Parallel()

	for _, hook := range []string{"after_create", "before_run", "after_run", "before_remove"} {
		raw := remoteRaw(nil)
		raw["hooks"] = map[string]any{hook: "make setup", "timeout_ms": 1000}
		_, err := NewServiceConfig(raw)
		var ce *ConfigError
		if !errors.As(err, &ce) || ce.Field != "hooks."+hook {
			t.Errorf("%s: error = %v, want a ConfigError on hooks.%s", hook, err, hook)
		}
	}

	raw := remoteRaw(nil)
	raw["hooks"] = map[string]any{"timeout_ms": 1000}
	if _, err := NewServiceConfig(raw); err != nil {
		t.Errorf("hooks.timeout_ms alone: error = %v, want none", err)
	}
	if _, err := NewServiceConfig(map[string]any{"hooks": map[string]any{"after_create": "make setup"}}); err != nil {
		t.Errorf("hook under the local kind: error = %v, want none", err)
	}
}

// job-egress-policy: The harness's hosts are declared once in the
// workflow, in the format of the repository's file, and a malformed list
// is refused naming its entry.
func TestEnvironmentConfig_RemoteEgress(t *testing.T) {
	t.Parallel()

	cfg, err := NewServiceConfig(remoteRaw(map[string]any{"egress": map[string]any{
		"version": 1,
		"hosts":   []any{map[string]any{"host": "models.opencode.ai", "reason": "the agent harness's models"}},
	}}))
	if err != nil {
		t.Fatalf("NewServiceConfig() error = %v", err)
	}
	want := egress.Policy{Hosts: []egress.Host{{Host: "models.opencode.ai", Reason: "the agent harness's models"}},
		UDP: []egress.UDP{}, Private: []egress.Private{}}
	if !reflect.DeepEqual(cfg.Environment.Remote.Egress, want) {
		t.Errorf("Egress = %+v, want %+v", cfg.Environment.Remote.Egress, want)
	}

	for name, tc := range map[string]struct {
		value any
		field string
		msg   string
	}{
		"a host with no reason": {map[string]any{"version": 1, "hosts": []any{map[string]any{"host": "models.opencode.ai"}}},
			"environment.remote.egress.hosts[0].reason", "is required"},
		"a host with a port": {map[string]any{"version": 1, "hosts": []any{map[string]any{"host": "ghcr.io:443", "reason": "images"}}},
			"environment.remote.egress.hosts[0].host", "has a port"},
		"an unknown key": {map[string]any{"version": 1, "hosts": []any{}, "ports": []any{443}},
			"environment.remote.egress.ports", "unknown key"},
		"not a mapping": {"models.opencode.ai", "environment.remote.egress", "must be a mapping"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := NewServiceConfig(remoteRaw(map[string]any{"egress": tc.value}))
			var cerr *ConfigError
			if !errors.As(err, &cerr) || cerr.Field != tc.field || !strings.Contains(cerr.Message, tc.msg) {
				t.Errorf("NewServiceConfig() error = %v, want %s: %s", err, tc.field, tc.msg)
			}
		})
	}
}

// environment.remote.profiles names job profiles: each requires what a
// worker must declare and may name its own image.
func TestEnvironmentConfig_RemoteProfiles(t *testing.T) {
	t.Parallel()

	cfg, err := NewServiceConfig(remoteRaw(map[string]any{"profiles": map[string]any{
		"nested": map[string]any{"image": "live-proof.smolmachine",
			"requires": map[string]any{"capabilities": []any{"nested"}, "cpu": 4, "mem_gib": 8, "disk_gib": 40}},
		"bare": map[string]any{"requires": map[string]any{"cpu": 2}},
	}}))
	if err != nil {
		t.Fatalf("NewServiceConfig() error = %v", err)
	}
	want := map[string]JobProfile{
		"nested": {Image: "live-proof.smolmachine", Requires: RemoteRequirements{Capabilities: []string{"nested"}, CPU: Bound(4), MemGiB: Bound(8), DiskGiB: Bound(40)}},
		"bare":   {Requires: RemoteRequirements{CPU: Bound(2)}},
	}
	if !reflect.DeepEqual(cfg.Environment.Remote.Profiles, want) {
		t.Fatalf("Profiles = %+v, want %+v", cfg.Environment.Remote.Profiles, want)
	}
	if p, ok := cfg.Environment.Remote.JobProfile("nested"); !ok || p.Image != "live-proof.smolmachine" {
		t.Errorf("JobProfile(nested) = %+v, %v", p, ok)
	}
	if _, ok := cfg.Environment.Remote.JobProfile(""); ok {
		t.Error("the empty name is a profile")
	}

	for name, tc := range map[string]struct {
		profiles any
		field    string
	}{
		"not a map":     {[]any{"nested"}, "environment.remote.profiles"},
		"bad name":      {map[string]any{"Nested": map[string]any{"requires": map[string]any{}}}, "environment.remote.profiles.Nested"},
		"entry not map": {map[string]any{"nested": "x"}, "environment.remote.profiles.nested"},
		"no requires":   {map[string]any{"nested": map[string]any{"image": "i"}}, "environment.remote.profiles.nested.requires"},
		"empty image":   {map[string]any{"nested": map[string]any{"image": "", "requires": map[string]any{}}}, "environment.remote.profiles.nested.image"},
		"unknown key":   {map[string]any{"nested": map[string]any{"requires": map[string]any{}, "flows": map[string]any{}}}, "environment.remote.profiles.nested.flows"},
		"bad requires":  {map[string]any{"nested": map[string]any{"requires": map[string]any{"cpu": -1}}}, "environment.remote.profiles.nested.requires.cpu"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := NewServiceConfig(remoteRaw(map[string]any{"profiles": tc.profiles}))
			var ce *ConfigError
			if !errors.As(err, &ce) || ce.Field != tc.field {
				t.Fatalf("error = %v, want a ConfigError on %s", err, tc.field)
			}
		})
	}
}

// forge-access: The platform caps each repository's access. The ceiling
// is read by repository name, and an entry naming no repository, or a
// malformed one, is refused naming it.
func TestEnvironmentConfig_RemoteForgeCeiling(t *testing.T) {
	t.Parallel()

	repos := []any{
		map[string]any{"name": "homelab", "url": "https://github.com/ortusnova/homelab.git", "base": "master"},
		map[string]any{"url": "https://github.com/ortusnova/sortie.git", "base": "plan-bench", "provider": "github", "project": "ortusnova/sortie", "name": "sortie"},
	}
	ceiling := map[string]any{"homelab": []any{
		map[string]any{"repository": "ortusnova/fleet-vm", "permissions": map[string]any{"contents": "write"}},
	}}
	cfg, err := NewServiceConfig(remoteRaw(map[string]any{"repositories": repos, "default_repository": "homelab", "forge_ceiling": ceiling}))
	if err != nil {
		t.Fatalf("NewServiceConfig() error = %v", err)
	}
	want := forge.Ceiling{"homelab": {{Repository: "ortusnova/fleet-vm", Permissions: map[string]string{"contents": "write"}}}}
	if !reflect.DeepEqual(cfg.Environment.Remote.ForgeCeiling, want) {
		t.Errorf("ForgeCeiling = %+v, want %+v", cfg.Environment.Remote.ForgeCeiling, want)
	}

	none, err := NewServiceConfig(remoteRaw(map[string]any{"repositories": repos, "default_repository": "homelab"}))
	if err != nil {
		t.Fatalf("NewServiceConfig() error = %v", err)
	}
	if none.Environment.Remote.ForgeCeiling != nil {
		t.Errorf("ForgeCeiling with none declared = %+v, want nil", none.Environment.Remote.ForgeCeiling)
	}

	for name, tc := range map[string]struct {
		value any
		field string
		msg   string
	}{
		"a repository Sortie does not run": {map[string]any{"fleet": []any{}},
			"environment.remote.forge_ceiling.fleet", "names no repository"},
		"a level above write": {map[string]any{"homelab": []any{map[string]any{"repository": "ortusnova/fleet-vm", "permissions": map[string]any{"contents": "admin"}}}},
			"environment.remote.forge_ceiling.homelab[0].permissions.contents", "must be read or write"},
		"a repository with no owner": {map[string]any{"homelab": []any{map[string]any{"repository": "fleet-vm", "permissions": map[string]any{"contents": "read"}}}},
			"environment.remote.forge_ceiling.homelab[0].repository", "has no owner"},
		"not a mapping": {[]any{"homelab"}, "environment.remote.forge_ceiling", "must be a mapping"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := NewServiceConfig(remoteRaw(map[string]any{"repositories": repos, "default_repository": "homelab", "forge_ceiling": tc.value}))
			var cerr *ConfigError
			if !errors.As(err, &cerr) || cerr.Field != tc.field || !strings.Contains(cerr.Message, tc.msg) {
				t.Errorf("NewServiceConfig() error = %v, want %s: %s", err, tc.field, tc.msg)
			}
		})
	}
}

// forge-tokens: The App and the egress gate are named in the workflow,
// and a malformed entry is refused naming it.
func TestEnvironmentConfig_RemoteForgeAppAndGate(t *testing.T) {
	t.Parallel()

	cfg, err := NewServiceConfig(remoteRaw(map[string]any{
		"forge_app":  map[string]any{"app_id": 424242, "private_key_file": "/srv/sortie/github-app.pem"},
		"forge_gate": map[string]any{"url": "http://127.0.0.1:7692"},
	}))
	if err != nil {
		t.Fatalf("NewServiceConfig() error = %v", err)
	}
	if got := cfg.Environment.Remote.ForgeApp; got == nil || got.AppID != "424242" || got.PrivateKeyFile != "/srv/sortie/github-app.pem" || got.APIURL != "" {
		t.Errorf("ForgeApp = %+v", got)
	}
	if got := cfg.Environment.Remote.ForgeGate; got == nil || got.URL != "http://127.0.0.1:7692" {
		t.Errorf("ForgeGate = %+v", got)
	}
	// Without an App, the names are the workflow's to take.
	if _, err := NewServiceConfig(remoteRaw(map[string]any{"credentials": []any{map[string]any{"name": "github-ortusnova", "env": "SORTIE_GITHUB_TOKEN_ORTUSNOVA", "hosts": []any{"api.github.com"}}}})); err != nil {
		t.Errorf("a github- credential without forge_app: %v", err)
	}
	none, err := NewServiceConfig(remoteRaw(nil))
	if err != nil || none.Environment.Remote.ForgeApp != nil || none.Environment.Remote.ForgeGate != nil {
		t.Errorf("with neither: %+v, %+v, %v", none.Environment.Remote.ForgeApp, none.Environment.Remote.ForgeGate, err)
	}

	for name, tc := range map[string]struct {
		extra map[string]any
		field string
		msg   string
	}{
		"no app id":               {map[string]any{"forge_app": map[string]any{"private_key_file": "/k.pem"}}, "environment.remote.forge_app.app_id", "is required"},
		"a named app id":          {map[string]any{"forge_app": map[string]any{"app_id": "sortie", "private_key_file": "/k.pem"}}, "environment.remote.forge_app.app_id", "numeric"},
		"a relative key":          {map[string]any{"forge_app": map[string]any{"app_id": "1", "private_key_file": "github-app.pem"}}, "environment.remote.forge_app.private_key_file", "absolute"},
		"no key":                  {map[string]any{"forge_app": map[string]any{"app_id": "1"}}, "environment.remote.forge_app.private_key_file", "required"},
		"an unknown key":          {map[string]any{"forge_app": map[string]any{"app_id": "1", "private_key_file": "/k.pem", "private_key": "PEM"}}, "environment.remote.forge_app.private_key", "unknown key"},
		"a gate with credentials": {map[string]any{"forge_gate": map[string]any{"url": "http://user:pw@127.0.0.1:7692"}}, "environment.remote.forge_gate.url", "without user information"},
		"a credential named as an owner's token": {map[string]any{"forge_app": map[string]any{"app_id": "1", "private_key_file": "/k.pem"},
			"credentials": []any{map[string]any{"name": "github-ortusnova", "env": "GH", "hosts": []any{"api.github.com"}}}}, "environment.remote.credentials[0].name", "is taken"},
		"a credential in an owner's variable": {map[string]any{"forge_app": map[string]any{"app_id": "1", "private_key_file": "/k.pem"},
			"credentials": []any{map[string]any{"name": "gh", "env": "SORTIE_GITHUB_TOKEN_ORTUSNOVA", "hosts": []any{"api.github.com"}}}}, "environment.remote.credentials[0].env", "is taken"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := NewServiceConfig(remoteRaw(tc.extra))
			var cerr *ConfigError
			if !errors.As(err, &cerr) || cerr.Field != tc.field || !strings.Contains(cerr.Message, tc.msg) {
				t.Errorf("NewServiceConfig() error = %v, want %s: %s", err, tc.field, tc.msg)
			}
		})
	}
}
