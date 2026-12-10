package config

import (
	"errors"
	"math"
	"reflect"
	"testing"
)

// A resource axis of requires takes a flat scalar, which normalizes to
// min == max, or {min, max} bounds, and refuses the rest.
func TestRemoteRequirementsBounds(t *testing.T) {
	t.Parallel()

	cases := map[string]struct {
		raw  map[string]any
		want RemoteRequirements
	}{
		"flat CPU, memory and disk": {
			map[string]any{"capabilities": []any{"nested"}, "cpu": 4, "mem_gib": 8, "disk_gib": 20},
			RemoteRequirements{Capabilities: []string{"nested"}, CPU: Bound(4), MemGiB: Bound(8), DiskGiB: Bound(20)},
		},
		"independent bounds": {
			map[string]any{
				"cpu":      map[string]any{"min": 2, "max": 12},
				"mem_gib":  map[string]any{"min": 4.5, "max": 24},
				"disk_gib": map[string]any{"min": 10, "max": 40},
			},
			RemoteRequirements{CPU: Bounds{Min: 2, Max: 12}, MemGiB: Bounds{Min: 4.5, Max: 24}, DiskGiB: Bounds{Min: 10, Max: 40}},
		},
		"flat and bounded on different axes": {
			map[string]any{"cpu": 4, "mem_gib": map[string]any{"min": 8, "max": 64}, "disk_gib": "20"},
			RemoteRequirements{CPU: Bound(4), MemGiB: Bounds{Min: 8, Max: 64}, DiskGiB: Bound(20)},
		},
		"a bound whose ends are equal": {
			map[string]any{"cpu": map[string]any{"min": 4, "max": 4}},
			RemoteRequirements{CPU: Bound(4)},
		},
		"an absent axis is zero, flat": {
			map[string]any{"mem_gib": 4},
			RemoteRequirements{MemGiB: Bound(4)},
		},
		"capability predicates leave the axes alone": {
			map[string]any{
				"capabilities": []any{"nested", "gpu", "prod", "arm64"},
				"cpu":          map[string]any{"min": 1, "max": 2},
			},
			RemoteRequirements{Capabilities: []string{"nested", "gpu", "prod", "arm64"}, CPU: Bounds{Min: 1, Max: 2}},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg, err := NewServiceConfig(remoteRaw(map[string]any{"requires": tc.raw}))
			if err != nil {
				t.Fatalf("NewServiceConfig() error = %v", err)
			}
			if got := cfg.Environment.Remote.Requires; !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("requires = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// A bound that is no bound is refused, naming its path.
func TestRemoteRequirementsRefuseInvalidBounds(t *testing.T) {
	t.Parallel()

	cases := map[string]struct {
		requires map[string]any
		field    string
	}{
		"negative min":     {map[string]any{"cpu": map[string]any{"min": -1, "max": 4}}, "environment.remote.requires.cpu"},
		"negative max":     {map[string]any{"mem_gib": map[string]any{"min": 1, "max": -2}}, "environment.remote.requires.mem_gib"},
		"max below min":    {map[string]any{"disk_gib": map[string]any{"min": 10, "max": 4}}, "environment.remote.requires.disk_gib"},
		"negative flat":    {map[string]any{"cpu": -1}, "environment.remote.requires.cpu"},
		"min not a number": {map[string]any{"cpu": map[string]any{"min": "two", "max": 4}}, "environment.remote.requires.cpu.min"},
		"no max":           {map[string]any{"cpu": map[string]any{"min": 2}}, "environment.remote.requires.cpu.max"},
		"no min":           {map[string]any{"cpu": map[string]any{"max": 2}}, "environment.remote.requires.cpu.min"},
		"unknown key":      {map[string]any{"cpu": map[string]any{"min": 1, "max": 2, "hard": true}}, "environment.remote.requires.cpu.hard"},
		"not a bound":      {map[string]any{"cpu": []any{1, 2}}, "environment.remote.requires.cpu"},
		"nan flat":         {map[string]any{"cpu": math.NaN()}, "environment.remote.requires.cpu"},
		"inf flat":         {map[string]any{"mem_gib": math.Inf(1)}, "environment.remote.requires.mem_gib"},
		"nan string":       {map[string]any{"cpu": "NaN"}, "environment.remote.requires.cpu"},
		"inf bound max":    {map[string]any{"disk_gib": map[string]any{"min": 1, "max": "+Inf"}}, "environment.remote.requires.disk_gib"},
		"nan bound min":    {map[string]any{"cpu": map[string]any{"min": math.NaN(), "max": 4}}, "environment.remote.requires.cpu"},
		"nested not bool":  {map[string]any{"nested": "yes"}, "environment.remote.requires.nested"},
		"gpu empty string": {map[string]any{"gpu": ""}, "environment.remote.requires.gpu"},
		"gpu int":          {map[string]any{"gpu": 1}, "environment.remote.requires.gpu"},
		"vram negative":    {map[string]any{"gpu_vram_gib": -1}, "environment.remote.requires.gpu_vram_gib"},
		"vram nan":         {map[string]any{"gpu_vram_gib": "NaN"}, "environment.remote.requires.gpu_vram_gib"},
		"vram inf":         {map[string]any{"gpu_vram_gib": math.Inf(1)}, "environment.remote.requires.gpu_vram_gib"},
		"gpu false vram":   {map[string]any{"gpu": false, "gpu_vram_gib": 8}, "environment.remote.requires.gpu"},
		"gpu false arch":   {map[string]any{"gpu": false, "gpu_arch": "sm_89"}, "environment.remote.requires.gpu"},
		"gpu_arch empty":   {map[string]any{"gpu_arch": ""}, "environment.remote.requires.gpu_arch"},
		"os empty":         {map[string]any{"os": ""}, "environment.remote.requires.os"},
		"arch not string":  {map[string]any{"arch": 64}, "environment.remote.requires.arch"},
		"deploy_env space": {map[string]any{"deploy_env": " prod"}, "environment.remote.requires.deploy_env"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := NewServiceConfig(remoteRaw(map[string]any{"requires": tc.requires}))
			var ce *ConfigError
			if !errors.As(err, &ce) || ce.Field != tc.field {
				t.Fatalf("error = %v, want a ConfigError on %s", err, tc.field)
			}
		})
	}
}

// A requirement built rather than read is held to the same rule.
func TestRemoteRequirementsValidate(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		req   RemoteRequirements
		field string
	}{
		"a bound":         {RemoteRequirements{CPU: Bounds{Min: 2, Max: 12}}, ""},
		"a flat scalar":   {RemoteRequirements{CPU: Bound(4), MemGiB: Bound(8)}, ""},
		"max below min":   {RemoteRequirements{MemGiB: Bounds{Min: 8, Max: 2}}, "environment.remote.requires.mem_gib"},
		"a negative axis": {RemoteRequirements{DiskGiB: Bounds{Min: -1}}, "environment.remote.requires.disk_gib"},
		"nan axis":        {RemoteRequirements{CPU: Bounds{Min: math.NaN(), Max: 1}}, "environment.remote.requires.cpu"},
		"inf axis":        {RemoteRequirements{MemGiB: Bounds{Min: 1, Max: math.Inf(1)}}, "environment.remote.requires.mem_gib"},
		"bad vram":        {RemoteRequirements{Predicates: &RemotePredicates{GPUVRAMGiB: new(-2.0)}}, "environment.remote.requires.gpu_vram_gib"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := tc.req.Validate()
			var ce *ConfigError
			if tc.field == "" {
				if err != nil {
					t.Fatalf("Validate() = %v", err)
				}
				return
			}
			if !errors.As(err, &ce) || ce.Field != tc.field {
				t.Fatalf("Validate() = %v, want a ConfigError on %s", err, tc.field)
			}
		})
	}
}

// A repository's requirements and a job profile's take the same bounds.
func TestRemoteBoundsInRepositoriesAndProfiles(t *testing.T) {
	t.Parallel()

	cfg, err := NewServiceConfig(remoteRaw(map[string]any{
		"repositories": []any{map[string]any{
			"name": "homelab", "url": "https://example.com/o/homelab.git", "base": "main",
			"requires": map[string]any{"capabilities": []any{"nested"}, "cpu": map[string]any{"min": 2, "max": 12}},
		}},
		"default_repository": "homelab",
		"profiles": map[string]any{
			"big": map[string]any{"requires": map[string]any{"mem_gib": map[string]any{"min": 8, "max": 64}}},
		},
	}))
	if err != nil {
		t.Fatalf("NewServiceConfig() error = %v", err)
	}
	if got := *cfg.Environment.Remote.Repository.Requires; !reflect.DeepEqual(got, RemoteRequirements{
		Capabilities: []string{"nested"}, CPU: Bounds{Min: 2, Max: 12}}) {
		t.Fatalf("repository requires = %+v", got)
	}
	if got := cfg.Environment.Remote.Profiles["big"].Requires; !reflect.DeepEqual(got, RemoteRequirements{MemGiB: Bounds{Min: 8, Max: 64}}) {
		t.Fatalf("profile requires = %+v", got)
	}
	for name, raw := range map[string]map[string]any{
		"repository": {"repositories": []any{map[string]any{
			"name": "h", "url": "https://example.com/h.git", "base": "main",
			"requires": map[string]any{"cpu": map[string]any{"min": 8, "max": 2}}}}},
		"profile": {"profiles": map[string]any{
			"p": map[string]any{"requires": map[string]any{"disk_gib": map[string]any{"min": -1, "max": 2}}}}},
	} {
		if _, err := NewServiceConfig(remoteRaw(raw)); err == nil {
			t.Fatalf("%s: invalid bounds accepted", name)
		}
	}
}

func TestRemoteRequirementsStructuredPredicatesAndSchemaWarnings(t *testing.T) {
	t.Parallel()

	yes := true
	raw := remoteRaw(map[string]any{
		"requires": map[string]any{
			"capabilities": []any{"smolvm"},
			"nested":       true,
			"gpu":          "rtx-4090",
			"gpu_vram_gib": 24,
			"gpu_arch":     "sm_89",
			"os":           "linux",
			"arch":         "x86_64",
			"deploy_env":   "prod",
			"cpu":          map[string]any{"min": 2, "max": 12},
			"mem_gib":      8,
			"disk_gib":     map[string]any{"min": 10, "max": 40},
		},
	})
	cfg, err := NewServiceConfig(raw)
	if err != nil {
		t.Fatalf("NewServiceConfig() error = %v", err)
	}
	want := RemoteRequirements{
		Capabilities: []string{"smolvm"},
		Predicates: &RemotePredicates{
			Nested:     &yes,
			GPU:        &yes,
			GPUModel:   "rtx-4090",
			GPUVRAMGiB: new(24.0),
			GPUArch:    "sm_89",
			OS:         "linux",
			Arch:       "x86_64",
			DeployEnv:  "prod",
		},
		CPU:     Bounds{Min: 2, Max: 12},
		MemGiB:  Bound(8),
		DiskGiB: Bounds{Min: 10, Max: 40},
	}
	if !reflect.DeepEqual(cfg.Environment.Remote.Requires, want) {
		t.Fatalf("requires = %+v, want %+v", cfg.Environment.Remote.Requires, want)
	}
	if ws := ValidateFrontMatter(raw, cfg); len(ws) != 0 {
		t.Fatalf("ValidateFrontMatter(structured predicates + bounds + flat) = %+v, want 0 warnings", ws)
	}

	flatRaw := remoteRaw(map[string]any{
		"requires": map[string]any{"cpu": 4, "mem_gib": 8, "disk_gib": 20, "gpu": true},
	})
	flatCfg, err := NewServiceConfig(flatRaw)
	if err != nil {
		t.Fatalf("NewServiceConfig(flat) error = %v", err)
	}
	if ws := ValidateFrontMatter(flatRaw, flatCfg); len(ws) != 0 {
		t.Fatalf("ValidateFrontMatter(flat scalar requires) = %+v, want 0 warnings", ws)
	}

	badMap := remoteRaw(map[string]any{
		"requires": map[string]any{"cpu": map[string]any{"min": 2, "max": 12, "extra": 1}},
	})
	if ws := ValidateFrontMatter(badMap, flatCfg); len(ws) != 1 || ws[0].Field != "environment.remote.requires.cpu.extra" {
		t.Fatalf("ValidateFrontMatter(unknown bound key) = %+v, want warning on extra", ws)
	}
}
