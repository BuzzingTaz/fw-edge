package engine

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// AppManifest is the app-level deployment specification at apps/<app_id>/app.json.
type AppManifest struct {
	AppID      string              `json:"app_id"`
	Env        map[string]string   `json:"env,omitempty"`
	Components []ManifestComponent `json:"components"`
}

// ManifestComponent defines placement, startup ordering, and env filtering for one service.
type ManifestComponent struct {
	Name          string              `json:"name"`
	Placement     string              `json:"placement,omitempty"` // any (default), main, each
	Nodes         []string            `json:"nodes,omitempty"`     // explicit ordered node IDs; overrides placement/count
	Count         int                 `json:"count,omitempty"`
	Env           map[string]string   `json:"env,omitempty"`
	EnvKeys       []string            `json:"env_keys,omitempty"` // if non-empty, only these top-level env keys are forwarded
	When          map[string][]string `json:"when,omitempty"`
	DependsOn     []string            `json:"depends_on,omitempty"`
	WaitReady     bool                `json:"wait_ready,omitempty"`
	ReadyTimeoutS int                 `json:"ready_timeout_s,omitempty"`
	Recreate      bool                `json:"recreate,omitempty"`
	Build         bool                `json:"build,omitempty"`
}

func validAppID(appID string) bool {
	return appID != "" && !strings.Contains(appID, "/") && !strings.Contains(appID, "\\") && appID != "." && appID != ".."
}

// LoadAppManifest reads and validates <appsDir>/<appID>/app.json.
func LoadAppManifest(appsDir, appID string) (*AppManifest, error) {
	if !validAppID(appID) {
		return nil, fmt.Errorf("invalid app_id %q", appID)
	}
	path := filepath.Join(appsDir, appID, "app.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read app manifest %s: %w", path, err)
	}

	var m AppManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("parse app manifest %s: %w", path, err)
	}
	if m.AppID == "" {
		m.AppID = appID
	} else if m.AppID != appID {
		return nil, fmt.Errorf("manifest app_id %q does not match requested %q", m.AppID, appID)
	}
	if err := validateManifest(&m); err != nil {
		return nil, err
	}
	return &m, nil
}

func validateManifest(m *AppManifest) error {
	if len(m.Components) == 0 {
		return fmt.Errorf("manifest %q defines no components", m.AppID)
	}
	seen := make(map[string]bool, len(m.Components))
	for _, c := range m.Components {
		if c.Name == "" {
			return fmt.Errorf("manifest %q has a component with empty name", m.AppID)
		}
		if seen[c.Name] {
			return fmt.Errorf("manifest %q has duplicate component %q", m.AppID, c.Name)
		}
		seen[c.Name] = true
		switch c.Placement {
		case "", "any", "main", "each":
		default:
			return fmt.Errorf("component %q has unknown placement %q", c.Name, c.Placement)
		}
		if len(c.Nodes) > 0 {
			seenNodes := make(map[string]bool, len(c.Nodes))
			for _, raw := range c.Nodes {
				id := strings.TrimSpace(raw)
				if id == "" {
					return fmt.Errorf("component %q has an empty node id in nodes", c.Name)
				}
				if seenNodes[id] {
					return fmt.Errorf("component %q lists duplicate node %q in nodes", c.Name, id)
				}
				seenNodes[id] = true
			}
		}
	}
	for _, c := range m.Components {
		for _, dep := range c.DependsOn {
			if dep == c.Name {
				return fmt.Errorf("component %q cannot depend on itself", c.Name)
			}
			if !seen[dep] {
				return fmt.Errorf("component %q depends on unknown component %q", c.Name, dep)
			}
		}
	}
	return nil
}

// ResolveManifestStages merges env defaults with request overrides, filters components
// by their `when` predicates, and groups active components into topological rollout stages.
func ResolveManifestStages(m *AppManifest, reqConfig map[string]string) (map[string]string, [][]ManifestComponent, error) {
	if err := validateManifest(m); err != nil {
		return nil, nil, err
	}

	mergedEnv := mergeConfig(m.Env, reqConfig)
	if mergedEnv == nil {
		mergedEnv = map[string]string{}
	}

	active := make([]ManifestComponent, 0, len(m.Components))
	activeSet := make(map[string]bool, len(m.Components))
	for _, c := range m.Components {
		if matchesWhen(c.When, mergedEnv) {
			active = append(active, c)
			activeSet[c.Name] = true
		}
	}
	if len(active) == 0 {
		return mergedEnv, nil, fmt.Errorf("manifest %q has no active components after applying conditions", m.AppID)
	}

	// Keep only active dependencies so conditional components (e.g., mosquitto or dqn)
	// are cleanly skipped when disabled.
	order := make(map[string]int, len(active))
	byName := make(map[string]ManifestComponent, len(active))
	inDegree := make(map[string]int, len(active))
	dependents := make(map[string][]string, len(active))

	for i, c := range active {
		filtered := make([]string, 0, len(c.DependsOn))
		for _, dep := range c.DependsOn {
			if activeSet[dep] {
				filtered = append(filtered, dep)
			}
		}
		c.DependsOn = filtered
		order[c.Name] = i
		byName[c.Name] = c
		inDegree[c.Name] = len(filtered)
		for _, dep := range filtered {
			dependents[dep] = append(dependents[dep], c.Name)
		}
	}

	var current []string
	for _, c := range active {
		if inDegree[c.Name] == 0 {
			current = append(current, c.Name)
		}
	}

	var stages [][]ManifestComponent
	placed := 0
	for len(current) > 0 {
		stage := make([]ManifestComponent, 0, len(current))
		var next []string
		for _, name := range current {
			stage = append(stage, byName[name])
			placed++
			for _, child := range dependents[name] {
				inDegree[child]--
				if inDegree[child] == 0 {
					next = append(next, child)
				}
			}
		}
		stages = append(stages, stage)
		slices.SortFunc(next, func(a, b string) int { return order[a] - order[b] })
		current = next
	}

	if placed != len(active) {
		var stuck []string
		for _, c := range active {
			if inDegree[c.Name] > 0 {
				stuck = append(stuck, c.Name)
			}
		}
		return nil, nil, fmt.Errorf("dependency cycle in manifest %q involving %v", m.AppID, stuck)
	}

	return mergedEnv, stages, nil
}

func matchesWhen(when map[string][]string, env map[string]string) bool {
	for k, allowed := range when {
		val := env[k]
		if !slices.Contains(allowed, val) {
			return false
		}
	}
	return true
}

// componentEnv selects the environment variables for one component from the merged
// app-level env (restricted by EnvKeys when set) and applies component-level Env on top.
func componentEnv(c ManifestComponent, appEnv map[string]string) map[string]string {
	var base map[string]string
	if len(c.EnvKeys) > 0 {
		base = make(map[string]string, len(c.EnvKeys))
		for _, k := range c.EnvKeys {
			if v, ok := appEnv[k]; ok {
				base[k] = v
			}
		}
	} else {
		base = appEnv
	}
	return mergeConfig(base, c.Env)
}

func envVarSuffix(componentName string) string {
	var b strings.Builder
	b.Grow(len(componentName))
	for _, r := range componentName {
		switch {
		case r >= 'a' && r <= 'z':
			b.WriteRune(r - ('a' - 'A'))
		case (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9'):
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	return b.String()
}
