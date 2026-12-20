package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"

	pb "github.com/BuzzingTaz/fw-edge-apps/proto"
	"github.com/google/uuid"
)

const (
	defaultReadyTimeout = 120 * time.Second
	maxTrackedDeploys   = 100
)

// ManifestError marks client-fixable manifest/configuration errors (mapped to HTTP 400).
type ManifestError struct {
	Err error
}

func (e *ManifestError) Error() string { return e.Err.Error() }
func (e *ManifestError) Unwrap() error { return e.Err }

// StageComponentStatus tracks one component inside a staged manifest deployment.
type StageComponentStatus struct {
	Name      string   `json:"name"`
	Nodes     []string `json:"nodes"`
	Status    string   `json:"status"` // pending, starting, waiting_ready, ready, reused, failed
	Reused    bool     `json:"reused,omitempty"`
	Endpoints []string `json:"endpoints,omitempty"`
	Error     string   `json:"error,omitempty"`
}

// Deployment is the live status record for one manifest-driven deploy request.
type Deployment struct {
	DeployID   string                   `json:"deploy_id"`
	AppID      string                   `json:"app_id"`
	Status     string                   `json:"status"` // deploying, ready, failed
	Error      string                   `json:"error,omitempty"`
	Config     map[string]string        `json:"config,omitempty"`
	Stages     [][]StageComponentStatus `json:"stages"`
	StartedAt  time.Time                `json:"started_at"`
	FinishedAt *time.Time               `json:"finished_at,omitempty"`
	done       chan struct{}
}

func (d *Deployment) clone() Deployment {
	cp := Deployment{
		DeployID:  d.DeployID,
		AppID:     d.AppID,
		Status:    d.Status,
		Error:     d.Error,
		StartedAt: d.StartedAt,
	}
	if d.FinishedAt != nil {
		t := *d.FinishedAt
		cp.FinishedAt = &t
	}
	if len(d.Config) > 0 {
		cp.Config = mergeConfig(d.Config, nil)
	}
	cp.Stages = make([][]StageComponentStatus, len(d.Stages))
	for i, st := range d.Stages {
		cp.Stages[i] = make([]StageComponentStatus, len(st))
		for j, c := range st {
			cCopy := c
			if len(c.Nodes) > 0 {
				cCopy.Nodes = append([]string(nil), c.Nodes...)
			}
			if len(c.Endpoints) > 0 {
				cCopy.Endpoints = append([]string(nil), c.Endpoints...)
			}
			cp.Stages[i][j] = cCopy
		}
	}
	return cp
}

type plannedComponent struct {
	spec  ManifestComponent
	nodes []string
}

func configHash(cfg map[string]string) string {
	keys := make([]string, 0, len(cfg))
	for k := range cfg {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := sha256.New()
	for _, k := range keys {
		h.Write([]byte(k))
		h.Write([]byte{'='})
		h.Write([]byte(cfg[k]))
		h.Write([]byte{'\n'})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// DeployManifest loads apps/<app_id>/app.json, validates placement across active nodes,
// and executes the staged rollout asynchronously (or waits until complete when wait=true).
func (o *Orchestrator) DeployManifest(ctx context.Context, req DeployRequest, wait bool) (*Deployment, error) {
	o.mu.RLock()
	appsDir := o.appsDir
	advertiseURL := o.advertiseURL
	o.mu.RUnlock()

	manifest, err := LoadAppManifest(appsDir, req.AppID)
	if err != nil {
		return nil, &ManifestError{Err: err}
	}
	mergedEnv, stages, err := ResolveManifestStages(manifest, req.Config)
	if err != nil {
		return nil, &ManifestError{Err: err}
	}

	o.mu.RLock()
	active := o.activeNodes()
	if len(active) == 0 {
		o.mu.RUnlock()
		return nil, fmt.Errorf("no active nodes available to deploy app")
	}
	mainAddr := findMainAddr(active)

	planned := make([][]plannedComponent, len(stages))
	stageStatuses := make([][]StageComponentStatus, len(stages))
	for si, stage := range stages {
		planned[si] = make([]plannedComponent, len(stage))
		stageStatuses[si] = make([]StageComponentStatus, len(stage))
		for ci, comp := range stage {
			var (
				nodes []string
				err   error
			)
			if len(comp.Nodes) > 0 {
				nodes, err = selectPinnedNodes(active, comp.Nodes)
			} else {
				nodes, err = selectTargets(active, comp.Placement, comp.Count)
			}
			if err != nil {
				o.mu.RUnlock()
				return nil, fmt.Errorf("%s: %w", comp.Name, err)
			}
			planned[si][ci] = plannedComponent{spec: comp, nodes: nodes}
			stageStatuses[si][ci] = StageComponentStatus{
				Name:   comp.Name,
				Nodes:  append([]string(nil), nodes...),
				Status: "pending",
			}
		}
	}
	o.mu.RUnlock()

	deploy := &Deployment{
		DeployID:  uuid.NewString(),
		AppID:     manifest.AppID,
		Status:    "deploying",
		Config:    mergedEnv,
		Stages:    stageStatuses,
		StartedAt: time.Now(),
		done:      make(chan struct{}),
	}

	o.mu.Lock()
	o.deployments[deploy.DeployID] = deploy
	o.deployOrder = append(o.deployOrder, deploy.DeployID)
	if len(o.deployOrder) > maxTrackedDeploys {
		oldest := o.deployOrder[0]
		o.deployOrder = o.deployOrder[1:]
		delete(o.deployments, oldest)
	}
	rolloutCtx := o.baseCtx
	o.mu.Unlock()

	go o.runDeployment(rolloutCtx, deploy, planned, mergedEnv, req.Build, advertiseURL, mainAddr)

	if wait {
		select {
		case <-deploy.done:
		case <-ctx.Done():
			snap, _ := o.GetDeployment(deploy.DeployID)
			return &snap, ctx.Err()
		}
	}

	snap, _ := o.GetDeployment(deploy.DeployID)
	return &snap, nil
}

func (o *Orchestrator) runDeployment(
	ctx context.Context,
	deploy *Deployment,
	planned [][]plannedComponent,
	appEnv map[string]string,
	globalBuild bool,
	advertiseURL string,
	mainAddr string,
) {
	defer close(deploy.done)

	failDeploy := func(si, ci int, err error) {
		now := time.Now()
		o.mu.Lock()
		if si >= 0 && ci >= 0 {
			deploy.Stages[si][ci].Status = "failed"
			deploy.Stages[si][ci].Error = err.Error()
		}
		deploy.Status = "failed"
		deploy.Error = err.Error()
		deploy.FinishedAt = &now
		o.mu.Unlock()
		slog.Error("Staged deployment failed", "deploy_id", deploy.DeployID, "app_id", deploy.AppID, "err", err)
	}

	for si, stage := range planned {
		// Dispatch every component in this stage.
		for ci, pc := range stage {
			baseCfg := componentEnv(pc.spec, appEnv)
			if baseCfg == nil {
				baseCfg = map[string]string{}
			}
			if advertiseURL != "" {
				baseCfg["FW_ENGINE_URL"] = advertiseURL
			}
			if mainAddr != "" {
				baseCfg["FW_MAIN_ADDR"] = mainAddr
			}

			// Inject upstream dependency endpoints, node IDs, and advertise addresses in deterministic slot order.
			o.mu.RLock()
			for _, dep := range pc.spec.DependsOn {
				eps, depNodes, depAddrs := o.orderedComponentEndpointsLocked(deploy.AppID, dep)
				suffix := envVarSuffix(dep)
				if len(eps) > 0 {
					baseCfg["FW_ENDPOINTS_"+suffix] = strings.Join(eps, ",")
				}
				if len(depNodes) > 0 {
					baseCfg["FW_NODES_"+suffix] = strings.Join(depNodes, ",")
				}
				if len(depAddrs) > 0 {
					baseCfg["FW_ADDR_"+suffix] = strings.Join(depAddrs, ",")
				}
			}
			o.mu.RUnlock()

			needBuild := globalBuild || pc.spec.Build
			needRecreate := pc.spec.Recreate

			type nodeDispatch struct {
				nodeID string
				cfg    map[string]string
			}
			dispatches := make([]nodeDispatch, len(pc.nodes))
			reusedNodes := 0

			o.mu.Lock()
			deploy.Stages[si][ci].Status = "starting"
			o.setDesiredWithReady(deploy.AppID, pc.spec.Name, pc.nodes, pc.spec.WaitReady)

			for idx, nodeID := range pc.nodes {
				nodeCfg := mergeConfig(baseCfg, map[string]string{
					"FW_SLOT_NAME":  fmt.Sprintf("node%d", idx+1),
					"FW_SLOT_INDEX": strconv.Itoa(idx + 1),
				})
				hash := configHash(nodeCfg)
				key := targetKey{AppID: deploy.AppID, Component: pc.spec.Name, NodeID: nodeID}
				prevHash, hadPrev := o.lastConfigHash[key]
				hasEp := o.hasEndpointLocked(deploy.AppID, pc.spec.Name, nodeID)

				if needRecreate || needBuild || !hadPrev || prevHash != hash {
					o.clearNodeEndpointLocked(deploy.AppID, pc.spec.Name, nodeID)
				} else if hasEp {
					reusedNodes++
				}
				o.lastConfigHash[key] = hash
				dispatches[idx] = nodeDispatch{nodeID: nodeID, cfg: nodeCfg}
			}
			allReused := len(pc.nodes) > 0 && reusedNodes == len(pc.nodes)
			deploy.Stages[si][ci].Reused = allReused
			o.mu.Unlock()

			for idx, d := range dispatches {
				sendCfg := d.cfg
				if si == len(planned)-1 && ci == len(stage)-1 && idx == 0 {
					if runID := strings.TrimSpace(appEnv["RUN_ID"]); runID != "" {
						o.mu.RLock()
						snap := deploy.clone()
						o.mu.RUnlock()
						if raw, err := marshalRunConfig(snap, runID); err == nil {
							sendCfg = mergeConfig(sendCfg, map[string]string{
								"RUN_ID":             runID,
								"FW_RUN_CONFIG_JSON": string(raw),
							})
						}
					}
				}
				o.dispatchOne(deploy.AppID, pc.spec.Name, d.nodeID, pb.NodeCommand_START_APP, dispatchOpts{
					config:        sendCfg,
					forceRecreate: needRecreate,
					build:         needBuild,
				})
			}
		}

		// Wait for all components in this stage that declare wait_ready: true.
		for ci, pc := range stage {
			if !pc.spec.WaitReady {
				o.mu.Lock()
				deploy.Stages[si][ci].Status = "ready"
				o.mu.Unlock()
				continue
			}

			o.mu.Lock()
			deploy.Stages[si][ci].Status = "waiting_ready"
			o.mu.Unlock()

			timeout := defaultReadyTimeout
			if pc.spec.ReadyTimeoutS > 0 {
				timeout = time.Duration(pc.spec.ReadyTimeoutS) * time.Second
			}

			report, err := o.waitForComponentReady(ctx, deploy.AppID, pc.spec.Name, timeout)
			if err != nil {
				failDeploy(si, ci, fmt.Errorf("stage %d component %q not ready: %w", si, pc.spec.Name, err))
				return
			}

			o.mu.Lock()
			if deploy.Stages[si][ci].Reused {
				deploy.Stages[si][ci].Status = "reused"
			} else {
				deploy.Stages[si][ci].Status = "ready"
			}
			deploy.Stages[si][ci].Endpoints = append([]string(nil), report.Endpoints...)
			o.mu.Unlock()
		}
	}

	now := time.Now()
	o.mu.Lock()
	deploy.Status = "ready"
	deploy.FinishedAt = &now
	o.mu.Unlock()
	slog.Info("Staged deployment complete", "deploy_id", deploy.DeployID, "app_id", deploy.AppID)
}

func (o *Orchestrator) waitForComponentReady(ctx context.Context, appID, component string, timeout time.Duration) (ReadyReport, error) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		o.mu.RLock()
		rep := o.readyLocked(appID, component)
		notify := o.readyNotify
		o.mu.RUnlock()

		if rep.Ready {
			return rep, nil
		}

		select {
		case <-notify:
		case <-timer.C:
			return rep, fmt.Errorf("timed out after %s (%d/%d online, pending %v)", timeout, rep.Online, rep.Expected, rep.Pending)
		case <-ctx.Done():
			return rep, ctx.Err()
		}
	}
}

func (o *Orchestrator) orderedComponentEndpointsLocked(appID, component string) ([]string, []string, []string) {
	var eps, nodeIDs, addrs []string
	for _, d := range o.desired {
		if d.AppID != appID || d.Component != component {
			continue
		}
		nodeIDs = append(nodeIDs, d.NodeID)
		if node, ok := o.nodes[d.NodeID]; ok && node.AdvertiseAddr != "" {
			addrs = append(addrs, node.AdvertiseAddr)
		}
		for _, ep := range o.endpoints {
			if ep.AppID == d.AppID && ep.ComponentID == d.Component && ep.NodeID == d.NodeID && ep.Endpoint != "" {
				eps = append(eps, ep.Endpoint)
				break
			}
		}
	}
	return eps, nodeIDs, addrs
}

func marshalRunConfig(d Deployment, runID string) ([]byte, error) {
	payload := struct {
		DeployID  string                   `json:"deploy_id"`
		AppID     string                   `json:"app_id"`
		RunID     string                   `json:"run_id"`
		StartedAt time.Time                `json:"started_at"`
		Config    map[string]string        `json:"config"`
		Stages    [][]StageComponentStatus `json:"stages"`
	}{
		DeployID:  d.DeployID,
		AppID:     d.AppID,
		RunID:     runID,
		StartedAt: d.StartedAt,
		Config:    d.Config,
		Stages:    d.Stages,
	}
	return json.MarshalIndent(payload, "", "  ")
}

// GetDeployment returns a copy of one tracked deployment by ID.
func (o *Orchestrator) GetDeployment(deployID string) (Deployment, bool) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	d, ok := o.deployments[deployID]
	if !ok {
		return Deployment{}, false
	}
	return d.clone(), true
}

// ListDeployments returns copies of tracked deployments, newest first.
func (o *Orchestrator) ListDeployments() []Deployment {
	o.mu.RLock()
	defer o.mu.RUnlock()
	out := make([]Deployment, 0, len(o.deployOrder))
	for i := len(o.deployOrder) - 1; i >= 0; i-- {
		if d, ok := o.deployments[o.deployOrder[i]]; ok {
			out = append(out, d.clone())
		}
	}
	return out
}
