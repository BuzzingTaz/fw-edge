package engine

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	pb "github.com/BuzzingTaz/fw-edge-apps/proto"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"
)

type NodeState struct {
	NodeID        string
	Hostname      string
	Role          string
	AdvertiseAddr string
	LastSeen      time.Time
	ActiveApps    []string
	Metrics       *pb.ResourceMetrics
}

// ComponentEndpoint is one running app component and the address peers dial.
type ComponentEndpoint struct {
	AppID       string `json:"app_id"`
	ComponentID string `json:"component_id"`
	NodeID      string `json:"node_id"`
	Endpoint    string `json:"endpoint"`
}

type Orchestrator struct {
	mu        sync.RWMutex
	nodes     map[string]*NodeState
	apps      map[string][]string // AppID -> NodeIDs running it
	endpoints []ComponentEndpoint
	desired   []desiredTarget
	nc        *nats.Conn
}

// desiredTarget is one node a deploy asked to run a component on.
type desiredTarget struct {
	AppID     string
	Component string
	NodeID    string
}

func NewOrchestrator(nc *nats.Conn) *Orchestrator {
	return &Orchestrator{
		nodes: make(map[string]*NodeState),
		apps:  make(map[string][]string),
		nc:    nc,
	}
}

// Start sets up subscriptions to listen for node registrations and status updates
func (o *Orchestrator) Start(ctx context.Context) error {
	// Listen for registrations
	if _, err := o.nc.Subscribe("c2.engine.register", o.handleRegister); err != nil {
		return fmt.Errorf("failed to subscribe to register topic: %w", err)
	}

	// Listen for node status
	if _, err := o.nc.Subscribe("c2.engine.status", o.handleStatus); err != nil {
		return fmt.Errorf("failed to subscribe to status topic: %w", err)
	}

	// Listen for metrics
	if _, err := o.nc.Subscribe("c2.engine.metrics", o.handleMetrics); err != nil {
		return fmt.Errorf("failed to subscribe to metrics topic: %w", err)
	}

	// Listen for app registrations
	if _, err := o.nc.Subscribe("c2.engine.app_register", o.handleAppRegistration); err != nil {
		return fmt.Errorf("failed to subscribe to app_register topic: %w", err)
	}

	slog.Info("Orchestrator started, listening for node events on C2")
	return nil
}

func (o *Orchestrator) handleRegister(msg *nats.Msg) {
	var req pb.RegisterNodeRequest
	if err := proto.Unmarshal(msg.Data, &req); err != nil {
		slog.Error("Failed to unmarshal registration request", "err", err)
		return
	}

	o.mu.Lock()
	changed := o.registerNodeLocked(&req)
	o.mu.Unlock()

	if changed {
		slog.Info("Node registered", "node_id", req.NodeId, "hostname", req.Hostname, "role", req.Role, "advertise", req.AdvertiseAddr)
	}

	// Send ack
	resp := &pb.RegisterNodeResponse{
		Success: true,
		Message: "Registered successfully",
	}
	respData, _ := proto.Marshal(resp)
	if msg.Reply != "" {
		_ = msg.Respond(respData)
	}
}

// registerNodeLocked records a node registration and drops any stale entry that
// previously owned the same AdvertiseAddr (e.g. a recreated container with a new ID).
// Returns true if the node is new or its metadata changed.
func (o *Orchestrator) registerNodeLocked(req *pb.RegisterNodeRequest) bool {
	if req.AdvertiseAddr != "" {
		var replacedIDs []string
		for id, existing := range o.nodes {
			if id != req.NodeId && existing.AdvertiseAddr == req.AdvertiseAddr {
				replacedIDs = append(replacedIDs, id)
				delete(o.nodes, id)
			}
		}
		if len(replacedIDs) > 0 {
			drop := make(map[string]bool, len(replacedIDs))
			for _, id := range replacedIDs {
				drop[id] = true
			}
			eps := o.endpoints[:0]
			for _, ep := range o.endpoints {
				if !drop[ep.NodeID] {
					eps = append(eps, ep)
				}
			}
			o.endpoints = eps

			des := o.desired[:0]
			for _, d := range o.desired {
				if !drop[d.NodeID] {
					des = append(des, d)
				}
			}
			o.desired = des
		}
	}
	if existing, ok := o.nodes[req.NodeId]; ok {
		changed := existing.Hostname != req.Hostname || existing.Role != req.Role || existing.AdvertiseAddr != req.AdvertiseAddr
		existing.Hostname = req.Hostname
		existing.Role = req.Role
		existing.AdvertiseAddr = req.AdvertiseAddr
		existing.LastSeen = time.Now()
		return changed
	}
	o.nodes[req.NodeId] = &NodeState{
		NodeID:        req.NodeId,
		Hostname:      req.Hostname,
		Role:          req.Role,
		AdvertiseAddr: req.AdvertiseAddr,
		LastSeen:      time.Now(),
	}
	return true
}

func (o *Orchestrator) handleStatus(msg *nats.Msg) {
	var status pb.NodeStatus
	if err := proto.Unmarshal(msg.Data, &status); err != nil {
		slog.Error("Failed to unmarshal status update", "err", err)
		return
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	if node, exists := o.nodes[status.NodeId]; exists {
		node.LastSeen = time.Now()
		node.ActiveApps = status.ActiveApps
	} else {
		slog.Warn("Received status from unknown node", "node_id", status.NodeId)
	}
}

func (o *Orchestrator) handleMetrics(msg *nats.Msg) {
	var metrics pb.ResourceMetrics
	if err := proto.Unmarshal(msg.Data, &metrics); err != nil {
		slog.Error("Failed to unmarshal metrics", "err", err)
		return
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	if node, exists := o.nodes[metrics.NodeId]; exists {
		node.Metrics = &metrics
		node.LastSeen = time.Now()
	}
}

func (o *Orchestrator) handleAppRegistration(msg *nats.Msg) {
	var req pb.AppRegistrationRequest
	if err := proto.Unmarshal(msg.Data, &req); err != nil {
		slog.Error("Failed to unmarshal app registration request", "err", err)
		return
	}

	o.mu.Lock()
	changed := o.registerAppLocked(&req)
	if changed {
		slog.Info("App component registered", "app_id", req.AppId, "component_id", req.ComponentId, "node_id", req.NodeId, "endpoint", req.Endpoint)
	}
	o.mu.Unlock()

	// Send ack
	resp := &pb.AppRegistrationResponse{Success: true}
	respData, _ := proto.Marshal(resp)
	if msg.Reply != "" {
		_ = msg.Respond(respData)
	}
}

func (o *Orchestrator) registerAppLocked(req *pb.AppRegistrationRequest) bool {
	unchanged := false
	kept := o.endpoints[:0]
	for _, ep := range o.endpoints {
		sameNode := ep.AppID == req.AppId && ep.ComponentID == req.ComponentId && ep.NodeID == req.NodeId
		sameEndpoint := req.Endpoint != "" && ep.AppID == req.AppId && ep.ComponentID == req.ComponentId && ep.Endpoint == req.Endpoint
		if sameNode && ep.Endpoint == req.Endpoint {
			unchanged = true
			continue
		}
		if sameNode || sameEndpoint {
			continue
		}
		kept = append(kept, ep)
	}
	o.endpoints = append(kept, ComponentEndpoint{
		AppID:       req.AppId,
		ComponentID: req.ComponentId,
		NodeID:      req.NodeId,
		Endpoint:    req.Endpoint,
	})
	return !unchanged
}

func (o *Orchestrator) activeNodes() map[string]*NodeState {
	active := make(map[string]*NodeState)
	now := time.Now()
	for id, node := range o.nodes {
		if now.Sub(node.LastSeen) < 30*time.Second {
			active[id] = node
		}
	}
	return active
}

func nodeLoad(node *NodeState) float32 {
	if node.Metrics == nil {
		return 0
	}
	return node.Metrics.CpuPercent + node.Metrics.MemoryPercent
}

// selectTargets picks node ids for one component.
// placement "main" uses the least-loaded node that registered as main.
// placement "each" uses every active node once (the main node and every subordinate).
// placement "any" (the default) spreads copies across the least-loaded nodes and
// only reuses a node when count is larger than the number of nodes.
func selectTargets(active map[string]*NodeState, placement string, count int) ([]string, error) {
	if placement == "" {
		placement = "any"
	}
	switch placement {
	case "any", "main", "each":
	default:
		return nil, fmt.Errorf("unknown placement %q", placement)
	}
	if len(active) == 0 {
		return nil, fmt.Errorf("no active nodes available to deploy app")
	}
	if count < 1 {
		count = 1
	}

	pool := make(map[string]*NodeState, len(active))
	for id, node := range active {
		if placement == "main" && node.Role != "main" {
			continue
		}
		pool[id] = node
	}
	if len(pool) == 0 {
		return nil, fmt.Errorf("no active node with role %q", placement)
	}

	if placement == "each" {
		ids := make([]string, 0, len(pool))
		for id := range pool {
			ids = append(ids, id)
		}
		return ids, nil
	}

	chosen := make([]string, 0, count)
	used := map[string]bool{}
	for len(chosen) < count {
		var best string
		var bestLoad float32
		have := false
		for id, node := range pool {
			if used[id] && len(used) < len(pool) {
				continue
			}
			load := nodeLoad(node)
			if !have || load < bestLoad {
				best = id
				bestLoad = load
				have = true
			}
		}
		if !have {
			return nil, fmt.Errorf("no node available for placement %q", placement)
		}
		chosen = append(chosen, best)
		used[best] = true
		if len(used) == len(pool) {
			used = map[string]bool{}
		}
	}
	return chosen, nil
}

type dispatchOpts struct {
	config        map[string]string
	forceRecreate bool
	build         bool
}

func mergeConfig(base, override map[string]string) map[string]string {
	if len(base) == 0 && len(override) == 0 {
		return nil
	}
	out := make(map[string]string, len(base)+len(override))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range override {
		out[k] = v
	}
	return out
}

func buildNodeCommand(appID, component string, kind pb.NodeCommand_Type, opts dispatchOpts) *pb.NodeCommand {
	return &pb.NodeCommand{
		Type:          kind,
		AppId:         appID,
		Components:    []string{component},
		Config:        opts.config,
		ForceRecreate: opts.forceRecreate,
		Build:         opts.build,
	}
}

func (o *Orchestrator) dispatch(appID, component string, nodes []string, kind pb.NodeCommand_Type, opts dispatchOpts) {
	cmd := buildNodeCommand(appID, component, kind, opts)
	cmdData, _ := proto.Marshal(cmd)
	for _, nodeID := range nodes {
		slog.Info("Scheduling component", "app_id", appID, "component", component, "node_id", nodeID, "command", kind.String())
		topic := fmt.Sprintf("c2.node.%s.command", nodeID)
		if err := o.nc.Publish(topic, cmdData); err != nil {
			slog.Error("Failed to send command to node", "err", err, "node_id", nodeID)
		}
	}
}

// DeployApp schedules components and sends START_APP commands.
func (o *Orchestrator) DeployApp(req DeployRequest) error {
	return o.place(req, pb.NodeCommand_START_APP)
}

// StopApp sends STOP_APP using the same placement rules as DeployApp.
func (o *Orchestrator) StopApp(req DeployRequest) error {
	return o.place(req, pb.NodeCommand_STOP_APP)
}

func (o *Orchestrator) place(req DeployRequest, kind pb.NodeCommand_Type) error {
	o.mu.RLock()
	active := o.activeNodes()
	if len(active) == 0 {
		o.mu.RUnlock()
		return fmt.Errorf("no active nodes available to deploy app")
	}

	type job struct {
		name  string
		nodes []string
		opts  dispatchOpts
	}
	jobs := make([]job, 0, len(req.Components))
	for _, compReq := range req.Components {
		placement := compReq.Placement
		if placement == "" {
			placement = "any"
		}
		nodes, err := selectTargets(active, placement, compReq.Count)
		if err != nil {
			o.mu.RUnlock()
			return fmt.Errorf("%s: %w", compReq.Name, err)
		}
		jobs = append(jobs, job{
			name:  compReq.Name,
			nodes: nodes,
			opts: dispatchOpts{
				config:        mergeConfig(req.Config, compReq.Config),
				forceRecreate: compReq.ForceRecreate,
				build:         req.Build || compReq.Build,
			},
		})
	}
	o.mu.RUnlock()

	o.mu.Lock()
	for _, j := range jobs {
		if kind == pb.NodeCommand_STOP_APP {
			o.clearDesired(req.AppID, j.name, j.nodes)
		} else {
			o.setDesired(req.AppID, j.name, j.nodes)
		}
	}
	o.mu.Unlock()

	for _, j := range jobs {
		o.dispatch(req.AppID, j.name, j.nodes, kind, j.opts)
	}
	return nil
}

func (o *Orchestrator) setDesired(appID, component string, nodes []string) {
	kept := o.desired[:0]
	for _, d := range o.desired {
		if d.AppID == appID && d.Component == component {
			continue
		}
		kept = append(kept, d)
	}
	o.desired = kept
	for _, id := range nodes {
		o.desired = append(o.desired, desiredTarget{AppID: appID, Component: component, NodeID: id})
	}
}

func (o *Orchestrator) clearDesired(appID, component string, nodes []string) {
	drop := make(map[string]bool, len(nodes))
	for _, id := range nodes {
		drop[id] = true
	}
	kept := o.desired[:0]
	for _, d := range o.desired {
		if d.AppID == appID && d.Component == component && drop[d.NodeID] {
			continue
		}
		kept = append(kept, d)
	}
	o.desired = kept
	eps := o.endpoints[:0]
	for _, ep := range o.endpoints {
		if ep.AppID == appID && ep.ComponentID == component && drop[ep.NodeID] {
			continue
		}
		eps = append(eps, ep)
	}
	o.endpoints = eps
}

// Ready reports whether every node from the latest deploy has registered an endpoint.
func (o *Orchestrator) Ready(appID string) ReadyReport {
	o.mu.RLock()
	defer o.mu.RUnlock()

	report := ReadyReport{}
	for _, d := range o.desired {
		if appID != "" && d.AppID != appID {
			continue
		}
		report.Expected++
		var endpoint string
		for _, ep := range o.endpoints {
			if ep.AppID == d.AppID && ep.ComponentID == d.Component && ep.NodeID == d.NodeID && ep.Endpoint != "" {
				endpoint = ep.Endpoint
				break
			}
		}
		if endpoint == "" {
			report.Pending = append(report.Pending, d.NodeID)
			continue
		}
		report.Online++
		report.Endpoints = append(report.Endpoints, endpoint)
	}
	report.Ready = report.Expected > 0 && report.Online == report.Expected
	return report
}

// Nodes returns a snapshot of currently active nodes and the component endpoints they published.
func (o *Orchestrator) Nodes() []NodeView {
	o.mu.RLock()
	defer o.mu.RUnlock()

	active := o.activeNodes()
	views := make([]NodeView, 0, len(active))
	for _, node := range active {
		view := NodeView{
			NodeID:        node.NodeID,
			Role:          node.Role,
			AdvertiseAddr: node.AdvertiseAddr,
			LastSeen:      node.LastSeen,
		}
		for _, ep := range o.endpoints {
			if ep.NodeID == node.NodeID {
				view.Components = append(view.Components, ep)
			}
		}
		views = append(views, view)
	}
	return views
}
