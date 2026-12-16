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
	nc        *nats.Conn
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
	o.nodes[req.NodeId] = &NodeState{
		NodeID:        req.NodeId,
		Hostname:      req.Hostname,
		Role:          req.Role,
		AdvertiseAddr: req.AdvertiseAddr,
		LastSeen:      time.Now(),
	}
	o.mu.Unlock()

	slog.Info("Node registered", "node_id", req.NodeId, "hostname", req.Hostname, "role", req.Role, "advertise", req.AdvertiseAddr)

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
	replaced := false
	for i, ep := range o.endpoints {
		if ep.AppID == req.AppId && ep.ComponentID == req.ComponentId && ep.NodeID == req.NodeId {
			o.endpoints[i].Endpoint = req.Endpoint
			replaced = true
			break
		}
	}
	if !replaced {
		o.endpoints = append(o.endpoints, ComponentEndpoint{
			AppID:       req.AppId,
			ComponentID: req.ComponentId,
			NodeID:      req.NodeId,
			Endpoint:    req.Endpoint,
		})
	}
	slog.Info("App component registered", "app_id", req.AppId, "component_id", req.ComponentId, "node_id", req.NodeId, "endpoint", req.Endpoint)
	o.mu.Unlock()

	// Send ack
	resp := &pb.AppRegistrationResponse{Success: true}
	respData, _ := proto.Marshal(resp)
	if msg.Reply != "" {
		_ = msg.Respond(respData)
	}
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

func (o *Orchestrator) dispatch(appID, component string, nodes []string, kind pb.NodeCommand_Type) {
	for _, nodeID := range nodes {
		slog.Info("Scheduling component", "app_id", appID, "component", component, "node_id", nodeID, "command", kind.String())
		cmd := &pb.NodeCommand{
			Type:       kind,
			AppId:      appID,
			Components: []string{component},
		}
		cmdData, _ := proto.Marshal(cmd)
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
	defer o.mu.RUnlock()

	active := o.activeNodes()
	if len(active) == 0 {
		return fmt.Errorf("no active nodes available to deploy app")
	}

	for _, compReq := range req.Components {
		placement := compReq.Placement
		if placement == "" {
			placement = "any"
		}
		nodes, err := selectTargets(active, placement, compReq.Count)
		if err != nil {
			return fmt.Errorf("%s: %w", compReq.Name, err)
		}
		o.dispatch(req.AppID, compReq.Name, nodes, kind)
	}
	return nil
}

// Nodes returns a snapshot of registered nodes and the component endpoints they published.
func (o *Orchestrator) Nodes() []NodeView {
	o.mu.RLock()
	defer o.mu.RUnlock()

	views := make([]NodeView, 0, len(o.nodes))
	for _, node := range o.nodes {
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
