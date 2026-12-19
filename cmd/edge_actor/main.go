package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	pb "github.com/BuzzingTaz/fw-edge-apps/proto"
	"github.com/joho/godotenv"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"
)

var (
	natsURL       *string
	edgeNatsURL   *string
	nodeID        *string
	nodeRole      *string
	advertiseAddr *string
)

func init() {
	godotenv.Load()
	natsURL = flag.String("nats-url", "nats://localhost:4222", "Central Nats server URL for C2")
	edgeNatsURL = flag.String("edge-nats-url", envOr("EDGE_NATS_URL", ""), "Edge NATS server URL forwarded to app containers")
	nodeID = flag.String("node-id", os.Getenv("NODE_ID"), "Unique ID of this edge node")
	nodeRole = flag.String("node-role", envOr("NODE_ROLE", "subordinate"), "main or subordinate")
	advertiseAddr = flag.String("advertise-addr", os.Getenv("ADVERTISE_ADDR"), "Address other nodes use to reach this board")

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)
}

func main() {
	flag.Parse()

	if *nodeID == "" {
		hostname, _ := os.Hostname()
		if hostname == "" {
			hostname = "unknown-node"
		}
		*nodeID = hostname
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	nc, err := nats.Connect(*natsURL, nats.Name(fmt.Sprintf("Edge Actor %s", *nodeID)), nats.RetryOnFailedConnect(true), nats.MaxReconnects(-1))
	if err != nil {
		slog.Error("Failed to connect to Central NATS", "err", err)
		os.Exit(1)
	}
	defer nc.Close()

	slog.Info("Edge Actor connected to C2", "node_id", *nodeID)

	// Subscribe to commands
	topic := fmt.Sprintf("c2.node.%s.command", *nodeID)
	if _, err := nc.Subscribe(topic, handleCommand); err != nil {
		slog.Error("Failed to subscribe to commands", "err", err)
		os.Exit(1)
	}

	// Register with Central Engine
	registerWithEngine(nc, true)

	// Status heartbeat (also re-registers so a restarted engine recovers this node)
	go statusHeartbeat(ctx, nc)

	<-ctx.Done()
	slog.Info("Shutting down Edge Actor...")
}

func registerWithEngine(nc *nats.Conn, verbose bool) {
	req := &pb.RegisterNodeRequest{
		NodeId:        *nodeID,
		Hostname:      *nodeID,
		Role:          *nodeRole,
		AdvertiseAddr: *advertiseAddr,
	}
	data, _ := proto.Marshal(req)

	msg, err := nc.Request("c2.engine.register", data, 5*time.Second)
	if err != nil {
		slog.Error("Failed to register with engine", "err", err)
		return
	}

	var resp pb.RegisterNodeResponse
	if err := proto.Unmarshal(msg.Data, &resp); err != nil {
		slog.Error("Failed to unmarshal register response", "err", err)
		return
	}

	if resp.Success {
		if verbose {
			slog.Info("Successfully registered with Central Engine", "msg", resp.Message)
		}
	} else {
		slog.Error("Registration rejected", "msg", resp.Message)
	}
}

func statusHeartbeat(ctx context.Context, nc *nats.Conn) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			registerWithEngine(nc, false)
			// Just send an empty active_apps list for now.
			// Later we can track which apps are actually running by asking docker.
			status := &pb.NodeStatus{
				NodeId: *nodeID,
				// ActiveApps: getActiveApps(),
			}
			data, _ := proto.Marshal(status)
			_ = nc.Publish("c2.engine.status", data)
		case <-ctx.Done():
			return
		}
	}
}

func startArgs(cmd *pb.NodeCommand) []string {
	args := []string{"up", "-d"}
	if cmd.Build {
		args = append(args, "--build")
	}
	if cmd.ForceRecreate {
		args = append(args, "--force-recreate")
	}
	return args
}

func handleCommand(msg *nats.Msg) {
	var cmd pb.NodeCommand
	if err := proto.Unmarshal(msg.Data, &cmd); err != nil {
		slog.Error("Failed to unmarshal command", "err", err)
		return
	}

	slog.Info("Received command", "type", cmd.Type, "app_id", cmd.AppId, "components", cmd.Components, "force_recreate", cmd.ForceRecreate, "build", cmd.Build)

	switch cmd.Type {
	case pb.NodeCommand_START_APP:
		args := startArgs(&cmd)
		go func() {
			err := runDockerCompose(cmd.AppId, cmd.Components, cmd.Config, args...)
			if err != nil {
				slog.Error("Failed to start app", "app_id", cmd.AppId, "err", err)
			} else {
				slog.Info("App started successfully", "app_id", cmd.AppId)
			}
		}()
	case pb.NodeCommand_STOP_APP:
		go func() {
			err := runDockerCompose(cmd.AppId, cmd.Components, cmd.Config, "down")
			if err != nil {
				slog.Error("Failed to stop app", "app_id", cmd.AppId, "err", err)
			} else {
				slog.Info("App stopped successfully", "app_id", cmd.AppId)
			}
		}()
	}
}

func validRunID(id string) bool {
	return id != "" && !strings.Contains(id, "/") && !strings.Contains(id, "\\") && id != "." && id != ".."
}

func writeRunConfig(appDir string, config map[string]string) error {
	raw := config["FW_RUN_CONFIG_JSON"]
	runID := strings.TrimSpace(config["RUN_ID"])
	if raw == "" || !validRunID(runID) {
		return nil
	}
	outDir := filepath.Join(appDir, "results", runID)
	if err := os.MkdirAll(outDir, 0755); err != nil {
		return fmt.Errorf("create run results dir %s: %w", outDir, err)
	}
	outPath := filepath.Join(outDir, "run_config.json")
	if err := os.WriteFile(outPath, []byte(raw+"\n"), 0644); err != nil {
		return fmt.Errorf("write %s: %w", outPath, err)
	}
	slog.Info("Wrote run config", "path", outPath)
	return nil
}

func runDockerCompose(appID string, components []string, config map[string]string, args ...string) error {
	// Inside the container, we mounted the full repo to /root/fw-edge
	appDir := fmt.Sprintf("/root/fw-edge/apps/%s", appID)

	if err := writeRunConfig(appDir, config); err != nil {
		slog.Warn("Failed to write run_config.json", "app_id", appID, "err", err)
	}

	composeArgs := append([]string{"compose"}, args...)
	if len(components) > 0 {
		composeArgs = append(composeArgs, components...)
	}

	slog.Info("Running docker compose", "dir", appDir, "cmd", strings.Join(composeArgs, " "))

	c := exec.Command("docker", composeArgs...)
	c.Dir = appDir
	hostDir := getHostProjectDir()
	c.Env = composeEnv(hostDir, config)
	c.Stdout = os.Stdout
	c.Stderr = os.Stderr

	if err := c.Run(); err != nil {
		return fmt.Errorf("docker compose failed: %w", err)
	}

	return nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// composeEnv merges the actor's process environment, host node identity, and
// per-deployment config from NodeCommand. Keys in overrides are stripped from
// the inherited env first so Go's os.Getenv sees the intended value.
// HOST_PROJECT_DIR always stays bound to the local host path.
func composeEnv(hostDir string, extra map[string]string) []string {
	overrides := map[string]string{
		"NODE_ID":          *nodeID,
		"NODE_ROLE":        *nodeRole,
		"ADVERTISE_ADDR":   *advertiseAddr,
		"CENTRAL_NATS_URL": *natsURL,
	}
	if *edgeNatsURL != "" {
		overrides["EDGE_NATS_URL"] = *edgeNatsURL
	}
	for k, v := range extra {
		if k == "" || k == "HOST_PROJECT_DIR" || k == "FW_RUN_CONFIG_JSON" {
			continue
		}
		overrides[k] = v
	}
	if hostDir != "" {
		overrides["HOST_PROJECT_DIR"] = hostDir
	}

	env := make([]string, 0, len(os.Environ())+len(overrides))
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if _, replaced := overrides[key]; replaced {
			continue
		}
		env = append(env, entry)
	}

	keys := make([]string, 0, len(overrides))
	for k := range overrides {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		env = append(env, k+"="+overrides[k])
	}
	return env
}

func getHostProjectDir() string {
	if dir := os.Getenv("HOST_PROJECT_DIR"); dir != "" {
		return dir
	}
	out, err := exec.Command("docker", "inspect", "fw-edge-actor", "--format", `{{range .Mounts}}{{if eq .Destination "/root/fw-edge"}}{{.Source}}{{end}}{{end}}`).Output()
	if err == nil {
		if dir := strings.TrimSpace(string(out)); dir != "" {
			return dir
		}
	}
	return ""
}
