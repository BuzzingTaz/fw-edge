package engine

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"time"
)

type DeployRequest struct {
	AppID      string            `json:"app_id"`
	Components []ComponentReq    `json:"components"`
	Config     map[string]string `json:"config,omitempty"`
	Build      bool              `json:"build,omitempty"`
}

type ComponentReq struct {
	Name          string            `json:"name"`
	Count         int               `json:"count"`
	Placement     string            `json:"placement"` // any (default), main, each
	Config        map[string]string `json:"config,omitempty"`
	ForceRecreate bool              `json:"force_recreate,omitempty"`
	Build         bool              `json:"build,omitempty"`
}

// ReadyReport is the JSON body of GET /api/v1/ready.
type ReadyReport struct {
	Ready     bool     `json:"ready"`
	Expected  int      `json:"expected"`
	Online    int      `json:"online"`
	Endpoints []string `json:"endpoints"`
	Pending   []string `json:"pending"`
}

// NodeView is the JSON snapshot returned by GET /api/v1/nodes.
type NodeView struct {
	NodeID        string              `json:"node_id"`
	Role          string              `json:"role"`
	AdvertiseAddr string              `json:"advertise_addr"`
	LastSeen      time.Time           `json:"last_seen"`
	Components    []ComponentEndpoint `json:"components"`
}

type APIServer struct {
	orch *Orchestrator
}

func NewAPIServer(orch *Orchestrator) *APIServer {
	return &APIServer{orch: orch}
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "POST, GET, OPTIONS, PUT, DELETE")
		w.Header().Set("Access-Control-Allow-Headers", "Accept, Content-Type, Content-Length, Accept-Encoding, X-CSRF-Token, Authorization")

		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}

		next.ServeHTTP(w, r)
	})
}

func (s *APIServer) Start(addr string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/deploy", s.handleDeploy)
	mux.HandleFunc("/api/v1/stop", s.handleStop)
	mux.HandleFunc("/api/v1/nodes", s.handleNodes)
	mux.HandleFunc("/api/v1/ready", s.handleReady)

	slog.Info("Starting HTTP API", "addr", addr)
	return http.ListenAndServe(addr, corsMiddleware(mux))
}

func (s *APIServer) handleDeploy(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req DeployRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if err := s.orch.DeployApp(req); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	w.Write([]byte("Deployment started\n"))
}

func (s *APIServer) handleStop(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req DeployRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if err := s.orch.StopApp(req); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	w.Write([]byte("Stop started\n"))
}

func (s *APIServer) handleReady(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.orch.Ready(r.URL.Query().Get("app_id")))
}

func (s *APIServer) handleNodes(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.orch.Nodes())
}
