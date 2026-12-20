package engine

import (
	"encoding/json"
	"errors"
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
	Nodes         []string          `json:"nodes,omitempty"`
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

func (s *APIServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/deploy", s.handleDeploy)
	mux.HandleFunc("/api/v1/stop", s.handleStop)
	mux.HandleFunc("/api/v1/nodes", s.handleNodes)
	mux.HandleFunc("/api/v1/ready", s.handleReady)
	mux.HandleFunc("/api/v1/deployments", s.handleListDeployments)
	mux.HandleFunc("/api/v1/deployments/{id}", s.handleGetDeployment)
	return corsMiddleware(mux)
}

func (s *APIServer) Start(addr string) error {
	slog.Info("Starting HTTP API", "addr", addr)
	return http.ListenAndServe(addr, s.Handler())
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
	if req.AppID == "" {
		http.Error(w, "app_id is required", http.StatusBadRequest)
		return
	}

	// Explicit component list keeps legacy callers (e.g. fw-client) unchanged.
	if len(req.Components) > 0 {
		if err := s.orch.DeployApp(req); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("Deployment started\n"))
		return
	}

	wait := r.URL.Query().Get("wait") == "true" || r.URL.Query().Get("wait") == "1"
	deploy, err := s.orch.DeployManifest(r.Context(), req, wait)
	if err != nil {
		var mErr *ManifestError
		if errors.As(err, &mErr) {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if deploy != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusGatewayTimeout)
			_ = json.NewEncoder(w).Encode(deploy)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if deploy.Status == "failed" {
		w.WriteHeader(http.StatusInternalServerError)
	} else {
		w.WriteHeader(http.StatusOK)
	}
	_ = json.NewEncoder(w).Encode(deploy)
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
		var mErr *ManifestError
		if errors.As(err, &mErr) {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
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
	_ = json.NewEncoder(w).Encode(s.orch.ReadyComponent(
		r.URL.Query().Get("app_id"),
		r.URL.Query().Get("component"),
	))
}

func (s *APIServer) handleNodes(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.orch.Nodes())
}

func (s *APIServer) handleListDeployments(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.orch.ListDeployments())
}

func (s *APIServer) handleGetDeployment(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	id := r.PathValue("id")
	d, ok := s.orch.GetDeployment(id)
	if !ok {
		http.Error(w, "deployment not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(d)
}
