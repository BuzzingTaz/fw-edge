import json
import os
import random
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from socketserver import ThreadingMixIn

import torch
import torch.nn as nn

torch.set_num_threads(1)


class DQN(nn.Module):
    def __init__(self):
        super().__init__()
        self.net = nn.Sequential(
            nn.Linear(18, 128),
            nn.ReLU(),
            nn.Linear(128, 128),
            nn.ReLU(),
            nn.Linear(128, 3)
        )

    def forward(self, x):
        return self.net(x)


def load_model():
    """Load the trained DQN model weights."""
    model = DQN()
    model_path = os.path.join(os.path.dirname(__file__), "dqn_model.pth")

    try:
        model.load_state_dict(
            torch.load(model_path, map_location=torch.device('cpu'), weights_only=True)
        )
        model.eval()
        print(f"[DQN] Loaded model from {model_path}")
    except FileNotFoundError:
        print(f"[DQN] WARNING: {model_path} not found, using random weights")
    except Exception as e:
        print(f"[DQN] ERROR loading model: {e}, using random weights")

    return model


# Global model instance
MODEL = load_model()

# Epsilon-greedy configuration
EPSILON = 0.30
EPSILON_DECAY = 0.995
EPSILON_MIN = 0.05


class DQNHandler(BaseHTTPRequestHandler):
    """HTTP request handler for DQN inference requests."""

    def log_message(self, format, *args):
        """Suppress default HTTP logging to keep output clean."""
        pass

    def _send_json(self, status_code, data):
        """Helper to send JSON response."""
        self.send_response(status_code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Access-Control-Allow-Origin', '*')
        self.end_headers()
        self.wfile.write(json.dumps(data).encode('utf-8'))

    def do_OPTIONS(self):
        """Handle CORS preflight requests."""
        self.send_response(200)
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'POST, GET, OPTIONS')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type')
        self.end_headers()

    def do_GET(self):
        """Health check endpoint."""
        if self.path == '/health':
            self._send_json(200, {"status": "ok", "model_loaded": MODEL is not None})
        else:
            self._send_json(404, {"error": "not found"})

    def do_POST(self):
        """Main prediction endpoint called by the scheduler."""
        # FIX: without this, the assignment below makes EPSILON a local variable,
        # every request raised UnboundLocalError and returned HTTP 500, and the Go
        # scheduler silently decoded action=0 (always Node 1).
        global EPSILON
        if self.path != '/predict':
            self._send_json(404, {"error": "not found"})
            return

        # Read request body
        content_length = int(self.headers.get('Content-Length', 0))
        if content_length == 0:
            self._send_json(400, {"error": "empty body"})
            return

        post_data = self.rfile.read(content_length)

        try:
            data = json.loads(post_data.decode('utf-8'))
        except json.JSONDecodeError as e:
            self._send_json(400, {"error": f"invalid json: {str(e)}"})
            return

        state = data.get('state')
        if state is None or not isinstance(state, list) or len(state) != 18:
            self._send_json(400, {
                "error": "state must be a list of 18 floats",
                "received": state
            })
            return

        # Convert to tensor efficiently
        try:
            with torch.inference_mode():
                state_tensor = torch.tensor(state, dtype=torch.float32).unsqueeze(0)
                
                explore_start_ms = time.time() * 1000.0
                is_exploration = random.random() < EPSILON
                explore_end_ms = time.time() * 1000.0
                exploration_latency_ms = explore_end_ms - explore_start_ms

                exploit_start_ms = time.time() * 1000.0
                q_values_tensor = MODEL(state_tensor)
                exploit_end_ms = time.time() * 1000.0
                exploitation_latency_ms = exploit_end_ms - exploit_start_ms

                # Epsilon decay
                EPSILON = max(EPSILON * EPSILON_DECAY, EPSILON_MIN)

                if is_exploration:
                    action = random.randint(0, 2)
                else:
                    action = int(torch.argmax(q_values_tensor).item())

                q_values_list = q_values_tensor.squeeze().tolist()

                response = {
                    "action": action,
                    "q_values": q_values_list,
                    "exploration_time_ms": exploration_latency_ms,
                    "exploitation_time_ms": exploitation_latency_ms,
                    "is_exploration": is_exploration,
                    "epsilon": EPSILON
                }

                self._send_json(200, response)
        except Exception as e:
            self._send_json(500, {"error": str(e)})


class ThreadedHTTPServer(ThreadingMixIn, HTTPServer):
    """Thread-per-request HTTP server to handle concurrent scheduler requests."""
    allow_reuse_address = True
    daemon_threads = True


def run_server(host='0.0.0.0', port=5010):
    """Start the DQN HTTP server."""
    server = ThreadedHTTPServer((host, port), DQNHandler)
    print(f"[DQN] Server starting on http://{host}:{port}")
    print(f"[DQN] Endpoints: GET /health, POST /predict")
    print(f"[DQN] Initial epsilon={EPSILON}, decay={EPSILON_DECAY}, min={EPSILON_MIN}")

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[DQN] Shutdown signal received. Exiting.")
    finally:
        server.server_close()


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="DQN Sidecar Service for Edge Scheduler")
    parser.add_argument("--host", type=str, default="0.0.0.0", help="Bind address")
    parser.add_argument("--port", type=int, default=5010, help="Listen port")
    parser.add_argument("--epsilon", type=float, default=0.30, help="Initial epsilon for exploration")
    parser.add_argument("--epsilon-decay", type=float, default=0.995, help="Epsilon decay factor")
    parser.add_argument("--epsilon-min", type=float, default=0.05, help="Minimum epsilon")
    parser.add_argument("--eval", action="store_true", help="Evaluation mode: greedy actions only (epsilon=0)")
    args = parser.parse_args()

    EPSILON = args.epsilon
    EPSILON_DECAY = args.epsilon_decay
    EPSILON_MIN = args.epsilon_min
    if args.eval:
        EPSILON = 0.0
        EPSILON_MIN = 0.0

    run_server(host=args.host, port=args.port)