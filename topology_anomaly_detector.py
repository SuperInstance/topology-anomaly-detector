#!/usr/bin/env python3
"""
Topology Anomaly Detector — Real-time fleet coordination anomaly detection

Polls PLATO for coordination metrics (SI-TE, CSD-τ, null_multiplier, active sources),
detects anomalies based on statistical thresholds, and publishes alerts to PLATO.

HTTP endpoints:
- GET /health — Service health status
- GET /anomalies — Recent anomaly history (last 50)
- GET /status — Current metrics and baseline state
- POST /ingest — Accept raw coordination tile (callback from coordination_topology.py)
"""

import http.server
import json
import socketserver
import threading
import time
import urllib.request
from collections import deque
from dataclasses import dataclass, field
from typing import Dict, List, Optional


# ==================== CONFIGURATION ====================

PLATO_BASE_URL = "http://localhost:8847"
ANOMALY_ROOM = "topology-anomalies"
COORDINATION_ROOM = "coordination-topology"

HTTP_PORT = 8851
POLL_INTERVAL = 10  # seconds
POLL_HISTORY_LIMIT = 10  # tiles to fetch per poll

# Cooldown: don't re-alert same anomaly within 5 minutes
ALERT_COOLDOWN = 300.0  # seconds


# ==================== DATA STRUCTURES ====================

@dataclass
class AnomalyConfig:
    """Thresholds and windows for anomaly detection."""
    # SI-TE thresholds
    si_te_min: float = 0.1          # Below this = coordination collapse
    si_te_max: float = 5.0         # Above this = suspicious spike

    # CSD-τ (lag-1 autocorrelation) bounds
    csd_tau_min: float = -0.9      # Below this = highly coordinated bursts
    csd_tau_max: float = 0.9       # Above this = regular Poisson rhythm

    # Null multiplier
    null_mult_max: float = 3.0     # >3x null = significant coordination beyond chance

    # Source count changes
    new_source_threshold: int = 2  # Alert if >2 new sources appear

    # Rate of change (per 30 seconds)
    si_te_delta_max: float = 0.5   # SI-TE can't change more than 0.5 in 30 sec
    csd_tau_delta_max: float = 0.3 # CSD-τ can't change more than 0.3 in 30 sec

    # Window sizes
    baseline_window: int = 100     # Tiles to compute baseline statistics


@dataclass
class AnomalyEvent:
    """Represents a detected anomaly."""
    timestamp: float
    anomaly_type: str
    severity: str  # "warning", "critical"
    description: str
    current_value: float
    threshold_value: float
    affected_sources: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict:
        return {
            "timestamp": self.timestamp,
            "anomaly_type": self.anomaly_type,
            "severity": self.severity,
            "description": self.description,
            "current_value": self.current_value,
            "threshold_value": self.threshold_value,
            "affected_sources": self.affected_sources,
        }


@dataclass
class CoordinationState:
    """Current fleet coordination metrics."""
    si_te: float = 0.0
    csd_tau: float = 0.0
    null_multiplier: float = 0.0
    sources: Dict[str, float] = field(default_factory=dict)
    total_tiles: int = 0
    last_update: float = 0.0


@dataclass
class FleetBaseline:
    """Historical baseline for comparison."""
    si_te_history: deque = field(default_factory=lambda: deque(maxlen=100))
    csd_tau_history: deque = field(default_factory=lambda: deque(maxlen=100))
    source_counts: deque = field(default_factory=lambda: deque(maxlen=50))
    last_anomaly_times: Dict[str, float] = field(default_factory=dict)
    last_known_sources: set = field(default_factory=set)


# ==================== PLATO INTEGRATION ====================

def plato_post(url_path: str, data: Dict) -> bool:
    """POST JSON data to PLATO."""
    try:
        url = f"{PLATO_BASE_URL}{url_path}"
        json_data = json.dumps(data).encode("utf-8")
        req = urllib.request.Request(url, data=json_data, method="POST")
        req.add_header("Content-Type", "application/json")
        with urllib.request.urlopen(req, timeout=5) as response:
            return response.status == 200
    except Exception as e:
        print(f"[anomaly_detector] PLATO POST failed: {e}")
        return False


def plato_get(url_path: str) -> Optional[Dict]:
    """GET JSON data from PLATO."""
    try:
        url = f"{PLATO_BASE_URL}{url_path}"
        req = urllib.request.Request(url, method="GET")
        with urllib.request.urlopen(req, timeout=5) as response:
            return json.loads(response.read().decode())
    except Exception as e:
        print(f"[anomaly_detector] PLATO GET failed: {e}")
        return None


def publish_anomaly(event: AnomalyEvent):
    """Publish anomaly event to PLATO room."""
    tile = {
        "room": ANOMALY_ROOM,
        "source": "topology-anomaly-detector",
        "timestamp": event.timestamp,
        "anomaly_type": event.anomaly_type,
        "severity": event.severity,
        "description": event.description,
        "current_value": event.current_value,
        "threshold_value": event.threshold_value,
        "affected_sources": event.affected_sources,
    }
    plato_post(f"/room/{ANOMALY_ROOM}/submit", tile)
    print(f"[anomaly_detector] Published to {ANOMALY_ROOM}: {event.anomaly_type}")


# ==================== ANOMALY DETECTION ====================

def _cooldown_ok(anomaly_type: str, baseline: FleetBaseline, cooldown: float, now: float) -> bool:
    """Check if enough time has passed since last alert of this type."""
    last_time = baseline.last_anomaly_times.get(anomaly_type, 0.0)
    elapsed = now - last_time
    if elapsed < cooldown:
        print(f"[anomaly_detector] Cooldown: {anomaly_type} last seen {elapsed:.0f}s ago (need {cooldown}s)")
        return False
    return True


def detect_anomalies(state: CoordinationState, config: AnomalyConfig, baseline: FleetBaseline) -> List[AnomalyEvent]:
    """Check current metrics against thresholds. Returns list of new anomaly events."""
    events = []
    now = time.time()

    # 1. SI-TE Collapse — coordination has broken down
    si_te = state.si_te
    if si_te < config.si_te_min:
        if _cooldown_ok("si_te_collapse", baseline, ALERT_COOLDOWN, now):
            severity = "critical" if si_te < config.si_te_min * 0.5 else "warning"
            events.append(AnomalyEvent(
                timestamp=now,
                anomaly_type="si_te_collapse",
                severity=severity,
                description=f"SI-TE dropped to {si_te:.4f} (min={config.si_te_min})",
                current_value=si_te,
                threshold_value=config.si_te_min,
                affected_sources=list(state.sources.keys()),
            ))

    # 2. SI-TE Spike — suspiciously high coordination
    if si_te > config.si_te_max:
        if _cooldown_ok("si_te_spike", baseline, ALERT_COOLDOWN, now):
            events.append(AnomalyEvent(
                timestamp=now,
                anomaly_type="si_te_spike",
                severity="warning",
                description=f"SI-TE spiked to {si_te:.4f} (max={config.si_te_max})",
                current_value=si_te,
                threshold_value=config.si_te_max,
                affected_sources=list(state.sources.keys()),
            ))

    # 3. CSD-τ Anomaly — IAT autocorrelation changed dramatically
    csd_tau = state.csd_tau
    if csd_tau < config.csd_tau_min or csd_tau > config.csd_tau_max:
        if _cooldown_ok("csd_tau_anomaly", baseline, ALERT_COOLDOWN, now):
            threshold = config.csd_tau_min if csd_tau < config.csd_tau_min else config.csd_tau_max
            events.append(AnomalyEvent(
                timestamp=now,
                anomaly_type="csd_tau_anomaly",
                severity="warning",
                description=f"CSD-τ={csd_tau:.4f} outside bounds [{config.csd_tau_min}, {config.csd_tau_max}]",
                current_value=csd_tau,
                threshold_value=threshold,
                affected_sources=list(state.sources.keys()),
            ))

    # 4. Rate of Change — SI-TE moving too fast (system destabilizing)
    if len(baseline.si_te_history) >= 2:
        si_te_delta = abs(si_te - baseline.si_te_history[-1])
        # Scale delta by polling interval to estimate 30-second rate
        scaled_delta = si_te_delta * (30.0 / POLL_INTERVAL)
        if scaled_delta > config.si_te_delta_max:
            if _cooldown_ok("si_te_rapid_change", baseline, ALERT_COOLDOWN, now):
                events.append(AnomalyEvent(
                    timestamp=now,
                    anomaly_type="si_te_rapid_change",
                    severity="warning",
                    description=f"SI-TE changing by {scaled_delta:.4f} per 30s (max={config.si_te_delta_max})",
                    current_value=scaled_delta,
                    threshold_value=config.si_te_delta_max,
                    affected_sources=list(state.sources.keys()),
                ))

    # 5. Rate of Change — CSD-τ moving too fast
    if len(baseline.csd_tau_history) >= 2:
        csd_tau_delta = abs(csd_tau - baseline.csd_tau_history[-1])
        scaled_delta = csd_tau_delta * (30.0 / POLL_INTERVAL)
        if scaled_delta > config.csd_tau_delta_max:
            if _cooldown_ok("csd_tau_rapid_change", baseline, ALERT_COOLDOWN, now):
                events.append(AnomalyEvent(
                    timestamp=now,
                    anomaly_type="csd_tau_rapid_change",
                    severity="warning",
                    description=f"CSD-τ changing by {scaled_delta:.4f} per 30s (max={config.csd_tau_delta_max})",
                    current_value=scaled_delta,
                    threshold_value=config.csd_tau_delta_max,
                    affected_sources=list(state.sources.keys()),
                ))

    # 6. Null Multiplier Spike — coordination significantly above null model
    null_mult = state.null_multiplier
    if null_mult > config.null_mult_max:
        if _cooldown_ok("null_mult_spike", baseline, ALERT_COOLDOWN, now):
            events.append(AnomalyEvent(
                timestamp=now,
                anomaly_type="null_mult_spike",
                severity="warning",
                description=f"Null multiplier={null_mult:.2f}x (max={config.null_mult_max}x)",
                current_value=null_mult,
                threshold_value=config.null_mult_max,
                affected_sources=list(state.sources.keys()),
            ))

    # 7. New Sources — unexpected agents appearing
    current_sources = set(state.sources.keys())
    if len(baseline.last_known_sources) > 0:
        new_sources = current_sources - baseline.last_known_sources
        if len(new_sources) > config.new_source_threshold:
            if _cooldown_ok("source_burst", baseline, ALERT_COOLDOWN, now):
                events.append(AnomalyEvent(
                    timestamp=now,
                    anomaly_type="source_burst",
                    severity="warning",
                    description=f"{len(new_sources)} new sources appeared: {sorted(new_sources)}",
                    current_value=float(len(new_sources)),
                    threshold_value=float(config.new_source_threshold),
                    affected_sources=sorted(new_sources),
                ))

    # Update baseline history
    baseline.si_te_history.append(si_te)
    baseline.csd_tau_history.append(csd_tau)
    baseline.source_counts.append(len(state.sources))
    baseline.last_known_sources = current_sources

    return events


# ==================== HTTP SERVER ====================

class AnomalyHandler(http.server.BaseHTTPRequestHandler):
    """HTTP request handler for anomaly detector API."""

    def do_GET(self):
        """Handle GET requests."""
        if self.path == "/health":
            self.send_health()
        elif self.path == "/status":
            self.send_status()
        elif self.path == "/anomalies":
            self.send_anomalies()
        else:
            self.send_error(404, "Not found")

    def do_POST(self):
        """Handle POST requests."""
        if self.path == "/ingest":
            self.handle_ingest()
        else:
            self.send_error(404, "Not found")

    def send_health(self):
        """Send health check response."""
        response = {
            "status": "ok",
            "detector": "topology-anomaly-detector",
            "tracked_sources": len(self.server.detector.state.sources),
        }
        self.send_json_response(200, response)

    def send_status(self):
        """Send current metrics and baseline state."""
        detector = self.server.detector
        last_anomaly = detector.anomaly_history[-1] if detector.anomaly_history else None

        response = {
            "si_te": detector.state.si_te,
            "csd_tau": detector.state.csd_tau,
            "null_multiplier": detector.state.null_multiplier,
            "active_sources": len(detector.state.sources),
            "source_names": list(detector.state.sources.keys()),
            "total_tiles": detector.state.total_tiles,
            "baseline_window": detector.config.baseline_window,
            "last_update": detector.state.last_update,
            "last_anomaly": last_anomaly.to_dict() if last_anomaly else None,
            "anomaly_count": len(detector.anomaly_history),
        }
        self.send_json_response(200, response)

    def send_anomalies(self):
        """Send recent anomaly history."""
        detector = self.server.detector
        response = {
            "count": len(detector.anomaly_history),
            "anomalies": [event.to_dict() for event in detector.anomaly_history],
        }
        self.send_json_response(200, response)

    def handle_ingest(self):
        """Handle incoming coordination tile."""
        try:
            content_length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(content_length).decode("utf-8")
            data = json.loads(body)

            # Update state from incoming tile
            detector = self.server.detector
            if "si_te" in data:
                detector.state.si_te = data["si_te"]
            if "csd_tau" in data:
                detector.state.csd_tau = data["csd_tau"]
            if "null_multiplier" in data:
                detector.state.null_multiplier = data["null_multiplier"]
            if "sources" in data:
                detector.state.sources = {k: 1.0 for k in data["sources"]}  # Normalize
            if "total_tiles" in data:
                detector.state.total_tiles = data["total_tiles"]
            detector.state.last_update = time.time()

            # Trigger anomaly detection
            events = detect_anomalies(detector.state, detector.config, detector.baseline)
            for event in events:
                print(f"[anomaly_detector] ANOMALY [{event.severity}]: {event.description}")
                detector.anomaly_history.append(event)
                publish_anomaly(event)
                detector.baseline.last_anomaly_times[event.anomaly_type] = event.timestamp

            self.send_json_response(200, {"status": "ingested", "events_detected": len(events)})
        except Exception as e:
            print(f"[anomaly_detector] Ingest error: {e}")
            self.send_json_response(400, {"error": str(e)})

    def send_json_response(self, status_code: int, data: Dict):
        """Send JSON response."""
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(data, indent=2).encode("utf-8"))

    def log_message(self, format, *args):
        """Suppress default logging."""
        pass


class AnomalyDetectorService:
    """Main anomaly detector service."""

    def __init__(self):
        self.state = CoordinationState()
        self.config = AnomalyConfig()
        self.baseline = FleetBaseline()
        self.running = False
        self.anomaly_history: deque[AnomalyEvent] = deque(maxlen=50)
        self.server = None
        self.poll_thread = None

    def poll_state(self):
        """Fetch latest coordination metrics from PLATO."""
        try:
            data = plato_get(f"/room/{COORDINATION_ROOM}/history?limit={POLL_HISTORY_LIMIT}")
            if data and "tiles" in data:
                tiles = data.get("tiles", [])
                if tiles:
                    # Get most recent tile
                    tile = tiles[-1]
                    if "si_te" in tile:
                        self.state.si_te = tile["si_te"]
                    if "csd_tau" in tile:
                        self.state.csd_tau = tile["csd_tau"]
                    if "null_multiplier" in tile:
                        self.state.null_multiplier = tile["null_multiplier"]
                    if "sources" in tile:
                        self.state.sources = {k: 1.0 for k in tile["sources"]}
                    if "total_tiles" in tile:
                        self.state.total_tiles = tile["total_tiles"]
                    self.state.last_update = time.time()
                    return True
        except Exception as e:
            print(f"[anomaly_detector] Poll error: {e}")
        return False

    def detection_loop(self):
        """Background polling and detection loop."""
        while self.running:
            try:
                # Poll PLATO for metrics
                self.poll_state()

                # Detect anomalies
                events = detect_anomalies(self.state, self.config, self.baseline)

                # Process and publish
                for event in events:
                    print(f"[anomaly_detector] ANOMALY [{event.severity}]: {event.description}")
                    self.anomaly_history.append(event)
                    publish_anomaly(event)
                    self.baseline.last_anomaly_times[event.anomaly_type] = event.timestamp

            except Exception as e:
                print(f"[anomaly_detector] Detection loop error: {e}")

            time.sleep(POLL_INTERVAL)

    def run(self):
        """Start the service (HTTP server + polling loop)."""
        self.running = True
        print("[anomaly_detector] Starting fleet coordination anomaly detector")
        print(f"[anomaly_detector] HTTP endpoint: http://localhost:{HTTP_PORT}")
        print(f"[anomaly_detector] PLATO: {PLATO_BASE_URL}")
        print(f"[anomaly_detector] Polling {COORDINATION_ROOM} every {POLL_INTERVAL}s")
        print(f"[anomaly_detector] Publishing anomalies to {ANOMALY_ROOM}")
        print(f"[anomaly_detector] Thresholds: SI-TE<{self.config.si_te_min}, SI-TE>{self.config.si_te_max}")
        print(f"[anomaly_detector] Thresholds: null_mult>{self.config.null_mult_max}x, alert_cooldown={ALERT_COOLDOWN}s")

        # Start polling thread
        self.poll_thread = threading.Thread(target=self.detection_loop, daemon=True)
        self.poll_thread.start()

        # Start HTTP server
        socketserver.TCPServer.allow_reuse_address = True
        self.server = socketserver.TCPServer(("localhost", HTTP_PORT), AnomalyHandler)
        self.server.detector = self

        try:
            print(f"[anomaly_detector] HTTP server running on port {HTTP_PORT}")
            self.server.serve_forever()
        except KeyboardInterrupt:
            self.shutdown()
        finally:
            self.running = False

    def shutdown(self):
        """Graceful shutdown."""
        print("\n[anomaly_detector] Shutting down...")
        self.running = False
        if self.server:
            self.server.shutdown()
        if self.poll_thread:
            self.poll_thread.join(timeout=5)
        print("[anomaly_detector] Stopped")


# ==================== ENTRY POINT ====================

if __name__ == "__main__":
    detector = AnomalyDetectorService()
    detector.run()