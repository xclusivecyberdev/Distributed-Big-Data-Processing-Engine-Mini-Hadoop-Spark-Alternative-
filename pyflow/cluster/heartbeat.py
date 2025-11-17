"""Heartbeat monitoring for worker health."""

import time
import threading
from typing import Dict, Callable, Optional
from dataclasses import dataclass
from pyflow.utils.logger import setup_logger


@dataclass
class WorkerStatus:
    """Status information for a worker node."""

    worker_id: str
    host: str
    port: int
    last_heartbeat: float
    status: str = "alive"  # alive, suspect, dead
    cpu_usage: float = 0.0
    memory_usage: float = 0.0
    active_tasks: int = 0
    completed_tasks: int = 0
    failed_tasks: int = 0

    def update_heartbeat(self, metrics: dict = None):
        """Update heartbeat timestamp and metrics."""
        self.last_heartbeat = time.time()
        self.status = "alive"

        if metrics:
            self.cpu_usage = metrics.get("cpu_usage", self.cpu_usage)
            self.memory_usage = metrics.get("memory_usage", self.memory_usage)
            self.active_tasks = metrics.get("active_tasks", self.active_tasks)

    def time_since_heartbeat(self) -> float:
        """Get time elapsed since last heartbeat."""
        return time.time() - self.last_heartbeat

    def is_alive(self, timeout: float = 30) -> bool:
        """Check if worker is alive based on heartbeat timeout."""
        return self.time_since_heartbeat() < timeout

    def to_dict(self) -> dict:
        """Convert to dictionary."""
        return {
            "worker_id": self.worker_id,
            "host": self.host,
            "port": self.port,
            "last_heartbeat": self.last_heartbeat,
            "time_since_heartbeat": self.time_since_heartbeat(),
            "status": self.status,
            "cpu_usage": self.cpu_usage,
            "memory_usage": self.memory_usage,
            "active_tasks": self.active_tasks,
            "completed_tasks": self.completed_tasks,
            "failed_tasks": self.failed_tasks,
        }


class HeartbeatMonitor:
    """Monitors worker heartbeats and detects failures."""

    def __init__(self, heartbeat_interval: float = 5, timeout: float = 30,
                 on_worker_failed: Optional[Callable[[str], None]] = None):
        """
        Initialize heartbeat monitor.

        Args:
            heartbeat_interval: How often to check heartbeats (seconds)
            timeout: Heartbeat timeout threshold (seconds)
            on_worker_failed: Callback when worker is detected as failed
        """
        self.heartbeat_interval = heartbeat_interval
        self.timeout = timeout
        self.on_worker_failed = on_worker_failed

        self.workers: Dict[str, WorkerStatus] = {}
        self.running = False
        self.monitor_thread: Optional[threading.Thread] = None
        self.lock = threading.Lock()
        self.logger = setup_logger("HeartbeatMonitor")

    def register_worker(self, worker_id: str, host: str, port: int) -> WorkerStatus:
        """Register a new worker."""
        with self.lock:
            status = WorkerStatus(
                worker_id=worker_id,
                host=host,
                port=port,
                last_heartbeat=time.time()
            )
            self.workers[worker_id] = status
            self.logger.info(f"Registered worker {worker_id} at {host}:{port}")
            return status

    def unregister_worker(self, worker_id: str):
        """Unregister a worker."""
        with self.lock:
            if worker_id in self.workers:
                del self.workers[worker_id]
                self.logger.info(f"Unregistered worker {worker_id}")

    def update_heartbeat(self, worker_id: str, metrics: dict = None):
        """Update heartbeat for a worker."""
        with self.lock:
            if worker_id in self.workers:
                self.workers[worker_id].update_heartbeat(metrics)

    def get_worker_status(self, worker_id: str) -> Optional[WorkerStatus]:
        """Get status for a specific worker."""
        with self.lock:
            return self.workers.get(worker_id)

    def get_all_workers(self) -> Dict[str, WorkerStatus]:
        """Get all worker statuses."""
        with self.lock:
            return dict(self.workers)

    def get_alive_workers(self) -> Dict[str, WorkerStatus]:
        """Get all alive workers."""
        with self.lock:
            return {
                wid: status for wid, status in self.workers.items()
                if status.is_alive(self.timeout)
            }

    def start(self):
        """Start monitoring heartbeats."""
        if self.running:
            return

        self.running = True
        self.monitor_thread = threading.Thread(target=self._monitor_loop, daemon=True)
        self.monitor_thread.start()
        self.logger.info("Heartbeat monitor started")

    def stop(self):
        """Stop monitoring heartbeats."""
        self.running = False
        if self.monitor_thread:
            self.monitor_thread.join(timeout=5)
        self.logger.info("Heartbeat monitor stopped")

    def _monitor_loop(self):
        """Main monitoring loop."""
        while self.running:
            self._check_heartbeats()
            time.sleep(self.heartbeat_interval)

    def _check_heartbeats(self):
        """Check all worker heartbeats and detect failures."""
        with self.lock:
            current_time = time.time()

            for worker_id, status in list(self.workers.items()):
                time_since = current_time - status.last_heartbeat

                if time_since > self.timeout:
                    if status.status == "alive":
                        # Worker just became suspect
                        status.status = "suspect"
                        self.logger.warning(
                            f"Worker {worker_id} suspect (no heartbeat for {time_since:.1f}s)"
                        )

                    if time_since > self.timeout * 2:
                        # Worker is dead
                        if status.status != "dead":
                            status.status = "dead"
                            self.logger.error(f"Worker {worker_id} marked as dead")

                            # Trigger failure callback
                            if self.on_worker_failed:
                                try:
                                    self.on_worker_failed(worker_id)
                                except Exception as e:
                                    self.logger.error(
                                        f"Error in worker failure callback: {e}"
                                    )

    def get_statistics(self) -> dict:
        """Get monitoring statistics."""
        with self.lock:
            total = len(self.workers)
            alive = sum(1 for w in self.workers.values() if w.status == "alive")
            suspect = sum(1 for w in self.workers.values() if w.status == "suspect")
            dead = sum(1 for w in self.workers.values() if w.status == "dead")

            return {
                "total_workers": total,
                "alive": alive,
                "suspect": suspect,
                "dead": dead,
                "workers": {wid: w.to_dict() for wid, w in self.workers.items()},
            }
