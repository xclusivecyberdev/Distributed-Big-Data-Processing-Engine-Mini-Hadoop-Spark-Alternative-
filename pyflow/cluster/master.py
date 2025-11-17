"""Master node (cluster manager) implementation."""

import time
import threading
import click
from flask import Flask, request, jsonify
from typing import Dict, List, Optional
from pyflow.cluster.scheduler import Scheduler, Job
from pyflow.cluster.heartbeat import HeartbeatMonitor
from pyflow.core.task import Task
from pyflow.utils.logger import setup_logger
from pyflow.utils.config import config


class ClusterMaster:
    """
    Master node that coordinates the distributed cluster.

    Responsibilities:
    - Job scheduling and task allocation
    - Worker registration and health monitoring
    - Fault tolerance and task retry
    - Cluster state management
    """

    def __init__(self, host: str = "0.0.0.0", port: int = 5000):
        """
        Initialize the cluster master.

        Args:
            host: Host to bind to
            port: Port to listen on
        """
        self.host = host
        self.port = port
        self.master_id = f"master-{int(time.time())}"

        # Initialize components
        self.scheduler = Scheduler(max_retries=config.get("task.max_retries"))
        self.heartbeat_monitor = HeartbeatMonitor(
            heartbeat_interval=config.get("master.heartbeat_interval"),
            timeout=config.get("master.heartbeat_timeout"),
            on_worker_failed=self._handle_worker_failure
        )

        # State
        self.running = False
        self.start_time = time.time()

        # Flask app for REST API
        self.app = Flask(__name__)
        self._setup_routes()

        # Background threads
        self.scheduler_thread: Optional[threading.Thread] = None

        self.logger = setup_logger("ClusterMaster")

    def _setup_routes(self):
        """Setup Flask routes for the REST API."""

        @self.app.route("/health", methods=["GET"])
        def health():
            """Health check endpoint."""
            return jsonify({
                "status": "healthy",
                "master_id": self.master_id,
                "uptime": time.time() - self.start_time,
                "workers": len(self.heartbeat_monitor.get_alive_workers())
            })

        @self.app.route("/workers/register", methods=["POST"])
        def register_worker():
            """Register a new worker node."""
            data = request.json
            worker_id = data.get("worker_id")
            host = data.get("host")
            port = data.get("port")

            if not all([worker_id, host, port]):
                return jsonify({"error": "Missing required fields"}), 400

            status = self.heartbeat_monitor.register_worker(worker_id, host, port)
            self.logger.info(f"Worker registered: {worker_id} at {host}:{port}")

            return jsonify({
                "success": True,
                "worker_id": worker_id,
                "status": status.to_dict()
            })

        @self.app.route("/workers/unregister", methods=["POST"])
        def unregister_worker():
            """Unregister a worker node."""
            data = request.json
            worker_id = data.get("worker_id")

            if not worker_id:
                return jsonify({"error": "Missing worker_id"}), 400

            self.heartbeat_monitor.unregister_worker(worker_id)
            return jsonify({"success": True})

        @self.app.route("/workers/heartbeat", methods=["POST"])
        def worker_heartbeat():
            """Receive heartbeat from worker."""
            data = request.json
            worker_id = data.get("worker_id")
            metrics = data.get("metrics", {})

            if not worker_id:
                return jsonify({"error": "Missing worker_id"}), 400

            self.heartbeat_monitor.update_heartbeat(worker_id, metrics)
            return jsonify({"success": True})

        @self.app.route("/workers", methods=["GET"])
        def list_workers():
            """List all workers."""
            workers = self.heartbeat_monitor.get_all_workers()
            return jsonify({
                "workers": {wid: w.to_dict() for wid, w in workers.items()}
            })

        @self.app.route("/jobs/submit", methods=["POST"])
        def submit_job():
            """Submit a new job."""
            data = request.json
            name = data.get("name", "Unnamed Job")
            tasks_data = data.get("tasks", [])
            priority = data.get("priority", 0)
            metadata = data.get("metadata", {})

            # This is a simplified version - in practice, tasks would be
            # constructed from a more detailed job specification
            tasks = []  # Tasks would be built from job spec

            job_id = self.scheduler.submit_job(name, tasks, priority, metadata)

            return jsonify({
                "success": True,
                "job_id": job_id
            })

        @self.app.route("/jobs/<job_id>", methods=["GET"])
        def get_job(job_id):
            """Get job status."""
            job = self.scheduler.get_job(job_id)
            if not job:
                return jsonify({"error": "Job not found"}), 404

            return jsonify(job.to_dict())

        @self.app.route("/jobs", methods=["GET"])
        def list_jobs():
            """List all jobs."""
            jobs = {jid: job.to_dict() for jid, job in self.scheduler.jobs.items()}
            return jsonify({"jobs": jobs})

        @self.app.route("/tasks/completed", methods=["POST"])
        def task_completed():
            """Report task completion."""
            data = request.json
            task_id = data.get("task_id")
            result = data.get("result")

            if not task_id:
                return jsonify({"error": "Missing task_id"}), 400

            self.scheduler.task_completed(task_id, result)
            return jsonify({"success": True})

        @self.app.route("/tasks/failed", methods=["POST"])
        def task_failed():
            """Report task failure."""
            data = request.json
            task_id = data.get("task_id")
            error = data.get("error", "Unknown error")

            if not task_id:
                return jsonify({"error": "Missing task_id"}), 400

            self.scheduler.task_failed(task_id, error)
            return jsonify({"success": True})

        @self.app.route("/stats", methods=["GET"])
        def get_stats():
            """Get cluster statistics."""
            return jsonify({
                "master_id": self.master_id,
                "uptime": time.time() - self.start_time,
                "scheduler": self.scheduler.get_statistics(),
                "heartbeat": self.heartbeat_monitor.get_statistics(),
            })

    def _handle_worker_failure(self, worker_id: str):
        """Handle worker failure by rescheduling its tasks."""
        self.logger.error(f"Handling failure of worker: {worker_id}")
        self.scheduler.worker_failed(worker_id)

    def _scheduler_loop(self):
        """Background loop for task scheduling."""
        while self.running:
            try:
                # Get available workers
                alive_workers = self.heartbeat_monitor.get_alive_workers()
                available_worker_ids = list(alive_workers.keys())

                if not available_worker_ids:
                    time.sleep(1)
                    continue

                # Schedule tasks to workers
                assignments = self.scheduler.schedule_tasks(available_worker_ids)

                # Send tasks to workers (simplified - in practice would use RPC)
                for worker_id, tasks in assignments.items():
                    if tasks:
                        self.logger.info(
                            f"Assigned {len(tasks)} tasks to worker {worker_id}"
                        )
                        # In a real implementation, we would send tasks via RPC
                        # For now, workers would poll for tasks

            except Exception as e:
                self.logger.error(f"Error in scheduler loop: {e}")

            time.sleep(2)  # Schedule every 2 seconds

    def start(self):
        """Start the master node."""
        if self.running:
            self.logger.warning("Master already running")
            return

        self.running = True
        self.logger.info(f"Starting cluster master on {self.host}:{self.port}")

        # Start heartbeat monitor
        self.heartbeat_monitor.start()

        # Start scheduler loop
        self.scheduler_thread = threading.Thread(
            target=self._scheduler_loop, daemon=True
        )
        self.scheduler_thread.start()

        # Start Flask app
        self.logger.info("Master node ready")
        self.app.run(host=self.host, port=self.port, threaded=True)

    def stop(self):
        """Stop the master node."""
        self.logger.info("Stopping cluster master")
        self.running = False

        # Stop heartbeat monitor
        self.heartbeat_monitor.stop()

        # Wait for scheduler thread
        if self.scheduler_thread:
            self.scheduler_thread.join(timeout=5)

        self.logger.info("Master node stopped")


@click.command()
@click.option("--host", default="0.0.0.0", help="Host to bind to")
@click.option("--port", default=5000, type=int, help="Port to listen on")
def main(host: str, port: int):
    """Start the PyFlow cluster master node."""
    master = ClusterMaster(host=host, port=port)

    try:
        master.start()
    except KeyboardInterrupt:
        print("\nShutting down master node...")
        master.stop()


if __name__ == "__main__":
    main()
