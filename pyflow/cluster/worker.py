"""Worker node implementation."""

import time
import threading
import uuid
import psutil
import requests
import click
from flask import Flask, request, jsonify
from typing import Dict, Optional
from queue import Queue
from pyflow.core.task import Task, execute_task, TaskStatus
from pyflow.utils.logger import setup_logger
from pyflow.utils.config import config
from pyflow.utils.network import get_local_ip


class WorkerNode:
    """
    Worker node that executes tasks assigned by the master.

    Responsibilities:
    - Task execution
    - Heartbeat reporting
    - Data partition storage
    - Resource monitoring
    """

    def __init__(self, master_url: str, host: str = None, port: int = 5001,
                 cores: int = None):
        """
        Initialize the worker node.

        Args:
            master_url: URL of the master node
            host: Host to bind to (auto-detect if None)
            port: Port to listen on
            cores: Number of CPU cores (auto-detect if None)
        """
        self.master_url = master_url.rstrip("/")
        self.host = host or get_local_ip()
        self.port = port
        self.cores = cores or psutil.cpu_count()

        self.worker_id = f"worker-{uuid.uuid4().hex[:8]}"

        # Task management
        self.task_queue: Queue = Queue()
        self.active_tasks: Dict[str, Task] = {}
        self.completed_tasks = 0
        self.failed_tasks = 0

        # Data storage
        self.partitions: Dict[int, list] = {}  # partition_id -> data

        # State
        self.running = False
        self.registered = False

        # Flask app for receiving tasks
        self.app = Flask(__name__)
        self._setup_routes()

        # Background threads
        self.heartbeat_thread: Optional[threading.Thread] = None
        self.executor_threads: list = []

        self.logger = setup_logger(f"Worker-{self.worker_id}")

    def _setup_routes(self):
        """Setup Flask routes for the REST API."""

        @self.app.route("/health", methods=["GET"])
        def health():
            """Health check endpoint."""
            return jsonify({
                "status": "healthy",
                "worker_id": self.worker_id,
                "active_tasks": len(self.active_tasks),
                "completed_tasks": self.completed_tasks,
                "failed_tasks": self.failed_tasks
            })

        @self.app.route("/tasks/execute", methods=["POST"])
        def execute_task_endpoint():
            """Receive a task to execute."""
            data = request.json
            # In a real implementation, we would deserialize the task
            # For now, this is a simplified placeholder
            task_id = data.get("task_id")

            if not task_id:
                return jsonify({"error": "Missing task_id"}), 400

            self.logger.info(f"Received task: {task_id}")
            # Add task to queue
            # self.task_queue.put(task)

            return jsonify({"success": True})

        @self.app.route("/partitions/<int:partition_id>", methods=["GET"])
        def get_partition(partition_id):
            """Get data for a partition."""
            if partition_id not in self.partitions:
                return jsonify({"error": "Partition not found"}), 404

            return jsonify({
                "partition_id": partition_id,
                "record_count": len(self.partitions[partition_id])
            })

        @self.app.route("/partitions/<int:partition_id>", methods=["POST"])
        def store_partition(partition_id):
            """Store partition data."""
            data = request.json.get("data", [])
            self.partitions[partition_id] = data
            self.logger.info(f"Stored partition {partition_id} with {len(data)} records")

            return jsonify({"success": True})

    def register_with_master(self) -> bool:
        """Register this worker with the master node."""
        try:
            response = requests.post(
                f"{self.master_url}/workers/register",
                json={
                    "worker_id": self.worker_id,
                    "host": self.host,
                    "port": self.port,
                    "cores": self.cores
                },
                timeout=5
            )

            if response.status_code == 200:
                self.registered = True
                self.logger.info(f"Registered with master at {self.master_url}")
                return True
            else:
                self.logger.error(f"Failed to register: {response.text}")
                return False

        except Exception as e:
            self.logger.error(f"Error registering with master: {e}")
            return False

    def unregister_from_master(self):
        """Unregister this worker from the master node."""
        try:
            requests.post(
                f"{self.master_url}/workers/unregister",
                json={"worker_id": self.worker_id},
                timeout=5
            )
            self.logger.info("Unregistered from master")
        except Exception as e:
            self.logger.error(f"Error unregistering: {e}")

    def send_heartbeat(self):
        """Send heartbeat to master with metrics."""
        try:
            # Collect metrics
            cpu_percent = psutil.cpu_percent(interval=0.1)
            memory = psutil.virtual_memory()

            metrics = {
                "cpu_usage": cpu_percent,
                "memory_usage": memory.percent,
                "active_tasks": len(self.active_tasks),
                "completed_tasks": self.completed_tasks,
                "failed_tasks": self.failed_tasks
            }

            response = requests.post(
                f"{self.master_url}/workers/heartbeat",
                json={
                    "worker_id": self.worker_id,
                    "metrics": metrics
                },
                timeout=5
            )

            if response.status_code != 200:
                self.logger.warning(f"Heartbeat failed: {response.text}")

        except Exception as e:
            self.logger.error(f"Error sending heartbeat: {e}")

    def _heartbeat_loop(self):
        """Background loop for sending heartbeats."""
        interval = config.get("worker.heartbeat_interval")

        while self.running:
            self.send_heartbeat()
            time.sleep(interval)

    def _executor_loop(self):
        """Background loop for executing tasks."""
        while self.running:
            try:
                # Get task from queue (with timeout)
                if not self.task_queue.empty():
                    task = self.task_queue.get(timeout=1)

                    # Execute task
                    self.active_tasks[task.task_id] = task
                    self._execute_task(task)
                else:
                    time.sleep(0.5)

            except Exception as e:
                self.logger.error(f"Error in executor loop: {e}")

    def _execute_task(self, task: Task):
        """Execute a single task."""
        self.logger.info(f"Executing task: {task.task_id}")

        try:
            # Get input data from partitions
            input_data = []
            for partition_id in task.input_partitions:
                if partition_id in self.partitions:
                    input_data.extend(self.partitions[partition_id])

            # Execute the task
            result = execute_task(task, input_data)

            # Store result in output partition
            if result.success:
                self.partitions[task.output_partition] = result.data
                self.completed_tasks += 1

                # Report completion to master
                self._report_task_completed(task.task_id, result.data)

                self.logger.info(
                    f"Task completed: {task.task_id} "
                    f"(output: {len(result.data)} records)"
                )
            else:
                self.failed_tasks += 1
                self._report_task_failed(task.task_id, result.error)
                self.logger.error(f"Task failed: {task.task_id} - {result.error}")

        except Exception as e:
            self.failed_tasks += 1
            self._report_task_failed(task.task_id, str(e))
            self.logger.error(f"Error executing task: {e}")

        finally:
            if task.task_id in self.active_tasks:
                del self.active_tasks[task.task_id]

    def _report_task_completed(self, task_id: str, result: any):
        """Report task completion to master."""
        try:
            requests.post(
                f"{self.master_url}/tasks/completed",
                json={
                    "task_id": task_id,
                    "worker_id": self.worker_id,
                    "result": result
                },
                timeout=5
            )
        except Exception as e:
            self.logger.error(f"Error reporting task completion: {e}")

    def _report_task_failed(self, task_id: str, error: str):
        """Report task failure to master."""
        try:
            requests.post(
                f"{self.master_url}/tasks/failed",
                json={
                    "task_id": task_id,
                    "worker_id": self.worker_id,
                    "error": error
                },
                timeout=5
            )
        except Exception as e:
            self.logger.error(f"Error reporting task failure: {e}")

    def start(self):
        """Start the worker node."""
        if self.running:
            self.logger.warning("Worker already running")
            return

        self.logger.info(f"Starting worker node on {self.host}:{self.port}")

        # Register with master
        if not self.register_with_master():
            self.logger.error("Failed to register with master, exiting")
            return

        self.running = True

        # Start heartbeat thread
        self.heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop, daemon=True
        )
        self.heartbeat_thread.start()

        # Start executor threads
        for i in range(self.cores):
            thread = threading.Thread(target=self._executor_loop, daemon=True)
            thread.start()
            self.executor_threads.append(thread)

        # Start Flask app
        self.logger.info("Worker node ready")
        self.app.run(host=self.host, port=self.port, threaded=True)

    def stop(self):
        """Stop the worker node."""
        self.logger.info("Stopping worker node")
        self.running = False

        # Unregister from master
        self.unregister_from_master()

        # Wait for threads
        if self.heartbeat_thread:
            self.heartbeat_thread.join(timeout=5)

        for thread in self.executor_threads:
            thread.join(timeout=5)

        self.logger.info("Worker node stopped")


@click.command()
@click.option("--master", required=True, help="Master node URL (e.g., http://localhost:5000)")
@click.option("--host", default=None, help="Host to bind to (auto-detect if not specified)")
@click.option("--port", default=5001, type=int, help="Port to listen on")
@click.option("--cores", default=None, type=int, help="Number of CPU cores (auto-detect if not specified)")
def main(master: str, host: str, port: int, cores: int):
    """Start a PyFlow worker node."""
    # Ensure master URL has protocol
    if not master.startswith("http"):
        master = f"http://{master}"

    worker = WorkerNode(
        master_url=master,
        host=host,
        port=port,
        cores=cores
    )

    try:
        worker.start()
    except KeyboardInterrupt:
        print("\nShutting down worker node...")
        worker.stop()


if __name__ == "__main__":
    main()
