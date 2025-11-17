"""Web-based monitoring dashboard."""

import click
import requests
from flask import Flask, render_template_string, jsonify
from flask_cors import CORS
from pyflow.utils.logger import setup_logger


# HTML template for the dashboard
DASHBOARD_HTML = """
<!DOCTYPE html>
<html>
<head>
    <title>PyFlow Monitoring Dashboard</title>
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body { font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif; background: #f5f5f5; }
        .header { background: #2c3e50; color: white; padding: 20px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); }
        .header h1 { font-size: 28px; }
        .container { max-width: 1400px; margin: 0 auto; padding: 20px; }
        .metrics-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(300px, 1fr)); gap: 20px; margin-bottom: 30px; }
        .card { background: white; border-radius: 8px; padding: 20px; box-shadow: 0 2px 8px rgba(0,0,0,0.1); }
        .card h2 { color: #2c3e50; font-size: 18px; margin-bottom: 15px; border-bottom: 2px solid #3498db; padding-bottom: 10px; }
        .metric { display: flex; justify-content: space-between; padding: 10px 0; border-bottom: 1px solid #ecf0f1; }
        .metric:last-child { border-bottom: none; }
        .metric-label { color: #7f8c8d; font-weight: 500; }
        .metric-value { color: #2c3e50; font-weight: bold; }
        .status-badge { display: inline-block; padding: 4px 12px; border-radius: 12px; font-size: 12px; font-weight: bold; }
        .status-alive { background: #2ecc71; color: white; }
        .status-dead { background: #e74c3c; color: white; }
        .status-suspect { background: #f39c12; color: white; }
        .worker-list { list-style: none; }
        .worker-item { background: #ecf0f1; margin: 8px 0; padding: 12px; border-radius: 4px; }
        .worker-item strong { color: #2c3e50; }
        .refresh-info { text-align: center; color: #7f8c8d; margin-top: 20px; font-size: 14px; }
        .job-table { width: 100%; border-collapse: collapse; margin-top: 10px; }
        .job-table th, .job-table td { padding: 12px; text-align: left; border-bottom: 1px solid #ecf0f1; }
        .job-table th { background: #f8f9fa; color: #2c3e50; font-weight: 600; }
        .progress-bar { width: 100%; height: 20px; background: #ecf0f1; border-radius: 10px; overflow: hidden; }
        .progress-fill { height: 100%; background: #3498db; transition: width 0.3s; }
    </style>
    <script>
        async function refreshData() {
            try {
                const response = await fetch('{{ stats_url }}');
                const data = await response.json();

                // Update cluster stats
                document.getElementById('cluster-uptime').textContent = formatDuration(data.uptime);

                // Update scheduler stats
                const scheduler = data.scheduler;
                document.getElementById('total-jobs').textContent = scheduler.total_jobs;
                document.getElementById('running-jobs').textContent = scheduler.running_jobs;
                document.getElementById('completed-jobs').textContent = scheduler.completed_jobs;
                document.getElementById('running-tasks').textContent = scheduler.running_tasks;
                document.getElementById('completed-tasks').textContent = scheduler.completed_tasks;

                // Update heartbeat stats
                const heartbeat = data.heartbeat;
                document.getElementById('total-workers').textContent = heartbeat.total_workers;
                document.getElementById('alive-workers').textContent = heartbeat.alive;
                document.getElementById('dead-workers').textContent = heartbeat.dead;

                // Update workers list
                const workersList = document.getElementById('workers-list');
                workersList.innerHTML = '';

                for (const [workerId, worker] of Object.entries(heartbeat.workers)) {
                    const li = document.createElement('li');
                    li.className = 'worker-item';

                    let statusClass = 'status-alive';
                    if (worker.status === 'dead') statusClass = 'status-dead';
                    else if (worker.status === 'suspect') statusClass = 'status-suspect';

                    li.innerHTML = `
                        <strong>${workerId}</strong>
                        <span class="status-badge ${statusClass}">${worker.status.toUpperCase()}</span>
                        <br>
                        <small>CPU: ${worker.cpu_usage.toFixed(1)}% | Memory: ${worker.memory_usage.toFixed(1)}% | Tasks: ${worker.active_tasks}</small>
                    `;
                    workersList.appendChild(li);
                }

            } catch (error) {
                console.error('Error fetching stats:', error);
            }
        }

        function formatDuration(seconds) {
            const hours = Math.floor(seconds / 3600);
            const minutes = Math.floor((seconds % 3600) / 60);
            const secs = Math.floor(seconds % 60);
            return `${hours}h ${minutes}m ${secs}s`;
        }

        // Refresh every 5 seconds
        setInterval(refreshData, 5000);
        refreshData();
    </script>
</head>
<body>
    <div class="header">
        <h1>🚀 PyFlow Monitoring Dashboard</h1>
        <p>Distributed Big Data Processing Engine</p>
    </div>

    <div class="container">
        <div class="metrics-grid">
            <div class="card">
                <h2>📊 Cluster Overview</h2>
                <div class="metric">
                    <span class="metric-label">Master ID</span>
                    <span class="metric-value">{{ master_id }}</span>
                </div>
                <div class="metric">
                    <span class="metric-label">Uptime</span>
                    <span class="metric-value" id="cluster-uptime">-</span>
                </div>
                <div class="metric">
                    <span class="metric-label">Master URL</span>
                    <span class="metric-value">{{ master_url }}</span>
                </div>
            </div>

            <div class="card">
                <h2>⚙️ Job Scheduler</h2>
                <div class="metric">
                    <span class="metric-label">Total Jobs</span>
                    <span class="metric-value" id="total-jobs">0</span>
                </div>
                <div class="metric">
                    <span class="metric-label">Running Jobs</span>
                    <span class="metric-value" id="running-jobs">0</span>
                </div>
                <div class="metric">
                    <span class="metric-label">Completed Jobs</span>
                    <span class="metric-value" id="completed-jobs">0</span>
                </div>
                <div class="metric">
                    <span class="metric-label">Running Tasks</span>
                    <span class="metric-value" id="running-tasks">0</span>
                </div>
                <div class="metric">
                    <span class="metric-label">Completed Tasks</span>
                    <span class="metric-value" id="completed-tasks">0</span>
                </div>
            </div>

            <div class="card">
                <h2>💻 Worker Nodes</h2>
                <div class="metric">
                    <span class="metric-label">Total Workers</span>
                    <span class="metric-value" id="total-workers">0</span>
                </div>
                <div class="metric">
                    <span class="metric-label">Alive</span>
                    <span class="metric-value" id="alive-workers">0</span>
                </div>
                <div class="metric">
                    <span class="metric-label">Dead</span>
                    <span class="metric-value" id="dead-workers">0</span>
                </div>
            </div>
        </div>

        <div class="card">
            <h2>👷 Worker Status</h2>
            <ul class="worker-list" id="workers-list">
                <li style="text-align: center; color: #7f8c8d;">Loading workers...</li>
            </ul>
        </div>

        <div class="refresh-info">
            Auto-refreshing every 5 seconds
        </div>
    </div>
</body>
</html>
"""


class MonitoringDashboard:
    """Web-based monitoring dashboard for PyFlow."""

    def __init__(self, master_url: str, port: int = 8080):
        """
        Initialize the dashboard.

        Args:
            master_url: URL of the master node
            port: Port to run dashboard on
        """
        self.master_url = master_url.rstrip("/")
        self.port = port
        self.app = Flask(__name__)
        CORS(self.app)

        self.logger = setup_logger("Dashboard")
        self._setup_routes()

    def _setup_routes(self):
        """Setup Flask routes."""

        @self.app.route("/")
        def index():
            """Main dashboard page."""
            # Get initial stats
            try:
                response = requests.get(f"{self.master_url}/stats", timeout=5)
                stats = response.json()
                master_id = stats.get("master_id", "unknown")
            except:
                master_id = "unknown"

            return render_template_string(
                DASHBOARD_HTML,
                master_id=master_id,
                master_url=self.master_url,
                stats_url=f"{self.master_url}/stats"
            )

        @self.app.route("/api/stats")
        def get_stats():
            """Proxy stats from master."""
            try:
                response = requests.get(f"{self.master_url}/stats", timeout=5)
                return jsonify(response.json())
            except Exception as e:
                return jsonify({"error": str(e)}), 500

        @self.app.route("/api/workers")
        def get_workers():
            """Proxy workers from master."""
            try:
                response = requests.get(f"{self.master_url}/workers", timeout=5)
                return jsonify(response.json())
            except Exception as e:
                return jsonify({"error": str(e)}), 500

        @self.app.route("/api/jobs")
        def get_jobs():
            """Proxy jobs from master."""
            try:
                response = requests.get(f"{self.master_url}/jobs", timeout=5)
                return jsonify(response.json())
            except Exception as e:
                return jsonify({"error": str(e)}), 500

    def start(self):
        """Start the dashboard."""
        self.logger.info(f"Starting monitoring dashboard on port {self.port}")
        self.logger.info(f"Connected to master: {self.master_url}")
        self.logger.info(f"Dashboard URL: http://localhost:{self.port}")

        self.app.run(host="0.0.0.0", port=self.port, debug=False)


@click.command()
@click.option("--master", default="http://localhost:5000", help="Master node URL")
@click.option("--port", default=8080, type=int, help="Dashboard port")
def main(master: str, port: int):
    """Start the PyFlow monitoring dashboard."""
    if not master.startswith("http"):
        master = f"http://{master}"

    dashboard = MonitoringDashboard(master_url=master, port=port)

    try:
        dashboard.start()
    except KeyboardInterrupt:
        print("\nShutting down dashboard...")


if __name__ == "__main__":
    main()
