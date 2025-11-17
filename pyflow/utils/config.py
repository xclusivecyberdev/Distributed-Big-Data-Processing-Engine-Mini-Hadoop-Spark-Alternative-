"""Configuration management for PyFlow."""

import os
from typing import Dict, Any


class PyFlowConfig:
    """Central configuration management for PyFlow."""

    def __init__(self):
        self.config: Dict[str, Any] = {
            # Master configuration
            "master.host": os.getenv("PYFLOW_MASTER_HOST", "localhost"),
            "master.port": int(os.getenv("PYFLOW_MASTER_PORT", "5000")),
            "master.heartbeat_interval": 5,  # seconds
            "master.heartbeat_timeout": 30,  # seconds

            # Worker configuration
            "worker.cores": int(os.getenv("PYFLOW_WORKER_CORES", "4")),
            "worker.memory": os.getenv("PYFLOW_WORKER_MEMORY", "4g"),
            "worker.heartbeat_interval": 3,  # seconds

            # Task execution
            "task.max_retries": 3,
            "task.retry_delay": 1,  # seconds
            "task.timeout": 300,  # seconds

            # Storage
            "storage.replication_factor": 2,
            "storage.block_size": 64 * 1024 * 1024,  # 64 MB
            "storage.consistency": "eventual",  # or "strong"

            # Execution
            "execution.parallelism": 8,
            "execution.shuffle_partitions": 200,
            "execution.memory_fraction": 0.6,  # 60% for execution
            "execution.storage_fraction": 0.3,  # 30% for storage

            # Monitoring
            "monitoring.port": int(os.getenv("PYFLOW_MONITOR_PORT", "8080")),
            "monitoring.metrics_interval": 10,  # seconds

            # Serialization
            "serialization.format": "msgpack",  # or "pickle"
        }

    def get(self, key: str, default: Any = None) -> Any:
        """Get configuration value."""
        return self.config.get(key, default)

    def set(self, key: str, value: Any):
        """Set configuration value."""
        self.config[key] = value

    def update(self, config_dict: Dict[str, Any]):
        """Update multiple configuration values."""
        self.config.update(config_dict)


# Global configuration instance
config = PyFlowConfig()
