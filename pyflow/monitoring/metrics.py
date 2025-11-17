"""Metrics collection for monitoring."""

import time
import psutil
from typing import Dict, List
from dataclasses import dataclass, field
from collections import defaultdict


@dataclass
class MetricPoint:
    """A single metric data point."""
    timestamp: float
    value: float
    tags: Dict[str, str] = field(default_factory=dict)


class MetricsCollector:
    """Collects and stores metrics."""

    def __init__(self):
        self.metrics: Dict[str, List[MetricPoint]] = defaultdict(list)
        self.max_points = 1000  # Keep last 1000 points per metric

    def record(self, metric_name: str, value: float, tags: Dict[str, str] = None):
        """
        Record a metric value.

        Args:
            metric_name: Name of the metric
            value: Metric value
            tags: Optional tags for the metric
        """
        point = MetricPoint(
            timestamp=time.time(),
            value=value,
            tags=tags or {}
        )

        self.metrics[metric_name].append(point)

        # Keep only recent points
        if len(self.metrics[metric_name]) > self.max_points:
            self.metrics[metric_name] = self.metrics[metric_name][-self.max_points:]

    def get_metric(self, metric_name: str, since: float = None) -> List[MetricPoint]:
        """
        Get metric points.

        Args:
            metric_name: Name of the metric
            since: Only return points after this timestamp

        Returns:
            List of metric points
        """
        points = self.metrics.get(metric_name, [])

        if since:
            points = [p for p in points if p.timestamp >= since]

        return points

    def get_latest(self, metric_name: str) -> float:
        """Get the latest value for a metric."""
        points = self.metrics.get(metric_name, [])
        return points[-1].value if points else 0.0

    def get_average(self, metric_name: str, window: float = 60) -> float:
        """
        Get average value over a time window.

        Args:
            metric_name: Name of the metric
            window: Time window in seconds

        Returns:
            Average value
        """
        since = time.time() - window
        points = self.get_metric(metric_name, since)

        if not points:
            return 0.0

        return sum(p.value for p in points) / len(points)

    def get_all_metrics(self) -> Dict[str, dict]:
        """Get summary of all metrics."""
        result = {}

        for name, points in self.metrics.items():
            if not points:
                continue

            values = [p.value for p in points]
            result[name] = {
                "current": points[-1].value,
                "min": min(values),
                "max": max(values),
                "avg": sum(values) / len(values),
                "count": len(points),
            }

        return result


class SystemMetricsCollector:
    """Collects system-level metrics."""

    def __init__(self, metrics_collector: MetricsCollector):
        self.metrics = metrics_collector

    def collect(self):
        """Collect current system metrics."""
        # CPU
        cpu_percent = psutil.cpu_percent(interval=0.1)
        self.metrics.record("system.cpu.percent", cpu_percent)

        # Memory
        memory = psutil.virtual_memory()
        self.metrics.record("system.memory.percent", memory.percent)
        self.metrics.record("system.memory.used", memory.used / (1024 ** 3))  # GB
        self.metrics.record("system.memory.available", memory.available / (1024 ** 3))  # GB

        # Disk
        disk = psutil.disk_usage('/')
        self.metrics.record("system.disk.percent", disk.percent)
        self.metrics.record("system.disk.used", disk.used / (1024 ** 3))  # GB

        # Network
        net_io = psutil.net_io_counters()
        self.metrics.record("system.network.bytes_sent", net_io.bytes_sent)
        self.metrics.record("system.network.bytes_recv", net_io.bytes_recv)

    def get_summary(self) -> dict:
        """Get system metrics summary."""
        return {
            "cpu": {
                "current": self.metrics.get_latest("system.cpu.percent"),
                "average": self.metrics.get_average("system.cpu.percent"),
            },
            "memory": {
                "percent": self.metrics.get_latest("system.memory.percent"),
                "used_gb": self.metrics.get_latest("system.memory.used"),
                "available_gb": self.metrics.get_latest("system.memory.available"),
            },
            "disk": {
                "percent": self.metrics.get_latest("system.disk.percent"),
                "used_gb": self.metrics.get_latest("system.disk.used"),
            },
            "network": {
                "bytes_sent": self.metrics.get_latest("system.network.bytes_sent"),
                "bytes_recv": self.metrics.get_latest("system.network.bytes_recv"),
            }
        }
