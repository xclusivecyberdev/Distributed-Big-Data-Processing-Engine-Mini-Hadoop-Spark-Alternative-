"""Task definitions and execution."""

import time
import uuid
from enum import Enum
from typing import Any, List, Callable, Optional
from dataclasses import dataclass, field


class TaskStatus(Enum):
    """Task execution status."""
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRY = "retry"


class TaskType(Enum):
    """Types of tasks."""
    MAP = "map"
    FILTER = "filter"
    REDUCE = "reduce"
    GROUP_BY = "group_by"
    JOIN = "join"
    SORT = "sort"
    SHUFFLE = "shuffle"
    COLLECT = "collect"


@dataclass
class Task:
    """Represents a unit of work to be executed."""

    task_id: str
    task_type: TaskType
    function: Callable
    input_partitions: List[int]
    output_partition: int
    dependencies: List[str] = field(default_factory=list)
    status: TaskStatus = TaskStatus.PENDING
    worker_id: Optional[str] = None
    retry_count: int = 0
    start_time: Optional[float] = None
    end_time: Optional[float] = None
    error: Optional[str] = None
    result: Optional[Any] = None
    metadata: dict = field(default_factory=dict)

    def __post_init__(self):
        if not self.task_id:
            self.task_id = str(uuid.uuid4())

    def start(self, worker_id: str):
        """Mark task as started."""
        self.status = TaskStatus.RUNNING
        self.worker_id = worker_id
        self.start_time = time.time()

    def complete(self, result: Any):
        """Mark task as completed."""
        self.status = TaskStatus.COMPLETED
        self.end_time = time.time()
        self.result = result

    def fail(self, error: str):
        """Mark task as failed."""
        self.status = TaskStatus.FAILED
        self.end_time = time.time()
        self.error = error

    def retry(self):
        """Mark task for retry."""
        self.status = TaskStatus.RETRY
        self.retry_count += 1
        self.worker_id = None
        self.error = None

    def duration(self) -> Optional[float]:
        """Get task execution duration."""
        if self.start_time and self.end_time:
            return self.end_time - self.start_time
        return None

    def to_dict(self) -> dict:
        """Convert task to dictionary."""
        return {
            "task_id": self.task_id,
            "task_type": self.task_type.value,
            "status": self.status.value,
            "worker_id": self.worker_id,
            "retry_count": self.retry_count,
            "duration": self.duration(),
            "error": self.error,
            "metadata": self.metadata,
        }


class TaskResult:
    """Result of a task execution."""

    def __init__(self, task_id: str, success: bool, data: Any = None, error: str = None):
        self.task_id = task_id
        self.success = success
        self.data = data
        self.error = error
        self.timestamp = time.time()

    def to_dict(self) -> dict:
        """Convert result to dictionary."""
        return {
            "task_id": self.task_id,
            "success": self.success,
            "error": self.error,
            "timestamp": self.timestamp,
        }


def execute_task(task: Task, input_data: List[Any]) -> TaskResult:
    """
    Execute a task with given input data.

    Args:
        task: Task to execute
        input_data: Input data for the task

    Returns:
        TaskResult with execution outcome
    """
    try:
        if task.task_type == TaskType.MAP:
            result = [task.function(item) for item in input_data]
        elif task.task_type == TaskType.FILTER:
            result = [item for item in input_data if task.function(item)]
        elif task.task_type == TaskType.REDUCE:
            if len(input_data) == 0:
                result = None
            elif len(input_data) == 1:
                result = input_data[0]
            else:
                result = input_data[0]
                for item in input_data[1:]:
                    result = task.function(result, item)
        elif task.task_type == TaskType.GROUP_BY:
            groups = {}
            for item in input_data:
                key = task.function(item)
                if key not in groups:
                    groups[key] = []
                groups[key].append(item)
            result = list(groups.items())
        elif task.task_type == TaskType.SORT:
            result = sorted(input_data, key=task.function)
        else:
            result = input_data

        return TaskResult(task.task_id, True, result)

    except Exception as e:
        return TaskResult(task.task_id, False, error=str(e))
