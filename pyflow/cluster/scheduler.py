"""Job and task scheduling."""

import time
import uuid
from typing import List, Dict, Optional, Set
from dataclasses import dataclass, field
from enum import Enum
from queue import PriorityQueue
from pyflow.core.task import Task, TaskStatus, TaskType
from pyflow.utils.logger import setup_logger


class JobStatus(Enum):
    """Job execution status."""
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


@dataclass
class Job:
    """Represents a job submitted to the cluster."""

    job_id: str
    name: str
    tasks: List[Task]
    status: JobStatus = JobStatus.PENDING
    submit_time: float = field(default_factory=time.time)
    start_time: Optional[float] = None
    end_time: Optional[float] = None
    priority: int = 0
    metadata: dict = field(default_factory=dict)

    def __lt__(self, other):
        """For priority queue comparison."""
        return self.priority > other.priority  # Higher priority first

    def start(self):
        """Mark job as started."""
        self.status = JobStatus.RUNNING
        self.start_time = time.time()

    def complete(self):
        """Mark job as completed."""
        self.status = JobStatus.COMPLETED
        self.end_time = time.time()

    def fail(self):
        """Mark job as failed."""
        self.status = JobStatus.FAILED
        self.end_time = time.time()

    def duration(self) -> Optional[float]:
        """Get job execution duration."""
        if self.start_time and self.end_time:
            return self.end_time - self.start_time
        return None

    def progress(self) -> float:
        """Get job progress (0.0 to 1.0)."""
        if not self.tasks:
            return 0.0

        completed = sum(1 for t in self.tasks if t.status == TaskStatus.COMPLETED)
        return completed / len(self.tasks)

    def to_dict(self) -> dict:
        """Convert to dictionary."""
        return {
            "job_id": self.job_id,
            "name": self.name,
            "status": self.status.value,
            "submit_time": self.submit_time,
            "start_time": self.start_time,
            "end_time": self.end_time,
            "duration": self.duration(),
            "progress": self.progress(),
            "total_tasks": len(self.tasks),
            "completed_tasks": sum(1 for t in self.tasks if t.status == TaskStatus.COMPLETED),
            "failed_tasks": sum(1 for t in self.tasks if t.status == TaskStatus.FAILED),
            "priority": self.priority,
            "metadata": self.metadata,
        }


class Scheduler:
    """
    Schedules jobs and tasks across the cluster.

    Implements FIFO scheduling with priority support and task retry logic.
    """

    def __init__(self, max_retries: int = 3):
        """
        Initialize scheduler.

        Args:
            max_retries: Maximum number of retries for failed tasks
        """
        self.max_retries = max_retries
        self.jobs: Dict[str, Job] = {}
        self.pending_jobs: PriorityQueue = PriorityQueue()
        self.running_jobs: Dict[str, Job] = {}
        self.completed_jobs: Dict[str, Job] = {}

        # Task tracking
        self.pending_tasks: List[Task] = []
        self.running_tasks: Dict[str, Task] = {}
        self.completed_tasks: Set[str] = set()

        # Task assignments
        self.worker_tasks: Dict[str, List[str]] = {}  # worker_id -> task_ids

        self.logger = setup_logger("Scheduler")

    def submit_job(self, name: str, tasks: List[Task], priority: int = 0,
                   metadata: dict = None) -> str:
        """
        Submit a job for execution.

        Args:
            name: Job name
            tasks: List of tasks in the job
            priority: Job priority (higher = more important)
            metadata: Additional job metadata

        Returns:
            Job ID
        """
        job_id = str(uuid.uuid4())
        job = Job(
            job_id=job_id,
            name=name,
            tasks=tasks,
            priority=priority,
            metadata=metadata or {}
        )

        self.jobs[job_id] = job
        self.pending_jobs.put(job)

        self.logger.info(
            f"Job submitted: {job_id} ({name}) with {len(tasks)} tasks, priority {priority}"
        )
        return job_id

    def get_job(self, job_id: str) -> Optional[Job]:
        """Get a job by ID."""
        return self.jobs.get(job_id)

    def get_next_job(self) -> Optional[Job]:
        """Get the next pending job."""
        if self.pending_jobs.empty():
            return None
        return self.pending_jobs.get()

    def schedule_tasks(self, available_workers: List[str]) -> Dict[str, List[Task]]:
        """
        Schedule tasks to available workers.

        Args:
            available_workers: List of available worker IDs

        Returns:
            Dictionary mapping worker_id to list of tasks
        """
        if not available_workers:
            return {}

        assignments: Dict[str, List[Task]] = {w: [] for w in available_workers}

        # First, try to schedule tasks from running jobs
        for job_id, job in list(self.running_jobs.items()):
            self._schedule_job_tasks(job, available_workers, assignments)

        # Then, start new jobs if workers are still available
        while not self.pending_jobs.empty():
            job = self.pending_jobs.get()

            # Mark job as running
            job.start()
            self.running_jobs[job.job_id] = job

            self._schedule_job_tasks(job, available_workers, assignments)

            # If all workers are busy, put remaining jobs back
            if all(len(assignments[w]) > 0 for w in available_workers):
                break

        return {w: tasks for w, tasks in assignments.items() if tasks}

    def _schedule_job_tasks(self, job: Job, available_workers: List[str],
                            assignments: Dict[str, List[Task]]):
        """Schedule tasks from a specific job."""
        # Get tasks that are ready to run (dependencies satisfied)
        ready_tasks = self._get_ready_tasks(job)

        # Assign tasks to workers in round-robin fashion
        worker_idx = 0
        for task in ready_tasks:
            if worker_idx >= len(available_workers):
                break

            worker_id = available_workers[worker_idx]
            task.start(worker_id)

            assignments[worker_id].append(task)
            self.running_tasks[task.task_id] = task

            # Track worker assignments
            if worker_id not in self.worker_tasks:
                self.worker_tasks[worker_id] = []
            self.worker_tasks[worker_id].append(task.task_id)

            worker_idx = (worker_idx + 1) % len(available_workers)

    def _get_ready_tasks(self, job: Job) -> List[Task]:
        """Get tasks that are ready to run (dependencies satisfied)."""
        ready = []

        for task in job.tasks:
            if task.status != TaskStatus.PENDING:
                continue

            # Check if all dependencies are completed
            deps_completed = all(
                dep_id in self.completed_tasks for dep_id in task.dependencies
            )

            if deps_completed:
                ready.append(task)

        return ready

    def task_completed(self, task_id: str, result: any):
        """Mark a task as completed."""
        if task_id not in self.running_tasks:
            self.logger.warning(f"Completed task {task_id} not found in running tasks")
            return

        task = self.running_tasks[task_id]
        task.complete(result)

        del self.running_tasks[task_id]
        self.completed_tasks.add(task_id)

        # Remove from worker assignments
        if task.worker_id and task.worker_id in self.worker_tasks:
            self.worker_tasks[task.worker_id].remove(task_id)

        self.logger.info(
            f"Task completed: {task_id} on worker {task.worker_id} "
            f"(duration: {task.duration():.2f}s)"
        )

        # Check if job is completed
        self._check_job_completion(task)

    def task_failed(self, task_id: str, error: str):
        """Mark a task as failed and handle retry."""
        if task_id not in self.running_tasks:
            self.logger.warning(f"Failed task {task_id} not found in running tasks")
            return

        task = self.running_tasks[task_id]
        task.fail(error)

        del self.running_tasks[task_id]

        # Remove from worker assignments
        if task.worker_id and task.worker_id in self.worker_tasks:
            self.worker_tasks[task.worker_id].remove(task_id)

        self.logger.error(f"Task failed: {task_id} - {error}")

        # Retry if under max retries
        if task.retry_count < self.max_retries:
            task.retry()
            self.logger.info(f"Retrying task {task_id} (attempt {task.retry_count + 1})")
        else:
            self.logger.error(f"Task {task_id} failed after {self.max_retries} retries")
            # Mark job as failed
            self._fail_job(task)

    def worker_failed(self, worker_id: str):
        """Handle worker failure by rescheduling its tasks."""
        if worker_id not in self.worker_tasks:
            return

        task_ids = self.worker_tasks[worker_id].copy()
        self.logger.warning(f"Worker {worker_id} failed, rescheduling {len(task_ids)} tasks")

        for task_id in task_ids:
            if task_id in self.running_tasks:
                task = self.running_tasks[task_id]
                self.task_failed(task_id, f"Worker {worker_id} failed")

        del self.worker_tasks[worker_id]

    def _check_job_completion(self, task: Task):
        """Check if a job is completed."""
        # Find the job containing this task
        job = None
        for j in self.running_jobs.values():
            if any(t.task_id == task.task_id for t in j.tasks):
                job = j
                break

        if not job:
            return

        # Check if all tasks are completed
        all_completed = all(t.status == TaskStatus.COMPLETED for t in job.tasks)

        if all_completed:
            job.complete()
            del self.running_jobs[job.job_id]
            self.completed_jobs[job.job_id] = job
            self.logger.info(
                f"Job completed: {job.job_id} ({job.name}) "
                f"in {job.duration():.2f}s"
            )

    def _fail_job(self, task: Task):
        """Mark a job as failed."""
        # Find the job containing this task
        job = None
        for j in self.running_jobs.values():
            if any(t.task_id == task.task_id for t in j.tasks):
                job = j
                break

        if job:
            job.fail()
            del self.running_jobs[job.job_id]
            self.completed_jobs[job.job_id] = job
            self.logger.error(f"Job failed: {job.job_id} ({job.name})")

    def get_statistics(self) -> dict:
        """Get scheduler statistics."""
        return {
            "total_jobs": len(self.jobs),
            "pending_jobs": self.pending_jobs.qsize(),
            "running_jobs": len(self.running_jobs),
            "completed_jobs": len(self.completed_jobs),
            "running_tasks": len(self.running_tasks),
            "completed_tasks": len(self.completed_tasks),
        }
