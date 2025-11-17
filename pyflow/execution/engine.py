"""Execution engine for running jobs."""

from typing import List, Any, Optional
from pyflow.execution.dag import DAGScheduler, DAGNode
from pyflow.operations.transformations import Transformation
from pyflow.operations.actions import Action
from pyflow.core.partition import Partition, create_partitioner
from pyflow.utils.logger import setup_logger


class ExecutionEngine:
    """
    Execution engine that runs operations on data.

    Features:
    - Lazy evaluation
    - Operation pipelining
    - In-memory caching
    - Partition-based execution
    """

    def __init__(self, dag_scheduler: DAGScheduler = None):
        """
        Initialize execution engine.

        Args:
            dag_scheduler: DAG scheduler (creates new one if None)
        """
        self.dag_scheduler = dag_scheduler or DAGScheduler()
        self.cache: dict = {}  # node_id -> cached result
        self.logger = setup_logger("ExecutionEngine")

    def execute_dag(self, final_node_id: str, input_data: List[Any]) -> Any:
        """
        Execute a DAG starting from input data.

        Args:
            final_node_id: The final node to execute
            input_data: Initial input data

        Returns:
            Result of the execution
        """
        # Get optimized execution order
        execution_order = self.dag_scheduler.optimize_dag(final_node_id)

        self.logger.info(f"Executing DAG with {len(execution_order)} operations")

        # Execute nodes in order
        results = {None: input_data}  # Special key for initial data

        for node_id in execution_order:
            node = self.dag_scheduler.get_node(node_id)

            if not node:
                continue

            # Check if result is cached
            if node.is_cached and node_id in self.cache:
                self.logger.debug(f"Using cached result for node {node_id[:8]}")
                results[node_id] = self.cache[node_id]
                continue

            # Get input data from dependencies
            if not node.dependencies:
                input_data = results[None]  # Use initial data
            elif len(node.dependencies) == 1:
                input_data = results[node.dependencies[0]]
            else:
                # Multiple dependencies (e.g., for join)
                input_data = [results[dep] for dep in node.dependencies]

            # Execute operation
            self.logger.debug(
                f"Executing {type(node.operation).__name__} "
                f"(node {node_id[:8]})"
            )

            result = self._execute_operation(node.operation, input_data)
            results[node_id] = result

            # Cache if marked
            if node.is_cached:
                self.cache[node_id] = result
                self.logger.debug(f"Cached result for node {node_id[:8]}")

        # Return final result
        return results.get(final_node_id)

    def _execute_operation(self, operation: object, data: Any) -> Any:
        """Execute a single operation."""
        if isinstance(operation, Transformation):
            return operation.apply(data)
        elif isinstance(operation, Action):
            return operation.execute(data)
        else:
            return data

    def execute_partitioned(self, final_node_id: str,
                           partitions: List[Partition]) -> Any:
        """
        Execute a DAG on partitioned data.

        Args:
            final_node_id: The final node to execute
            partitions: List of data partitions

        Returns:
            Result of the execution
        """
        # Get execution stages
        stages = self.dag_scheduler.get_execution_stages(final_node_id)

        self.logger.info(
            f"Executing {len(stages)} stages on {len(partitions)} partitions"
        )

        current_partitions = partitions

        # Execute each stage
        for stage_idx, stage_nodes in enumerate(stages):
            self.logger.info(
                f"Stage {stage_idx + 1}/{len(stages)}: "
                f"{len(stage_nodes)} operations"
            )

            # Execute stage on each partition
            new_partitions = []

            for partition in current_partitions:
                # Execute all operations in this stage on the partition
                data = partition.get_data()

                for node_id in stage_nodes:
                    node = self.dag_scheduler.get_node(node_id)
                    if node:
                        data = self._execute_operation(node.operation, data)

                # Create new partition with result
                new_partition = Partition(partition.partition_id, data)
                new_partitions.append(new_partition)

            # Check if this stage ends with a wide transformation (shuffle)
            last_node = self.dag_scheduler.get_node(stage_nodes[-1])
            if last_node and last_node.is_wide():
                # Perform shuffle
                self.logger.debug("Performing shuffle")
                # In a real implementation, this would redistribute data
                # For now, we just continue with the same partitions

            current_partitions = new_partitions

        # Collect results from all partitions
        final_data = []
        for partition in current_partitions:
            final_data.extend(partition.get_data())

        # Execute final action if any
        final_node = self.dag_scheduler.get_node(final_node_id)
        if final_node and isinstance(final_node.operation, Action):
            return final_node.operation.execute(final_data)

        return final_data

    def clear_cache(self):
        """Clear all cached results."""
        self.cache.clear()
        self.logger.info("Cleared execution cache")

    def get_cache_size(self) -> int:
        """Get number of cached results."""
        return len(self.cache)
