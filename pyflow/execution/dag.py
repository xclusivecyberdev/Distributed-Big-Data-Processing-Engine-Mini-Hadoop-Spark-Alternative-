"""DAG (Directed Acyclic Graph) scheduler for execution planning."""

import uuid
from typing import List, Dict, Set, Optional
from dataclasses import dataclass, field
from pyflow.operations.transformations import Transformation
from pyflow.operations.actions import Action
from pyflow.utils.logger import setup_logger


@dataclass
class DAGNode:
    """Represents a node in the DAG."""

    node_id: str
    operation: object  # Transformation or Action
    dependencies: List[str] = field(default_factory=list)
    is_cached: bool = False
    partition_count: int = 1

    def is_wide(self) -> bool:
        """Check if this operation requires a shuffle."""
        if isinstance(self.operation, Transformation):
            return self.operation.is_wide()
        return False


class DAGScheduler:
    """
    Schedules execution of operations as a DAG.

    Responsibilities:
    - Build execution DAG from transformations
    - Identify shuffle boundaries (stages)
    - Optimize execution plan
    - Handle caching and reuse
    """

    def __init__(self):
        self.nodes: Dict[str, DAGNode] = {}
        self.root_nodes: Set[str] = set()
        self.logger = setup_logger("DAGScheduler")

    def add_node(self, operation: object, dependencies: List[str] = None,
                 partition_count: int = 1) -> str:
        """
        Add a node to the DAG.

        Args:
            operation: Transformation or Action
            dependencies: List of dependency node IDs
            partition_count: Number of partitions

        Returns:
            Node ID
        """
        node_id = str(uuid.uuid4())
        node = DAGNode(
            node_id=node_id,
            operation=operation,
            dependencies=dependencies or [],
            partition_count=partition_count
        )

        self.nodes[node_id] = node

        # Track root nodes (no dependencies)
        if not dependencies:
            self.root_nodes.add(node_id)
        else:
            # Remove dependencies from root nodes
            for dep in dependencies:
                self.root_nodes.discard(dep)

        self.logger.debug(f"Added DAG node: {node_id}")
        return node_id

    def mark_cached(self, node_id: str):
        """Mark a node as cached."""
        if node_id in self.nodes:
            self.nodes[node_id].is_cached = True

    def get_node(self, node_id: str) -> Optional[DAGNode]:
        """Get a node by ID."""
        return self.nodes.get(node_id)

    def get_execution_stages(self, final_node_id: str) -> List[List[str]]:
        """
        Compute execution stages for a final node.

        Stages are separated by shuffle boundaries (wide transformations).

        Args:
            final_node_id: The final node to execute

        Returns:
            List of stages, where each stage is a list of node IDs
        """
        stages = []
        current_stage = []
        visited = set()

        def visit(node_id: str):
            if node_id in visited:
                return

            visited.add(node_id)
            node = self.get_node(node_id)

            if not node:
                return

            # Visit dependencies first
            for dep_id in node.dependencies:
                visit(dep_id)

            # Add to current stage
            current_stage.append(node_id)

            # If this is a wide operation, start a new stage
            if node.is_wide():
                stages.append(current_stage.copy())
                current_stage.clear()

        visit(final_node_id)

        # Add remaining nodes to final stage
        if current_stage:
            stages.append(current_stage)

        return stages

    def optimize_dag(self, final_node_id: str) -> List[str]:
        """
        Optimize the DAG for execution.

        Optimizations:
        - Remove redundant operations
        - Combine narrow transformations (pipelining)
        - Reuse cached results

        Args:
            final_node_id: The final node to execute

        Returns:
            Optimized list of node IDs in execution order
        """
        # Get topological order
        execution_order = self._topological_sort(final_node_id)

        # Remove nodes that are cached (can skip their computation)
        optimized = []
        for node_id in execution_order:
            node = self.get_node(node_id)
            if node and not node.is_cached:
                optimized.append(node_id)

        return optimized

    def _topological_sort(self, final_node_id: str) -> List[str]:
        """
        Perform topological sort from final node to roots.

        Args:
            final_node_id: The final node

        Returns:
            List of node IDs in topological order
        """
        result = []
        visited = set()
        temp = set()

        def visit(node_id: str):
            if node_id in visited:
                return
            if node_id in temp:
                raise ValueError("DAG has a cycle!")

            temp.add(node_id)
            node = self.get_node(node_id)

            if node:
                for dep_id in node.dependencies:
                    visit(dep_id)

            temp.remove(node_id)
            visited.add(node_id)
            result.append(node_id)

        visit(final_node_id)
        return result

    def visualize(self, final_node_id: str = None) -> str:
        """
        Generate a text visualization of the DAG.

        Args:
            final_node_id: If specified, only show path to this node

        Returns:
            Text representation of the DAG
        """
        if final_node_id:
            nodes_to_show = set(self._topological_sort(final_node_id))
        else:
            nodes_to_show = set(self.nodes.keys())

        lines = ["DAG Visualization:", ""]

        for node_id in nodes_to_show:
            node = self.nodes[node_id]
            op_name = type(node.operation).__name__
            cached = " [CACHED]" if node.is_cached else ""
            wide = " [WIDE]" if node.is_wide() else ""

            line = f"{node_id[:8]}: {op_name}{cached}{wide}"

            if node.dependencies:
                dep_str = ", ".join(dep[:8] for dep in node.dependencies)
                line += f" <- [{dep_str}]"

            lines.append(line)

        return "\n".join(lines)

    def get_statistics(self) -> dict:
        """Get DAG statistics."""
        total_nodes = len(self.nodes)
        wide_nodes = sum(1 for n in self.nodes.values() if n.is_wide())
        cached_nodes = sum(1 for n in self.nodes.values() if n.is_cached)

        return {
            "total_nodes": total_nodes,
            "wide_transformations": wide_nodes,
            "cached_nodes": cached_nodes,
            "root_nodes": len(self.root_nodes),
        }
