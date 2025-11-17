"""Lineage tracking for fault tolerance."""

import time
from typing import List, Dict, Any, Optional
from dataclasses import dataclass, field


@dataclass
class LineageNode:
    """Represents a node in the lineage graph."""

    node_id: str
    operation: str
    dependencies: List[str] = field(default_factory=list)
    partitions: List[int] = field(default_factory=list)
    timestamp: float = field(default_factory=time.time)
    metadata: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict:
        """Convert to dictionary."""
        return {
            "node_id": self.node_id,
            "operation": self.operation,
            "dependencies": self.dependencies,
            "partitions": self.partitions,
            "timestamp": self.timestamp,
            "metadata": self.metadata,
        }


class LineageGraph:
    """
    Tracks the lineage of data transformations for fault tolerance.

    The lineage graph records the sequence of operations applied to data,
    allowing recomputation of lost partitions.
    """

    def __init__(self):
        self.nodes: Dict[str, LineageNode] = {}
        self.creation_time = time.time()

    def add_node(self, node_id: str, operation: str, dependencies: List[str] = None,
                 partitions: List[int] = None, metadata: Dict[str, Any] = None) -> LineageNode:
        """
        Add a node to the lineage graph.

        Args:
            node_id: Unique identifier for this node
            operation: Name of the operation (e.g., 'map', 'filter')
            dependencies: List of parent node IDs
            partitions: List of partition IDs involved
            metadata: Additional metadata

        Returns:
            Created LineageNode
        """
        node = LineageNode(
            node_id=node_id,
            operation=operation,
            dependencies=dependencies or [],
            partitions=partitions or [],
            metadata=metadata or {}
        )
        self.nodes[node_id] = node
        return node

    def get_node(self, node_id: str) -> Optional[LineageNode]:
        """Get a node by ID."""
        return self.nodes.get(node_id)

    def get_dependencies(self, node_id: str) -> List[LineageNode]:
        """Get all dependencies of a node."""
        node = self.get_node(node_id)
        if not node:
            return []

        deps = []
        for dep_id in node.dependencies:
            dep_node = self.get_node(dep_id)
            if dep_node:
                deps.append(dep_node)
        return deps

    def get_ancestors(self, node_id: str) -> List[LineageNode]:
        """
        Get all ancestor nodes (transitive dependencies).

        Args:
            node_id: Node to get ancestors for

        Returns:
            List of ancestor nodes in topological order
        """
        visited = set()
        ancestors = []

        def visit(nid: str):
            if nid in visited:
                return
            visited.add(nid)

            node = self.get_node(nid)
            if not node:
                return

            # Visit dependencies first (topological order)
            for dep_id in node.dependencies:
                visit(dep_id)

            ancestors.append(node)

        visit(node_id)
        return ancestors[:-1]  # Exclude the node itself

    def compute_recomputation_plan(self, node_id: str) -> List[LineageNode]:
        """
        Compute the sequence of operations needed to recompute a node.

        Args:
            node_id: Node to recompute

        Returns:
            List of nodes in execution order
        """
        ancestors = self.get_ancestors(node_id)
        node = self.get_node(node_id)
        if node:
            ancestors.append(node)
        return ancestors

    def is_narrow_dependency(self, node_id: str) -> bool:
        """
        Check if a node has narrow dependencies (no shuffle required).

        Narrow dependencies: each partition depends on at most one parent partition.
        Wide dependencies: partitions depend on multiple parent partitions (shuffle).
        """
        node = self.get_node(node_id)
        if not node:
            return True

        # Operations that typically have narrow dependencies
        narrow_ops = {"map", "filter", "flatMap", "mapPartitions"}
        return node.operation in narrow_ops

    def find_shuffle_boundaries(self, node_id: str) -> List[str]:
        """
        Find shuffle boundaries in the lineage leading to a node.

        Shuffle boundaries mark stages in execution.
        """
        boundaries = []
        visited = set()

        def visit(nid: str):
            if nid in visited:
                return
            visited.add(nid)

            node = self.get_node(nid)
            if not node:
                return

            if not self.is_narrow_dependency(nid):
                boundaries.append(nid)

            for dep_id in node.dependencies:
                visit(dep_id)

        visit(node_id)
        return boundaries

    def to_dict(self) -> dict:
        """Convert lineage graph to dictionary."""
        return {
            "nodes": {nid: node.to_dict() for nid, node in self.nodes.items()},
            "creation_time": self.creation_time,
        }

    def __repr__(self):
        return f"LineageGraph(nodes={len(self.nodes)})"


class LineageTracker:
    """Tracks lineage across multiple datasets and jobs."""

    def __init__(self):
        self.graphs: Dict[str, LineageGraph] = {}

    def create_graph(self, dataset_id: str) -> LineageGraph:
        """Create a new lineage graph for a dataset."""
        graph = LineageGraph()
        self.graphs[dataset_id] = graph
        return graph

    def get_graph(self, dataset_id: str) -> Optional[LineageGraph]:
        """Get lineage graph for a dataset."""
        return self.graphs.get(dataset_id)

    def remove_graph(self, dataset_id: str):
        """Remove a lineage graph."""
        if dataset_id in self.graphs:
            del self.graphs[dataset_id]
