"""Partitioning strategies for distributed data."""

import hashlib
from abc import ABC, abstractmethod
from typing import Any, List, Callable


class Partitioner(ABC):
    """Base class for partitioning strategies."""

    def __init__(self, num_partitions: int):
        self.num_partitions = num_partitions

    @abstractmethod
    def get_partition(self, key: Any) -> int:
        """Get the partition index for a given key."""
        pass


class HashPartitioner(Partitioner):
    """Hash-based partitioning strategy."""

    def get_partition(self, key: Any) -> int:
        """Compute partition using hash function."""
        if key is None:
            return 0

        # Convert key to string and hash
        key_str = str(key)
        hash_value = int(hashlib.md5(key_str.encode()).hexdigest(), 16)
        return hash_value % self.num_partitions


class RangePartitioner(Partitioner):
    """Range-based partitioning strategy."""

    def __init__(self, num_partitions: int, range_bounds: List[Any]):
        """
        Initialize range partitioner.

        Args:
            num_partitions: Number of partitions
            range_bounds: List of boundary values defining ranges
        """
        super().__init__(num_partitions)
        self.range_bounds = sorted(range_bounds)

    def get_partition(self, key: Any) -> int:
        """Compute partition based on range."""
        for i, bound in enumerate(self.range_bounds):
            if key < bound:
                return i
        return len(self.range_bounds)


class RoundRobinPartitioner(Partitioner):
    """Round-robin partitioning strategy."""

    def __init__(self, num_partitions: int):
        super().__init__(num_partitions)
        self.counter = 0

    def get_partition(self, key: Any = None) -> int:
        """Compute partition in round-robin fashion."""
        partition = self.counter % self.num_partitions
        self.counter += 1
        return partition


class CustomPartitioner(Partitioner):
    """Custom partitioning strategy using user-defined function."""

    def __init__(self, num_partitions: int, partition_func: Callable[[Any], int]):
        """
        Initialize custom partitioner.

        Args:
            num_partitions: Number of partitions
            partition_func: Function that takes a key and returns partition index
        """
        super().__init__(num_partitions)
        self.partition_func = partition_func

    def get_partition(self, key: Any) -> int:
        """Compute partition using custom function."""
        return self.partition_func(key) % self.num_partitions


class Partition:
    """Represents a partition of data."""

    def __init__(self, partition_id: int, data: List[Any] = None):
        """
        Initialize a partition.

        Args:
            partition_id: Unique partition identifier
            data: Optional initial data for the partition
        """
        self.partition_id = partition_id
        self.data = data or []
        self.metadata = {
            "size": 0,
            "record_count": 0,
            "location": None,  # Worker node location
        }

    def add_record(self, record: Any):
        """Add a record to this partition."""
        self.data.append(record)
        self.metadata["record_count"] += 1

    def get_data(self) -> List[Any]:
        """Get all data in this partition."""
        return self.data

    def clear(self):
        """Clear partition data."""
        self.data = []
        self.metadata["record_count"] = 0

    def __len__(self):
        return len(self.data)

    def __repr__(self):
        return f"Partition(id={self.partition_id}, records={len(self.data)})"


def create_partitioner(strategy: str, num_partitions: int, **kwargs) -> Partitioner:
    """
    Factory function to create a partitioner.

    Args:
        strategy: Partitioning strategy ('hash', 'range', 'round_robin')
        num_partitions: Number of partitions
        **kwargs: Additional arguments for specific partitioners

    Returns:
        Partitioner instance
    """
    if strategy == "hash":
        return HashPartitioner(num_partitions)
    elif strategy == "range":
        range_bounds = kwargs.get("range_bounds", [])
        return RangePartitioner(num_partitions, range_bounds)
    elif strategy == "round_robin":
        return RoundRobinPartitioner(num_partitions)
    elif strategy == "custom":
        partition_func = kwargs.get("partition_func")
        if not partition_func:
            raise ValueError("Custom partitioner requires 'partition_func' argument")
        return CustomPartitioner(num_partitions, partition_func)
    else:
        raise ValueError(f"Unknown partitioning strategy: {strategy}")
