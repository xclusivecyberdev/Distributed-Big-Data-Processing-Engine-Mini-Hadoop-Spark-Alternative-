"""Dataset API - high-level interface for distributed data processing."""

from typing import Callable, Any, List, Tuple, Optional
from pyflow.execution.dag import DAGScheduler
from pyflow.execution.engine import ExecutionEngine
from pyflow.operations.transformations import *
from pyflow.operations.actions import *
from pyflow.core.partition import Partition, create_partitioner
from pyflow.core.lineage import LineageGraph
from pyflow.utils.logger import setup_logger


class Dataset:
    """
    Distributed dataset with lazy evaluation.

    Provides a high-level API for data transformations and actions,
    similar to Apache Spark's RDD or Dataset API.
    """

    def __init__(self, data: List[Any] = None, context=None, num_partitions: int = 4):
        """
        Initialize a dataset.

        Args:
            data: Initial data (optional)
            context: PyFlowContext instance
            num_partitions: Number of partitions
        """
        self.context = context
        self.num_partitions = num_partitions

        # Initialize DAG and execution engine
        self.dag_scheduler = DAGScheduler()
        self.execution_engine = ExecutionEngine(self.dag_scheduler)

        # Lineage tracking
        self.lineage = LineageGraph()

        # Initial data
        self._data = data or []
        self._current_node_id: Optional[str] = None

        # Caching
        self._is_cached = False

        self.logger = setup_logger("Dataset")

    def map(self, func: Callable[[Any], Any]) -> 'Dataset':
        """
        Apply a function to each element.

        Args:
            func: Function to apply

        Returns:
            New Dataset with transformation
        """
        transformation = MapTransformation(func)
        self._current_node_id = self.dag_scheduler.add_node(
            transformation,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )
        return self

    def flatMap(self, func: Callable[[Any], List[Any]]) -> 'Dataset':
        """
        Apply a function that returns a list, then flatten.

        Args:
            func: Function that returns a list

        Returns:
            New Dataset with transformation
        """
        transformation = FlatMapTransformation(func)
        self._current_node_id = self.dag_scheduler.add_node(
            transformation,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )
        return self

    def filter(self, func: Callable[[Any], bool]) -> 'Dataset':
        """
        Filter elements matching a predicate.

        Args:
            func: Predicate function

        Returns:
            New Dataset with transformation
        """
        transformation = FilterTransformation(func)
        self._current_node_id = self.dag_scheduler.add_node(
            transformation,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )
        return self

    def groupBy(self, func: Callable[[Any], Any]) -> 'Dataset':
        """
        Group elements by key.

        Args:
            func: Key function

        Returns:
            New Dataset with transformation
        """
        transformation = GroupByTransformation(func)
        self._current_node_id = self.dag_scheduler.add_node(
            transformation,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )
        return self

    def reduceByKey(self, func: Callable[[Any, Any], Any]) -> 'Dataset':
        """
        Reduce values for each key.

        Args:
            func: Binary reduction function

        Returns:
            New Dataset with transformation
        """
        transformation = ReduceByKeyTransformation(func)
        self._current_node_id = self.dag_scheduler.add_node(
            transformation,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )
        return self

    def sort(self, key: Callable[[Any], Any] = None, reverse: bool = False) -> 'Dataset':
        """
        Sort elements.

        Args:
            key: Key function for sorting
            reverse: Sort in reverse order

        Returns:
            New Dataset with transformation
        """
        transformation = SortTransformation(key, reverse)
        self._current_node_id = self.dag_scheduler.add_node(
            transformation,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )
        return self

    def distinct(self) -> 'Dataset':
        """
        Remove duplicates.

        Returns:
            New Dataset with transformation
        """
        transformation = DistinctTransformation()
        self._current_node_id = self.dag_scheduler.add_node(
            transformation,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )
        return self

    def union(self, other: 'Dataset') -> 'Dataset':
        """
        Union with another dataset.

        Args:
            other: Other dataset

        Returns:
            New Dataset with transformation
        """
        # First collect other dataset
        other_data = other.collect()
        transformation = UnionTransformation(other_data)
        self._current_node_id = self.dag_scheduler.add_node(
            transformation,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )
        return self

    def join(self, other: 'Dataset', join_type: str = "inner") -> 'Dataset':
        """
        Join with another dataset.

        Args:
            other: Other dataset (must be key-value pairs)
            join_type: Type of join ('inner', 'left', 'right', 'outer')

        Returns:
            New Dataset with transformation
        """
        other_data = other.collect()
        transformation = JoinTransformation(other_data, join_type)
        self._current_node_id = self.dag_scheduler.add_node(
            transformation,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )
        return self

    def cache(self) -> 'Dataset':
        """
        Mark this dataset for caching.

        Returns:
            This dataset
        """
        if self._current_node_id:
            self.dag_scheduler.mark_cached(self._current_node_id)
        self._is_cached = True
        self.logger.info("Dataset marked for caching")
        return self

    # Actions (trigger execution)

    def collect(self) -> List[Any]:
        """
        Collect all data to the driver.

        Returns:
            List of all elements
        """
        action = CollectAction()
        final_node_id = self.dag_scheduler.add_node(
            action,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )

        result = self.execution_engine.execute_dag(final_node_id, self._data)
        self.logger.info(f"Collected {len(result)} elements")
        return result

    def count(self) -> int:
        """
        Count the number of elements.

        Returns:
            Number of elements
        """
        action = CountAction()
        final_node_id = self.dag_scheduler.add_node(
            action,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )

        result = self.execution_engine.execute_dag(final_node_id, self._data)
        self.logger.info(f"Count: {result}")
        return result

    def take(self, n: int) -> List[Any]:
        """
        Take the first n elements.

        Args:
            n: Number of elements

        Returns:
            First n elements
        """
        action = TakeAction(n)
        final_node_id = self.dag_scheduler.add_node(
            action,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )

        return self.execution_engine.execute_dag(final_node_id, self._data)

    def first(self) -> Any:
        """
        Get the first element.

        Returns:
            First element
        """
        action = FirstAction()
        final_node_id = self.dag_scheduler.add_node(
            action,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )

        return self.execution_engine.execute_dag(final_node_id, self._data)

    def reduce(self, func: Callable[[Any, Any], Any]) -> Any:
        """
        Reduce all elements using a binary function.

        Args:
            func: Binary reduction function

        Returns:
            Reduced value
        """
        action = ReduceAction(func)
        final_node_id = self.dag_scheduler.add_node(
            action,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )

        return self.execution_engine.execute_dag(final_node_id, self._data)

    def foreach(self, func: Callable[[Any], None]):
        """
        Apply a function to each element (for side effects).

        Args:
            func: Function to apply
        """
        action = ForeachAction(func)
        final_node_id = self.dag_scheduler.add_node(
            action,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )

        self.execution_engine.execute_dag(final_node_id, self._data)

    def saveAsTextFile(self, path: str):
        """
        Save dataset as text file.

        Args:
            path: Output file path
        """
        action = SaveAsTextFileAction(path)
        final_node_id = self.dag_scheduler.add_node(
            action,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )

        self.execution_engine.execute_dag(final_node_id, self._data)
        self.logger.info(f"Saved to {path}")

    def sum(self) -> Any:
        """Sum all elements."""
        action = SumAction()
        final_node_id = self.dag_scheduler.add_node(
            action,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )

        return self.execution_engine.execute_dag(final_node_id, self._data)

    def mean(self) -> float:
        """Calculate mean of all elements."""
        action = MeanAction()
        final_node_id = self.dag_scheduler.add_node(
            action,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )

        return self.execution_engine.execute_dag(final_node_id, self._data)

    def max(self, key: Callable[[Any], Any] = None) -> Any:
        """Find maximum element."""
        action = MaxAction(key)
        final_node_id = self.dag_scheduler.add_node(
            action,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )

        return self.execution_engine.execute_dag(final_node_id, self._data)

    def min(self, key: Callable[[Any], Any] = None) -> Any:
        """Find minimum element."""
        action = MinAction(key)
        final_node_id = self.dag_scheduler.add_node(
            action,
            [self._current_node_id] if self._current_node_id else None,
            self.num_partitions
        )

        return self.execution_engine.execute_dag(final_node_id, self._data)

    def show(self, n: int = 20):
        """
        Display first n elements.

        Args:
            n: Number of elements to show
        """
        data = self.take(n)
        print(f"\nShowing {len(data)} of {self.count()} elements:")
        print("-" * 50)
        for item in data:
            print(item)
        print("-" * 50)

    def explain(self):
        """Print the execution plan."""
        if self._current_node_id:
            print("\nExecution Plan:")
            print("=" * 60)
            print(self.dag_scheduler.visualize(self._current_node_id))
            print("=" * 60)
            stats = self.dag_scheduler.get_statistics()
            print(f"\nStatistics:")
            print(f"  Total operations: {stats['total_nodes']}")
            print(f"  Wide transformations: {stats['wide_transformations']}")
            print(f"  Cached operations: {stats['cached_nodes']}")
        else:
            print("No operations in pipeline")
