"""Action operations (trigger execution)."""

from typing import Callable, Any, List, Tuple
from abc import ABC, abstractmethod
from functools import reduce as functools_reduce


class Action(ABC):
    """Base class for actions."""

    @abstractmethod
    def execute(self, data: List[Any]) -> Any:
        """Execute the action on data."""
        pass


class CollectAction(Action):
    """Collect all data to the driver."""

    def execute(self, data: List[Any]) -> List[Any]:
        return data


class CountAction(Action):
    """Count the number of elements."""

    def execute(self, data: List[Any]) -> int:
        return len(data)


class TakeAction(Action):
    """Take the first n elements."""

    def __init__(self, n: int):
        self.n = n

    def execute(self, data: List[Any]) -> List[Any]:
        return data[:self.n]


class FirstAction(Action):
    """Get the first element."""

    def execute(self, data: List[Any]) -> Any:
        return data[0] if data else None


class ReduceAction(Action):
    """Reduce all elements using a binary function."""

    def __init__(self, func: Callable[[Any, Any], Any]):
        self.func = func

    def execute(self, data: List[Any]) -> Any:
        if not data:
            return None
        return functools_reduce(self.func, data)


class ForeachAction(Action):
    """Apply a function to each element (for side effects)."""

    def __init__(self, func: Callable[[Any], None]):
        self.func = func

    def execute(self, data: List[Any]) -> None:
        for item in data:
            self.func(item)
        return None


class SaveAsTextFileAction(Action):
    """Save data as text file."""

    def __init__(self, path: str):
        self.path = path

    def execute(self, data: List[Any]) -> None:
        with open(self.path, 'w') as f:
            for item in data:
                f.write(str(item) + '\n')
        return None


class AggregateAction(Action):
    """Aggregate data using initial value, sequence op, and combine op."""

    def __init__(self, zero_value: Any, seq_op: Callable[[Any, Any], Any],
                 comb_op: Callable[[Any, Any], Any] = None):
        """
        Initialize aggregate action.

        Args:
            zero_value: Initial value
            seq_op: Function to aggregate within a partition
            comb_op: Function to combine results (defaults to seq_op)
        """
        self.zero_value = zero_value
        self.seq_op = seq_op
        self.comb_op = comb_op or seq_op

    def execute(self, data: List[Any]) -> Any:
        result = self.zero_value
        for item in data:
            result = self.seq_op(result, item)
        return result


class CountByKeyAction(Action):
    """Count occurrences of each key."""

    def execute(self, data: List[Tuple[Any, Any]]) -> dict:
        """
        Count by key.

        Args:
            data: List of (key, value) tuples

        Returns:
            Dictionary of key -> count
        """
        counts = {}
        for key, _ in data:
            counts[key] = counts.get(key, 0) + 1
        return counts


class FoldAction(Action):
    """Fold the elements using a binary operator and initial value."""

    def __init__(self, zero_value: Any, func: Callable[[Any, Any], Any]):
        self.zero_value = zero_value
        self.func = func

    def execute(self, data: List[Any]) -> Any:
        result = self.zero_value
        for item in data:
            result = self.func(result, item)
        return result


class MaxAction(Action):
    """Find the maximum element."""

    def __init__(self, key: Callable[[Any], Any] = None):
        self.key = key

    def execute(self, data: List[Any]) -> Any:
        if not data:
            return None
        return max(data, key=self.key)


class MinAction(Action):
    """Find the minimum element."""

    def __init__(self, key: Callable[[Any], Any] = None):
        self.key = key

    def execute(self, data: List[Any]) -> Any:
        if not data:
            return None
        return min(data, key=self.key)


class SumAction(Action):
    """Sum all elements."""

    def execute(self, data: List[Any]) -> Any:
        return sum(data)


class MeanAction(Action):
    """Calculate the mean of all elements."""

    def execute(self, data: List[Any]) -> float:
        if not data:
            return 0.0
        return sum(data) / len(data)
