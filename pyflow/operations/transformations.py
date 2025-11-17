"""Transformation operations (lazy evaluation)."""

from typing import Callable, Any, List, Tuple
from abc import ABC, abstractmethod


class Transformation(ABC):
    """Base class for transformations."""

    @abstractmethod
    def apply(self, data: List[Any]) -> List[Any]:
        """Apply the transformation to data."""
        pass

    @abstractmethod
    def is_wide(self) -> bool:
        """Check if this is a wide transformation (requires shuffle)."""
        pass


class MapTransformation(Transformation):
    """Map transformation: applies a function to each element."""

    def __init__(self, func: Callable[[Any], Any]):
        self.func = func

    def apply(self, data: List[Any]) -> List[Any]:
        return [self.func(item) for item in data]

    def is_wide(self) -> bool:
        return False


class FlatMapTransformation(Transformation):
    """FlatMap transformation: applies a function that returns a list, then flattens."""

    def __init__(self, func: Callable[[Any], List[Any]]):
        self.func = func

    def apply(self, data: List[Any]) -> List[Any]:
        result = []
        for item in data:
            result.extend(self.func(item))
        return result

    def is_wide(self) -> bool:
        return False


class FilterTransformation(Transformation):
    """Filter transformation: keeps only elements matching a predicate."""

    def __init__(self, func: Callable[[Any], bool]):
        self.func = func

    def apply(self, data: List[Any]) -> List[Any]:
        return [item for item in data if self.func(item)]

    def is_wide(self) -> bool:
        return False


class MapPartitionsTransformation(Transformation):
    """MapPartitions: applies a function to entire partitions."""

    def __init__(self, func: Callable[[List[Any]], List[Any]]):
        self.func = func

    def apply(self, data: List[Any]) -> List[Any]:
        return self.func(data)

    def is_wide(self) -> bool:
        return False


class GroupByTransformation(Transformation):
    """GroupBy transformation: groups elements by key (wide transformation)."""

    def __init__(self, key_func: Callable[[Any], Any]):
        self.key_func = key_func

    def apply(self, data: List[Any]) -> List[Tuple[Any, List[Any]]]:
        groups = {}
        for item in data:
            key = self.key_func(item)
            if key not in groups:
                groups[key] = []
            groups[key].append(item)
        return list(groups.items())

    def is_wide(self) -> bool:
        return True


class ReduceByKeyTransformation(Transformation):
    """ReduceByKey: reduces values for each key (wide transformation)."""

    def __init__(self, reduce_func: Callable[[Any, Any], Any]):
        self.reduce_func = reduce_func

    def apply(self, data: List[Tuple[Any, Any]]) -> List[Tuple[Any, Any]]:
        """
        Apply reduce by key to data.

        Args:
            data: List of (key, value) tuples

        Returns:
            List of (key, reduced_value) tuples
        """
        groups = {}
        for key, value in data:
            if key not in groups:
                groups[key] = value
            else:
                groups[key] = self.reduce_func(groups[key], value)
        return list(groups.items())

    def is_wide(self) -> bool:
        return True


class SortTransformation(Transformation):
    """Sort transformation: sorts elements (wide transformation)."""

    def __init__(self, key_func: Callable[[Any], Any] = None, reverse: bool = False):
        self.key_func = key_func
        self.reverse = reverse

    def apply(self, data: List[Any]) -> List[Any]:
        return sorted(data, key=self.key_func, reverse=self.reverse)

    def is_wide(self) -> bool:
        return True


class DistinctTransformation(Transformation):
    """Distinct transformation: removes duplicates (wide transformation)."""

    def apply(self, data: List[Any]) -> List[Any]:
        # For hashable items
        try:
            return list(set(data))
        except TypeError:
            # For unhashable items, use slower method
            result = []
            for item in data:
                if item not in result:
                    result.append(item)
            return result

    def is_wide(self) -> bool:
        return True


class UnionTransformation(Transformation):
    """Union transformation: combines two datasets."""

    def __init__(self, other_data: List[Any]):
        self.other_data = other_data

    def apply(self, data: List[Any]) -> List[Any]:
        return data + self.other_data

    def is_wide(self) -> bool:
        return False


class JoinTransformation(Transformation):
    """Join transformation: joins two datasets by key (wide transformation)."""

    def __init__(self, other_data: List[Tuple[Any, Any]], join_type: str = "inner"):
        """
        Initialize join transformation.

        Args:
            other_data: Other dataset as list of (key, value) tuples
            join_type: Type of join ('inner', 'left', 'right', 'outer')
        """
        self.other_data = other_data
        self.join_type = join_type

        # Build index for other dataset
        self.other_index = {}
        for key, value in other_data:
            if key not in self.other_index:
                self.other_index[key] = []
            self.other_index[key].append(value)

    def apply(self, data: List[Tuple[Any, Any]]) -> List[Tuple[Any, Tuple[Any, Any]]]:
        """
        Apply join to data.

        Args:
            data: List of (key, value) tuples

        Returns:
            List of (key, (left_value, right_value)) tuples
        """
        result = []

        if self.join_type == "inner":
            for key, left_val in data:
                if key in self.other_index:
                    for right_val in self.other_index[key]:
                        result.append((key, (left_val, right_val)))

        elif self.join_type == "left":
            for key, left_val in data:
                if key in self.other_index:
                    for right_val in self.other_index[key]:
                        result.append((key, (left_val, right_val)))
                else:
                    result.append((key, (left_val, None)))

        elif self.join_type == "right":
            # First, add all matches
            matched_keys = set()
            for key, left_val in data:
                if key in self.other_index:
                    matched_keys.add(key)
                    for right_val in self.other_index[key]:
                        result.append((key, (left_val, right_val)))

            # Then add unmatched from right
            for key, right_vals in self.other_index.items():
                if key not in matched_keys:
                    for right_val in right_vals:
                        result.append((key, (None, right_val)))

        elif self.join_type == "outer":
            # Add all matches
            matched_left = set()
            matched_right = set()
            for key, left_val in data:
                if key in self.other_index:
                    matched_left.add(key)
                    matched_right.add(key)
                    for right_val in self.other_index[key]:
                        result.append((key, (left_val, right_val)))
                else:
                    result.append((key, (left_val, None)))

            # Add unmatched from right
            for key, right_vals in self.other_index.items():
                if key not in matched_right:
                    for right_val in right_vals:
                        result.append((key, (None, right_val)))

        return result

    def is_wide(self) -> bool:
        return True
