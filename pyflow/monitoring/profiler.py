"""Performance profiling utilities."""

import time
import functools
from typing import Callable, Dict, Any
from dataclasses import dataclass, field
from collections import defaultdict


@dataclass
class ProfileResult:
    """Result of profiling a function."""
    name: str
    call_count: int = 0
    total_time: float = 0.0
    min_time: float = float('inf')
    max_time: float = 0.0
    avg_time: float = 0.0

    def record_call(self, duration: float):
        """Record a function call."""
        self.call_count += 1
        self.total_time += duration
        self.min_time = min(self.min_time, duration)
        self.max_time = max(self.max_time, duration)
        self.avg_time = self.total_time / self.call_count

    def to_dict(self) -> dict:
        """Convert to dictionary."""
        return {
            "name": self.name,
            "call_count": self.call_count,
            "total_time": self.total_time,
            "min_time": self.min_time if self.min_time != float('inf') else 0,
            "max_time": self.max_time,
            "avg_time": self.avg_time,
        }


class Profiler:
    """Performance profiler for tracking execution times."""

    def __init__(self):
        self.results: Dict[str, ProfileResult] = defaultdict(
            lambda: ProfileResult(name="")
        )

    def profile(self, func: Callable = None, name: str = None):
        """
        Decorator to profile a function.

        Args:
            func: Function to profile
            name: Optional name for the profile (defaults to function name)

        Returns:
            Decorated function
        """
        def decorator(f):
            profile_name = name or f.__name__

            @functools.wraps(f)
            def wrapper(*args, **kwargs):
                start = time.time()
                try:
                    result = f(*args, **kwargs)
                    return result
                finally:
                    duration = time.time() - start
                    if profile_name not in self.results:
                        self.results[profile_name] = ProfileResult(profile_name)
                    self.results[profile_name].record_call(duration)

            return wrapper

        if func is None:
            return decorator
        else:
            return decorator(func)

    def time_block(self, name: str):
        """
        Context manager for timing a block of code.

        Usage:
            with profiler.time_block("my_operation"):
                # code to profile
                pass
        """
        return TimedBlock(self, name)

    def get_results(self) -> Dict[str, ProfileResult]:
        """Get all profiling results."""
        return dict(self.results)

    def get_summary(self) -> Dict[str, dict]:
        """Get summary of all profiling results."""
        return {name: result.to_dict() for name, result in self.results.items()}

    def print_summary(self):
        """Print a formatted summary of profiling results."""
        print("\n" + "=" * 80)
        print("PROFILING SUMMARY")
        print("=" * 80)

        # Sort by total time
        sorted_results = sorted(
            self.results.items(),
            key=lambda x: x[1].total_time,
            reverse=True
        )

        print(f"{'Function':<30} {'Calls':>10} {'Total(s)':>12} {'Avg(ms)':>12} {'Min(ms)':>12} {'Max(ms)':>12}")
        print("-" * 80)

        for name, result in sorted_results:
            print(
                f"{name:<30} "
                f"{result.call_count:>10} "
                f"{result.total_time:>12.3f} "
                f"{result.avg_time*1000:>12.2f} "
                f"{result.min_time*1000:>12.2f} "
                f"{result.max_time*1000:>12.2f}"
            )

        print("=" * 80)

    def reset(self):
        """Reset all profiling data."""
        self.results.clear()


class TimedBlock:
    """Context manager for timing a block of code."""

    def __init__(self, profiler: Profiler, name: str):
        self.profiler = profiler
        self.name = name
        self.start_time = None

    def __enter__(self):
        self.start_time = time.time()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        duration = time.time() - self.start_time
        if self.name not in self.profiler.results:
            self.profiler.results[self.name] = ProfileResult(self.name)
        self.profiler.results[self.name].record_call(duration)


# Global profiler instance
profiler = Profiler()
