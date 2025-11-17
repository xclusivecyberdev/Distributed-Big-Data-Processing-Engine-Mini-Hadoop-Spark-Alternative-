"""
Benchmark suite for PyFlow performance testing.

Tests various operations and measures throughput, latency, and scalability.
"""

import time
import random
import string
from pyflow import PyFlowContext
from pyflow.monitoring.profiler import profiler


def generate_text_data(num_lines=10000, words_per_line=10):
    """Generate sample text data."""
    words = [''.join(random.choices(string.ascii_lowercase, k=5))
             for _ in range(1000)]

    lines = []
    for _ in range(num_lines):
        line = ' '.join(random.choices(words, k=words_per_line))
        lines.append(line)

    return lines


def generate_numeric_data(num_records=100000):
    """Generate numeric data."""
    return [random.randint(1, 1000) for _ in range(num_records)]


def generate_key_value_data(num_records=50000, num_keys=1000):
    """Generate key-value pairs."""
    keys = [f"key_{i}" for i in range(num_keys)]
    return [(random.choice(keys), random.randint(1, 100))
            for _ in range(num_records)]


class BenchmarkSuite:
    """Performance benchmark suite."""

    def __init__(self, master="local"):
        self.ctx = PyFlowContext(master=master, app_name="Benchmark")
        self.results = {}

    def benchmark(self, name, func):
        """Run a benchmark and record results."""
        print(f"\nRunning: {name}")
        print("-" * 60)

        start = time.time()
        result = func()
        duration = time.time() - start

        self.results[name] = {
            "duration": duration,
            "result": result
        }

        print(f"Completed in {duration:.2f} seconds")
        return result

    def benchmark_word_count(self):
        """Benchmark word count operation."""
        def run():
            data = generate_text_data(num_lines=10000, words_per_line=20)
            dataset = self.ctx.parallelize(data, num_partitions=4)

            word_count = dataset \
                .flatMap(lambda line: line.split()) \
                .map(lambda word: (word, 1)) \
                .reduceByKey(lambda a, b: a + b) \
                .count()

            return word_count

        return self.benchmark("Word Count", run)

    def benchmark_filter_heavy(self):
        """Benchmark heavy filtering."""
        def run():
            data = generate_numeric_data(num_records=100000)
            dataset = self.ctx.parallelize(data, num_partitions=8)

            result = dataset \
                .filter(lambda x: x > 500) \
                .filter(lambda x: x % 2 == 0) \
                .filter(lambda x: x % 3 == 0) \
                .count()

            return result

        return self.benchmark("Heavy Filtering", run)

    def benchmark_map_transformations(self):
        """Benchmark multiple map operations."""
        def run():
            data = generate_numeric_data(num_records=100000)
            dataset = self.ctx.parallelize(data, num_partitions=8)

            result = dataset \
                .map(lambda x: x * 2) \
                .map(lambda x: x + 10) \
                .map(lambda x: x // 3) \
                .map(lambda x: x % 100) \
                .sum()

            return result

        return self.benchmark("Map Transformations", run)

    def benchmark_group_by(self):
        """Benchmark groupBy operation."""
        def run():
            data = generate_key_value_data(num_records=50000, num_keys=1000)
            dataset = self.ctx.parallelize(data, num_partitions=8)

            result = dataset \
                .groupBy(lambda x: x[0]) \
                .count()

            return result

        return self.benchmark("GroupBy", run)

    def benchmark_reduce_by_key(self):
        """Benchmark reduceByKey operation."""
        def run():
            data = generate_key_value_data(num_records=50000, num_keys=1000)
            dataset = self.ctx.parallelize(data, num_partitions=8)

            result = dataset \
                .reduceByKey(lambda a, b: a + b) \
                .count()

            return result

        return self.benchmark("ReduceByKey", run)

    def benchmark_join(self):
        """Benchmark join operation."""
        def run():
            data1 = [(i, f"value1_{i}") for i in range(5000)]
            data2 = [(i, f"value2_{i}") for i in range(5000)]

            dataset1 = self.ctx.parallelize(data1, num_partitions=4)
            dataset2 = self.ctx.parallelize(data2, num_partitions=4)

            result = dataset1.join(dataset2).count()

            return result

        return self.benchmark("Join", run)

    def benchmark_sort(self):
        """Benchmark sort operation."""
        def run():
            data = generate_numeric_data(num_records=50000)
            dataset = self.ctx.parallelize(data, num_partitions=8)

            result = dataset.sort().take(10)

            return len(result)

        return self.benchmark("Sort", run)

    def benchmark_cache_performance(self):
        """Benchmark caching performance."""
        def run():
            data = generate_numeric_data(num_records=100000)
            dataset = self.ctx.parallelize(data, num_partitions=8)

            # Without cache
            start = time.time()
            result1 = dataset.filter(lambda x: x > 500).count()
            result2 = dataset.filter(lambda x: x > 500).sum()
            no_cache_time = time.time() - start

            # With cache
            cached = dataset.filter(lambda x: x > 500).cache()
            start = time.time()
            result3 = cached.count()
            result4 = cached.sum()
            cache_time = time.time() - start

            speedup = no_cache_time / cache_time if cache_time > 0 else 0

            return {
                "no_cache_time": no_cache_time,
                "cache_time": cache_time,
                "speedup": speedup
            }

        result = self.benchmark("Cache Performance", run)
        print(f"  No cache: {result['no_cache_time']:.3f}s")
        print(f"  With cache: {result['cache_time']:.3f}s")
        print(f"  Speedup: {result['speedup']:.2f}x")
        return result

    def benchmark_scalability(self):
        """Benchmark scalability with different partition counts."""
        def run():
            data = generate_numeric_data(num_records=100000)
            results = {}

            for num_partitions in [1, 2, 4, 8, 16]:
                dataset = self.ctx.parallelize(data, num_partitions=num_partitions)

                start = time.time()
                count = dataset \
                    .map(lambda x: x * 2) \
                    .filter(lambda x: x > 500) \
                    .count()
                duration = time.time() - start

                results[num_partitions] = duration
                print(f"  {num_partitions} partitions: {duration:.3f}s")

            return results

        return self.benchmark("Scalability Test", run)

    def run_all(self):
        """Run all benchmarks."""
        print("=" * 60)
        print("PyFlow Benchmark Suite")
        print("=" * 60)

        self.benchmark_word_count()
        self.benchmark_filter_heavy()
        self.benchmark_map_transformations()
        self.benchmark_group_by()
        self.benchmark_reduce_by_key()
        self.benchmark_join()
        self.benchmark_sort()
        self.benchmark_cache_performance()
        self.benchmark_scalability()

        print("\n" + "=" * 60)
        print("Summary")
        print("=" * 60)

        for name, result in self.results.items():
            if isinstance(result['result'], dict):
                print(f"{name}: {result['duration']:.2f}s")
            else:
                print(f"{name}: {result['duration']:.2f}s (result: {result['result']})")

        # Print profiling summary
        print("\n" + "=" * 60)
        print("Profiling Data")
        print("=" * 60)
        profiler.print_summary()

        self.ctx.stop()


def main():
    """Run benchmarks."""
    suite = BenchmarkSuite(master="local")
    suite.run_all()


if __name__ == "__main__":
    main()
