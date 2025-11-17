"""
Word Count Example - Classic MapReduce Demo

This example demonstrates how to count word occurrences in text files
using PyFlow's distributed processing capabilities.
"""

from pyflow import PyFlowContext


def main():
    # Create PyFlow context
    ctx = PyFlowContext(master="local", app_name="WordCount")

    # Sample text data
    lines = [
        "Hello world",
        "Hello PyFlow",
        "PyFlow is a distributed data processing engine",
        "Hello distributed computing",
        "World of big data"
    ]

    # Create dataset from list
    dataset = ctx.parallelize(lines, num_partitions=2)

    # Word count pipeline
    word_counts = dataset \
        .flatMap(lambda line: line.lower().split()) \
        .map(lambda word: (word, 1)) \
        .reduceByKey(lambda a, b: a + b) \
        .sort(key=lambda x: x[1], reverse=True)

    # Show execution plan
    print("Execution Plan:")
    word_counts.explain()

    # Execute and collect results
    print("\nWord Counts:")
    results = word_counts.collect()

    for word, count in results:
        print(f"  {word}: {count}")

    print(f"\nTotal unique words: {len(results)}")

    # Stop context
    ctx.stop()


if __name__ == "__main__":
    main()
