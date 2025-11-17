"""
Log Analysis Example

Demonstrates analyzing log files to extract insights using PyFlow.
"""

from pyflow import PyFlowContext
import json


def main():
    # Create PyFlow context
    ctx = PyFlowContext(master="local", app_name="LogAnalysis")

    # Sample log data
    logs = [
        {"timestamp": "2024-01-01T10:00:00", "level": "INFO", "message": "Server started", "user_id": "user1"},
        {"timestamp": "2024-01-01T10:01:00", "level": "ERROR", "message": "Connection failed", "user_id": "user2"},
        {"timestamp": "2024-01-01T10:02:00", "level": "INFO", "message": "Request processed", "user_id": "user1"},
        {"timestamp": "2024-01-01T10:03:00", "level": "WARNING", "message": "High memory usage", "user_id": "user3"},
        {"timestamp": "2024-01-01T10:04:00", "level": "ERROR", "message": "Timeout", "user_id": "user2"},
        {"timestamp": "2024-01-01T10:05:00", "level": "INFO", "message": "Request processed", "user_id": "user1"},
    ]

    # Create dataset
    dataset = ctx.parallelize(logs, num_partitions=2)

    # Analysis 1: Count log levels
    print("Log Level Distribution:")
    level_counts = dataset \
        .map(lambda log: (log["level"], 1)) \
        .reduceByKey(lambda a, b: a + b) \
        .collect()

    for level, count in level_counts:
        print(f"  {level}: {count}")

    # Analysis 2: Find users with errors
    print("\nUsers with Errors:")
    error_users = dataset \
        .filter(lambda log: log["level"] == "ERROR") \
        .map(lambda log: log["user_id"]) \
        .distinct() \
        .collect()

    for user in error_users:
        print(f"  {user}")

    # Analysis 3: Count actions per user
    print("\nActions per User:")
    user_actions = dataset \
        .map(lambda log: (log["user_id"], 1)) \
        .reduceByKey(lambda a, b: a + b) \
        .sort(key=lambda x: x[1], reverse=True) \
        .collect()

    for user, count in user_actions:
        print(f"  {user}: {count} actions")

    # Stop context
    ctx.stop()


if __name__ == "__main__":
    main()
