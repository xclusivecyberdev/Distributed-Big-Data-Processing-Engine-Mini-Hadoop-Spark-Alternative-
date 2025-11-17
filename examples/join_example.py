"""
Join Example

Demonstrates joining two datasets, similar to SQL joins.
"""

from pyflow import PyFlowContext


def main():
    # Create PyFlow context
    ctx = PyFlowContext(master="local", app_name="JoinExample")

    # Sample data: users
    users = [
        ("user1", {"name": "Alice", "age": 30}),
        ("user2", {"name": "Bob", "age": 25}),
        ("user3", {"name": "Charlie", "age": 35}),
    ]

    # Sample data: orders
    orders = [
        ("user1", {"order_id": "order1", "amount": 100}),
        ("user1", {"order_id": "order2", "amount": 150}),
        ("user2", {"order_id": "order3", "amount": 200}),
        ("user4", {"order_id": "order4", "amount": 75}),  # No matching user
    ]

    # Create datasets
    users_ds = ctx.parallelize(users, num_partitions=2)
    orders_ds = ctx.parallelize(orders, num_partitions=2)

    # Inner join: only users with orders
    print("Inner Join (Users with Orders):")
    inner_joined = users_ds.join(orders_ds, join_type="inner")
    results = inner_joined.collect()

    for user_id, (user_info, order_info) in results:
        print(f"  {user_info['name']} ordered {order_info['order_id']} for ${order_info['amount']}")

    # Left join: all users, with or without orders
    print("\nLeft Join (All Users):")
    left_joined = users_ds.join(orders_ds, join_type="left")
    results = left_joined.collect()

    for user_id, (user_info, order_info) in results:
        if order_info:
            print(f"  {user_info['name']} has order {order_info['order_id']}")
        else:
            print(f"  {user_info['name']} has no orders")

    # Aggregate: Total order amount per user
    print("\nTotal Order Amount per User:")
    order_totals = orders_ds \
        .map(lambda x: (x[0], x[1]["amount"])) \
        .reduceByKey(lambda a, b: a + b) \
        .collect()

    # Join with user names
    totals_with_names = ctx.parallelize(order_totals).join(users_ds, join_type="left")

    for user_id, (total, user_info) in totals_with_names.collect():
        name = user_info["name"] if user_info else user_id
        print(f"  {name}: ${total}")

    # Stop context
    ctx.stop()


if __name__ == "__main__":
    main()
