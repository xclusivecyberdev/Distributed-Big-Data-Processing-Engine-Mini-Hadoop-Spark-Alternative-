"""
Complete Data Processing Pipeline Example

Demonstrates a more complex pipeline with multiple transformations,
caching, and different operations.
"""

from pyflow import PyFlowContext


def main():
    # Create PyFlow context
    ctx = PyFlowContext(master="local", app_name="DataPipeline")

    # Sample sales data
    sales_data = [
        {"date": "2024-01-01", "product": "Laptop", "quantity": 2, "price": 1200, "region": "North"},
        {"date": "2024-01-01", "product": "Mouse", "quantity": 5, "price": 25, "region": "South"},
        {"date": "2024-01-02", "product": "Laptop", "quantity": 1, "price": 1200, "region": "North"},
        {"date": "2024-01-02", "product": "Keyboard", "quantity": 3, "price": 75, "region": "East"},
        {"date": "2024-01-02", "product": "Mouse", "quantity": 10, "price": 25, "region": "West"},
        {"date": "2024-01-03", "product": "Monitor", "quantity": 4, "price": 300, "region": "North"},
        {"date": "2024-01-03", "product": "Laptop", "quantity": 2, "price": 1200, "region": "South"},
    ]

    # Create dataset
    dataset = ctx.parallelize(sales_data, num_partitions=3)

    # Add computed column: total_amount
    enriched = dataset.map(
        lambda record: {**record, "total_amount": record["quantity"] * record["price"]}
    ).cache()  # Cache this result as we'll use it multiple times

    print("=== Enriched Data (First 5) ===")
    enriched.take(5)
    for item in enriched.take(5):
        print(f"  {item}")

    # Analysis 1: Total sales by product
    print("\n=== Total Sales by Product ===")
    product_sales = enriched \
        .map(lambda x: (x["product"], x["total_amount"])) \
        .reduceByKey(lambda a, b: a + b) \
        .sort(key=lambda x: x[1], reverse=True) \
        .collect()

    for product, total in product_sales:
        print(f"  {product}: ${total:,.2f}")

    # Analysis 2: Total sales by region
    print("\n=== Total Sales by Region ===")
    region_sales = enriched \
        .map(lambda x: (x["region"], x["total_amount"])) \
        .reduceByKey(lambda a, b: a + b) \
        .sort(key=lambda x: x[1], reverse=True) \
        .collect()

    for region, total in region_sales:
        print(f"  {region}: ${total:,.2f}")

    # Analysis 3: Items sold by date
    print("\n=== Items Sold by Date ===")
    daily_items = enriched \
        .map(lambda x: (x["date"], x["quantity"])) \
        .reduceByKey(lambda a, b: a + b) \
        .sort(key=lambda x: x[0]) \
        .collect()

    for date, quantity in daily_items:
        print(f"  {date}: {quantity} items")

    # Analysis 4: High-value transactions (>= $1000)
    print("\n=== High-Value Transactions ===")
    high_value = enriched \
        .filter(lambda x: x["total_amount"] >= 1000) \
        .collect()

    for transaction in high_value:
        print(f"  {transaction['date']}: {transaction['product']} x{transaction['quantity']} = ${transaction['total_amount']}")

    # Analysis 5: Summary statistics
    print("\n=== Summary Statistics ===")
    total_revenue = enriched.map(lambda x: x["total_amount"]).sum()
    total_items = enriched.map(lambda x: x["quantity"]).sum()
    avg_transaction = enriched.map(lambda x: x["total_amount"]).mean()
    max_transaction = enriched.map(lambda x: x["total_amount"]).max()

    print(f"  Total Revenue: ${total_revenue:,.2f}")
    print(f"  Total Items Sold: {total_items}")
    print(f"  Average Transaction: ${avg_transaction:,.2f}")
    print(f"  Maximum Transaction: ${max_transaction:,.2f}")

    # Show execution plan for one operation
    print("\n=== Execution Plan for Product Sales ===")
    product_sales_ds = enriched \
        .map(lambda x: (x["product"], x["total_amount"])) \
        .reduceByKey(lambda a, b: a + b)
    product_sales_ds.explain()

    # Stop context
    ctx.stop()


if __name__ == "__main__":
    main()
