# PyFlow API Reference

## PyFlowContext

Entry point for PyFlow applications.

### Constructor

```python
PyFlowContext(master="local", app_name="PyFlow")
```

**Parameters:**
- `master` (str): Master node URL or "local" for local mode
- `app_name` (str): Application name

### Methods

#### parallelize()
```python
ctx.parallelize(data, num_partitions=4)
```
Create a dataset from a Python list.

**Parameters:**
- `data` (list): Input data
- `num_partitions` (int): Number of partitions

**Returns:** Dataset

**Example:**
```python
ctx = PyFlowContext()
dataset = ctx.parallelize([1, 2, 3, 4, 5], num_partitions=2)
```

#### read_text()
```python
ctx.read_text(path, num_partitions=4)
```
Read a text file.

**Parameters:**
- `path` (str): File path
- `num_partitions` (int): Number of partitions

**Returns:** Dataset

#### read_csv()
```python
ctx.read_csv(path, header=True, delimiter=',', num_partitions=4)
```
Read a CSV file.

**Parameters:**
- `path` (str): File path
- `header` (bool): Whether first row is header
- `delimiter` (str): Field delimiter
- `num_partitions` (int): Number of partitions

**Returns:** Dataset

#### read_json()
```python
ctx.read_json(path, lines=False, num_partitions=4)
```
Read a JSON file.

**Parameters:**
- `path` (str): File path
- `lines` (bool): JSON Lines format
- `num_partitions` (int): Number of partitions

**Returns:** Dataset

#### read_parquet()
```python
ctx.read_parquet(path, num_partitions=4)
```
Read a Parquet file.

**Parameters:**
- `path` (str): File path
- `num_partitions` (int): Number of partitions

**Returns:** Dataset

#### range()
```python
ctx.range(start, end, step=1, num_partitions=4)
```
Create a dataset from a range of integers.

**Parameters:**
- `start` (int): Start value
- `end` (int): End value (exclusive)
- `step` (int): Step size
- `num_partitions` (int): Number of partitions

**Returns:** Dataset

## Dataset

Distributed dataset with lazy evaluation.

### Transformations (Lazy)

#### map()
```python
dataset.map(func)
```
Apply a function to each element.

**Parameters:**
- `func` (callable): Function to apply

**Returns:** Dataset

**Example:**
```python
dataset.map(lambda x: x * 2)
```

#### flatMap()
```python
dataset.flatMap(func)
```
Apply a function that returns a list, then flatten.

**Parameters:**
- `func` (callable): Function returning list

**Returns:** Dataset

**Example:**
```python
dataset.flatMap(lambda x: [x, x * 2])
```

#### filter()
```python
dataset.filter(func)
```
Filter elements matching a predicate.

**Parameters:**
- `func` (callable): Predicate function

**Returns:** Dataset

**Example:**
```python
dataset.filter(lambda x: x > 10)
```

#### groupBy()
```python
dataset.groupBy(func)
```
Group elements by key.

**Parameters:**
- `func` (callable): Key function

**Returns:** Dataset of (key, [values]) tuples

**Example:**
```python
dataset.groupBy(lambda x: x % 2)
```

#### reduceByKey()
```python
dataset.reduceByKey(func)
```
Reduce values for each key.

**Parameters:**
- `func` (callable): Binary reduction function

**Returns:** Dataset of (key, value) tuples

**Example:**
```python
# Sum values by key
dataset.reduceByKey(lambda a, b: a + b)
```

#### join()
```python
dataset.join(other, join_type="inner")
```
Join with another dataset.

**Parameters:**
- `other` (Dataset): Dataset to join with
- `join_type` (str): "inner", "left", "right", or "outer"

**Returns:** Dataset of (key, (left_value, right_value)) tuples

**Example:**
```python
dataset1.join(dataset2, join_type="inner")
```

#### sort()
```python
dataset.sort(key=None, reverse=False)
```
Sort elements.

**Parameters:**
- `key` (callable): Key function for sorting
- `reverse` (bool): Sort in reverse order

**Returns:** Dataset

**Example:**
```python
dataset.sort(key=lambda x: x[1], reverse=True)
```

#### distinct()
```python
dataset.distinct()
```
Remove duplicates.

**Returns:** Dataset

#### union()
```python
dataset.union(other)
```
Union with another dataset.

**Parameters:**
- `other` (Dataset): Dataset to union with

**Returns:** Dataset

#### cache()
```python
dataset.cache()
```
Mark this dataset for caching in memory.

**Returns:** Dataset (self)

**Example:**
```python
cached_data = dataset.map(expensive_function).cache()
# Use cached_data multiple times without recomputation
```

### Actions (Eager)

#### collect()
```python
dataset.collect()
```
Collect all data to the driver.

**Returns:** list

**Example:**
```python
results = dataset.collect()
print(results)
```

#### count()
```python
dataset.count()
```
Count the number of elements.

**Returns:** int

#### take()
```python
dataset.take(n)
```
Take the first n elements.

**Parameters:**
- `n` (int): Number of elements

**Returns:** list

#### first()
```python
dataset.first()
```
Get the first element.

**Returns:** Any

#### reduce()
```python
dataset.reduce(func)
```
Reduce all elements using a binary function.

**Parameters:**
- `func` (callable): Binary reduction function

**Returns:** Reduced value

**Example:**
```python
# Sum all elements
total = dataset.reduce(lambda a, b: a + b)
```

#### foreach()
```python
dataset.foreach(func)
```
Apply a function to each element (for side effects).

**Parameters:**
- `func` (callable): Function to apply

**Example:**
```python
dataset.foreach(lambda x: print(x))
```

#### saveAsTextFile()
```python
dataset.saveAsTextFile(path)
```
Save dataset as text file.

**Parameters:**
- `path` (str): Output file path

#### sum()
```python
dataset.sum()
```
Sum all elements.

**Returns:** Numeric sum

#### mean()
```python
dataset.mean()
```
Calculate mean of all elements.

**Returns:** float

#### max()
```python
dataset.max(key=None)
```
Find maximum element.

**Parameters:**
- `key` (callable): Optional key function

**Returns:** Maximum value

#### min()
```python
dataset.min(key=None)
```
Find minimum element.

**Parameters:**
- `key` (callable): Optional key function

**Returns:** Minimum value

#### show()
```python
dataset.show(n=20)
```
Display first n elements.

**Parameters:**
- `n` (int): Number of elements to show

#### explain()
```python
dataset.explain()
```
Print the execution plan.

## Configuration

Access and modify configuration:

```python
from pyflow.utils.config import config

# Get value
value = config.get("master.port")

# Set value
config.set("master.port", 5001)

# Update multiple
config.update({
    "worker.cores": 8,
    "task.max_retries": 5
})
```

## Common Patterns

### Word Count
```python
from pyflow import PyFlowContext

ctx = PyFlowContext()
words = ctx.read_text("data.txt") \
    .flatMap(lambda line: line.split()) \
    .map(lambda word: (word, 1)) \
    .reduceByKey(lambda a, b: a + b)

results = words.collect()
```

### Group and Aggregate
```python
# Group by key and sum values
data = [(\"A\", 1), (\"B\", 2), (\"A\", 3), (\"B\", 4)]
dataset = ctx.parallelize(data)

result = dataset.reduceByKey(lambda a, b: a + b).collect()
# Result: [(\"A\", 4), (\"B\", 6)]
```

### Join Datasets
```python
users = ctx.parallelize([
    (\"user1\", {\"name\": \"Alice\"}),
    (\"user2\", {\"name\": \"Bob\"})
])

orders = ctx.parallelize([
    (\"user1\", {\"amount\": 100}),
    (\"user2\", {\"amount\": 200})
])

result = users.join(orders).collect()
```

### Pipeline with Caching
```python
# Cache intermediate result
enriched = dataset \
    .map(transform_function) \
    .filter(predicate) \
    .cache()

# Use cached data multiple times
summary1 = enriched.groupBy(key1).count()
summary2 = enriched.groupBy(key2).count()
```

## Performance Tips

1. **Use caching wisely**:
   ```python
   # Cache datasets used multiple times
   filtered_data = dataset.filter(is_valid).cache()
   ```

2. **Minimize shuffles**:
   ```python
   # Good: Single reduceByKey
   dataset.reduceByKey(add).reduceByKey(multiply)

   # Better: Combine operations
   dataset.reduceByKey(lambda a, b: multiply(add(a, b), factor))
   ```

3. **Appropriate partitioning**:
   ```python
   # Too few partitions: underutilized workers
   # Too many partitions: excessive overhead
   # Rule of thumb: 2-4 partitions per CPU core
   ctx.parallelize(data, num_partitions=num_workers * 4)
   ```

4. **Lazy evaluation**:
   ```python
   # Chain transformations before action
   result = dataset \
       .map(func1) \
       .filter(func2) \
       .map(func3) \
       .collect()  # Only triggers execution here
   ```

5. **Avoid collect on large datasets**:
   ```python
   # Bad: Brings all data to driver
   all_data = dataset.collect()

   # Good: Use aggregations
   count = dataset.count()
   sample = dataset.take(100)
   ```
