# PyFlow Quick Start Guide

## Installation

### From Source

```bash
# Clone repository
git clone https://github.com/your-org/pyflow.git
cd pyflow

# Install dependencies
pip install -r requirements.txt

# Install PyFlow
python setup.py install
```

### Using pip (when published)

```bash
pip install pyflow-engine
```

## Local Mode (Single Machine)

The quickest way to get started is using local mode:

```python
from pyflow import PyFlowContext

# Create context in local mode
ctx = PyFlowContext(master="local", app_name="MyApp")

# Create a dataset
data = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
dataset = ctx.parallelize(data)

# Apply transformations
result = dataset \
    .map(lambda x: x * 2) \
    .filter(lambda x: x > 10) \
    .collect()

print(result)  # [12, 14, 16, 18, 20]

# Stop context
ctx.stop()
```

## Distributed Mode (Multi-Machine)

### 1. Start Master Node

On the master machine:

```bash
# Start master
python -m pyflow.cluster.master --host 0.0.0.0 --port 5000
```

Or using the installed command:

```bash
pyflow-master --host 0.0.0.0 --port 5000
```

### 2. Start Worker Nodes

On each worker machine:

```bash
# Start worker (replace with actual master IP)
python -m pyflow.cluster.worker \
    --master http://192.168.1.100:5000 \
    --port 5001 \
    --cores 4
```

Or:

```bash
pyflow-worker --master http://192.168.1.100:5000 --port 5001
```

### 3. Start Monitoring Dashboard (Optional)

```bash
python -m pyflow.monitoring.dashboard \
    --master http://192.168.1.100:5000 \
    --port 8080
```

Access at: http://localhost:8080

### 4. Submit Jobs

```python
from pyflow import PyFlowContext

# Connect to cluster
ctx = PyFlowContext(
    master="http://192.168.1.100:5000",
    app_name="DistributedApp"
)

# Read data
dataset = ctx.read_text("large_file.txt")

# Process data
word_counts = dataset \
    .flatMap(lambda line: line.split()) \
    .map(lambda word: (word, 1)) \
    .reduceByKey(lambda a, b: a + b)

# Get results
top_words = word_counts \
    .sort(key=lambda x: x[1], reverse=True) \
    .take(10)

print(top_words)

ctx.stop()
```

## Docker Deployment

### Using Docker Compose

```bash
cd deployment/docker

# Start entire cluster (1 master + 3 workers + dashboard)
docker-compose up -d

# Scale workers
docker-compose up -d --scale worker=5

# View logs
docker-compose logs -f

# Stop cluster
docker-compose down
```

### Manual Docker Commands

```bash
# Build images
docker build -f deployment/docker/Dockerfile.master -t pyflow-master .
docker build -f deployment/docker/Dockerfile.worker -t pyflow-worker .

# Create network
docker network create pyflow-network

# Run master
docker run -d --name pyflow-master \
    --network pyflow-network \
    -p 5000:5000 \
    pyflow-master

# Run workers
docker run -d --name pyflow-worker1 \
    --network pyflow-network \
    -p 5001:5001 \
    -e MASTER_URL=http://pyflow-master:5000 \
    pyflow-worker
```

## Kubernetes Deployment

```bash
cd deployment/kubernetes

# Deploy master
kubectl apply -f master-deployment.yaml

# Deploy workers
kubectl apply -f worker-deployment.yaml

# Deploy dashboard
kubectl apply -f dashboard-deployment.yaml

# Check status
kubectl get pods -l app=pyflow

# Get service URLs
kubectl get services
```

## Basic Examples

### Word Count

```python
from pyflow import PyFlowContext

ctx = PyFlowContext()

words = ctx.parallelize([
    "hello world",
    "hello pyflow",
    "world of big data"
])

word_counts = words \
    .flatMap(lambda line: line.split()) \
    .map(lambda word: (word, 1)) \
    .reduceByKey(lambda a, b: a + b) \
    .collect()

print(word_counts)
```

### Reading Files

```python
# Text file
text_data = ctx.read_text("data.txt")

# CSV file
csv_data = ctx.read_csv("data.csv", header=True)

# JSON file
json_data = ctx.read_json("data.json")

# Parquet file
parquet_data = ctx.read_parquet("data.parquet")
```

### Data Transformations

```python
dataset = ctx.parallelize([1, 2, 3, 4, 5])

# Map
doubled = dataset.map(lambda x: x * 2)

# Filter
filtered = dataset.filter(lambda x: x > 2)

# FlatMap
flattened = dataset.flatMap(lambda x: [x, x * 2])

# Distinct
unique = dataset.union(dataset).distinct()
```

### Aggregations

```python
data = ctx.parallelize([1, 2, 3, 4, 5])

# Count
count = data.count()

# Sum
total = data.sum()

# Mean
average = data.mean()

# Max/Min
maximum = data.max()
minimum = data.min()

# Reduce
product = data.reduce(lambda a, b: a * b)
```

### Key-Value Operations

```python
pairs = ctx.parallelize([
    ("apple", 5),
    ("banana", 3),
    ("apple", 2),
    ("banana", 4)
])

# Group by key
grouped = pairs.groupBy(lambda x: x[0])

# Reduce by key
totals = pairs.reduceByKey(lambda a, b: a + b)
```

### Joins

```python
users = ctx.parallelize([
    (1, "Alice"),
    (2, "Bob")
])

orders = ctx.parallelize([
    (1, 100),
    (2, 200)
])

# Inner join
joined = users.join(orders)
```

### Caching

```python
# Cache intermediate result
expensive_data = dataset \
    .map(expensive_computation) \
    .cache()

# Use multiple times without recomputation
result1 = expensive_data.filter(predicate1).count()
result2 = expensive_data.filter(predicate2).sum()
```

## Running Examples

```bash
# Word count
python examples/word_count.py

# Log analysis
python examples/log_analysis.py

# Join example
python examples/join_example.py

# Complete pipeline
python examples/data_processing_pipeline.py
```

## Running Benchmarks

```bash
# Run all benchmarks
python benchmarks/benchmark_suite.py
```

## Monitoring

### Web Dashboard

Access the monitoring dashboard at: http://localhost:8080

Features:
- Cluster health status
- Worker node information
- Job and task metrics
- Real-time performance monitoring

### API Endpoints

Master node exposes REST API:

- `GET /health` - Health check
- `GET /workers` - List workers
- `GET /jobs` - List jobs
- `GET /stats` - Cluster statistics
- `POST /jobs/submit` - Submit job

Example:

```bash
curl http://localhost:5000/health
curl http://localhost:5000/stats
```

## Configuration

Environment variables:

```bash
# Master
export PYFLOW_MASTER_HOST=0.0.0.0
export PYFLOW_MASTER_PORT=5000

# Worker
export PYFLOW_WORKER_CORES=4
export PYFLOW_WORKER_MEMORY=4g

# Monitoring
export PYFLOW_MONITOR_PORT=8080
```

Configuration file:

```python
from pyflow.utils.config import config

# Set configuration
config.set("task.max_retries", 5)
config.set("storage.replication_factor", 3)
```

## Troubleshooting

### Worker Not Connecting

Check:
1. Master is running and accessible
2. Network connectivity between master and worker
3. Firewall rules allow connections
4. Correct master URL in worker configuration

### Jobs Failing

Check:
1. Worker logs for errors
2. Task retry count and errors
3. Available worker resources
4. Data serialization issues

### Performance Issues

Tips:
1. Increase number of partitions
2. Add more worker nodes
3. Use caching for reused datasets
4. Monitor shuffle operations
5. Check network bandwidth

## Next Steps

- Read the [Architecture Guide](architecture.md)
- Explore [API Reference](api_reference.md)
- Review [Deployment Guide](deployment/docker/README.md)
- Try more [Examples](../examples/)

## Getting Help

- Documentation: `docs/`
- Issues: GitHub Issues
- Examples: `examples/`
