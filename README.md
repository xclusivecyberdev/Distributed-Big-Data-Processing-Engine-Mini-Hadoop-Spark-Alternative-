# PyFlow - Distributed Big Data Processing Engine

A simplified, educational distributed data processing engine inspired by Apache Spark and Hadoop MapReduce.

## Overview

PyFlow is a teaching-oriented distributed computing framework that implements core big data processing concepts including:

- **Master-Worker Architecture**: Cluster manager with job scheduling, worker health monitoring, and fault tolerance
- **Data Ingestion**: Support for CSV, JSON, Parquet, and text files with intelligent partitioning
- **Processing Pipeline**: Map, filter, reduce, groupBy, join, sort operations with lazy evaluation
- **Fault Tolerance**: Task retries, heartbeat monitoring, and lineage-based recomputation
- **Distributed Storage**: File abstraction with replication and consistency models
- **Monitoring Dashboard**: Real-time cluster health, job metrics, and performance profiling

## Quick Start

### Installation

```bash
pip install -r requirements.txt
python setup.py install
```

### Starting a Cluster

```bash
# Start the master node
python -m pyflow.cluster.master --port 5000

# Start worker nodes (in separate terminals)
python -m pyflow.cluster.worker --master localhost:5000 --port 5001
python -m pyflow.cluster.worker --master localhost:5000 --port 5002
```

### Simple Example

```python
from pyflow import PyFlowContext

# Create a context
ctx = PyFlowContext(master="localhost:5000")

# Load and process data
dataset = ctx.read_text("data.txt") \
    .map(lambda x: x.upper()) \
    .filter(lambda x: len(x) > 10) \
    .collect()

print(dataset)
```

## Architecture

PyFlow consists of several key components:

1. **Cluster Manager (Master)**: Coordinates job execution, schedules tasks, monitors worker health
2. **Worker Nodes**: Execute tasks, store data partitions, report status
3. **DAG Scheduler**: Builds execution graphs and optimizes computation
4. **Execution Engine**: Manages task pipelining, caching, and lazy evaluation
5. **Distributed File System**: Handles data storage with replication
6. **Monitoring System**: Provides observability into cluster operations

## Features

### Data Operations

- `map()`, `flatMap()` - Transform data
- `filter()` - Filter records
- `reduce()`, `reduceByKey()` - Aggregate data
- `groupBy()`, `groupByKey()` - Group records
- `join()`, `leftJoin()` - Join datasets
- `sort()`, `sortByKey()` - Sort data
- Custom UDFs - User-defined functions

### Fault Tolerance

- Automatic task retry on failure
- Worker heartbeat monitoring
- Lineage-based recomputation
- Data replication (configurable)

### Performance

- Lazy evaluation
- In-memory caching
- Pipeline optimization
- Shuffle optimization

## Monitoring Dashboard

Access the web dashboard at `http://localhost:8080` to view:

- Cluster health and worker status
- Active and completed jobs
- Task execution times and throughput
- CPU, memory, and network metrics
- Job history and error logs

## Deployment

### Docker Swarm

```bash
cd deployment/docker
docker-compose up --scale worker=3
```

### Kubernetes

```bash
cd deployment/kubernetes
kubectl apply -f .
```

## Documentation

- [Architecture Guide](docs/architecture.md)
- [API Reference](docs/api_reference.md)
- [Deployment Guide](docs/deployment_guide.md)
- [Benchmarks](docs/benchmarks.md)

## Examples

See the `examples/` directory for complete working examples:

- Word Count
- Log Analysis
- Join Operations
- Machine Learning Pipeline

## License

MIT License - Educational and Research Use

## Contributing

This is an educational project. Contributions welcome!
