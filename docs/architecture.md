# PyFlow Architecture

## Overview

PyFlow is a distributed big data processing engine inspired by Apache Spark and Hadoop MapReduce, designed for educational and research purposes. It implements core distributed computing concepts with a focus on clarity and simplicity.

## System Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                         PyFlow System                            │
├─────────────────────────────────────────────────────────────────┤
│                                                                   │
│  ┌─────────────┐         ┌─────────────────────────────────┐   │
│  │   Client    │────────>│      Cluster Manager (Master)   │   │
│  │ Application │         │                                  │   │
│  └─────────────┘         │  - Job Scheduler                │   │
│                          │  - Task Allocator                │   │
│                          │  - Health Monitor                │   │
│                          │  - Lineage Tracker               │   │
│                          └──────────┬──────────────────────┘   │
│                                     │                            │
│                      ┌──────────────┼──────────────┐            │
│                      │              │              │            │
│            ┌─────────▼──────┐ ┌────▼──────┐ ┌────▼──────┐     │
│            │   Worker Node  │ │  Worker   │ │  Worker   │     │
│            │                │ │  Node     │ │  Node     │     │
│            │ - Task Exec    │ │           │ │           │     │
│            │ - Data Storage │ │           │ │           │     │
│            │ - Heartbeat    │ │           │ │           │     │
│            └────────────────┘ └───────────┘ └───────────┘     │
│                                                                   │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │              Distributed File System (DFS)                │  │
│  │   Block Storage │ Replication │ Integrity Checking       │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                   │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │              Monitoring Dashboard                         │  │
│  │   Cluster Health │ Job Metrics │ Performance Stats       │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                   │
└─────────────────────────────────────────────────────────────────┘
```

## Core Components

### 1. Cluster Manager (Master Node)

The master node is the central coordinator of the PyFlow cluster.

**Responsibilities:**
- Job scheduling and task allocation
- Worker registration and health monitoring
- Fault detection and recovery
- Cluster state management
- API endpoints for job submission

**Key Classes:**
- `ClusterMaster`: Main master node implementation
- `Scheduler`: Job and task scheduling logic
- `HeartbeatMonitor`: Worker health monitoring

**Location:** `pyflow/cluster/master.py`

### 2. Worker Nodes

Worker nodes execute tasks and store data partitions.

**Responsibilities:**
- Task execution
- Data partition storage
- Heartbeat reporting
- Resource monitoring (CPU, memory)

**Key Classes:**
- `WorkerNode`: Main worker implementation
- Task execution loop
- Local storage management

**Location:** `pyflow/cluster/worker.py`

### 3. DAG Scheduler

Builds and optimizes execution plans as Directed Acyclic Graphs.

**Features:**
- Lazy evaluation
- Operation pipelining
- Stage identification (shuffle boundaries)
- Cache-aware optimization

**Key Classes:**
- `DAGScheduler`: DAG construction and optimization
- `DAGNode`: Represents operations in the graph

**Location:** `pyflow/execution/dag.py`

### 4. Execution Engine

Executes operations on data, supporting both single-node and distributed execution.

**Features:**
- Partition-based execution
- In-memory caching
- Pipeline optimization
- Shuffle operations

**Key Classes:**
- `ExecutionEngine`: Main execution logic
- Cache management
- Partition processing

**Location:** `pyflow/execution/engine.py`

### 5. Dataset API

High-level API for data transformations and actions.

**Transformations (Lazy):**
- `map()`, `flatMap()`: Element-wise transformations
- `filter()`: Filtering
- `groupBy()`, `reduceByKey()`: Aggregations
- `join()`: Dataset joins
- `sort()`: Sorting
- `distinct()`: Deduplication

**Actions (Eager):**
- `collect()`: Gather all data
- `count()`: Count elements
- `reduce()`: Aggregate
- `take()`: Get first N elements
- `saveAsTextFile()`: Write to file

**Location:** `pyflow/core/dataset.py`, `pyflow/core/context.py`

### 6. Partitioning Strategies

Data partitioning for distributed processing.

**Strategies:**
- **Hash Partitioning**: Distribute by hash of key
- **Range Partitioning**: Distribute by value ranges
- **Round-Robin**: Sequential distribution
- **Custom**: User-defined partitioning

**Location:** `pyflow/core/partition.py`

### 7. Lineage Tracking

Tracks data transformations for fault tolerance.

**Features:**
- DAG of transformations
- Recomputation plans
- Narrow vs wide dependencies
- Shuffle boundary detection

**Key Classes:**
- `LineageGraph`: Tracks transformation lineage
- `LineageNode`: Single transformation in lineage

**Location:** `pyflow/core/lineage.py`

### 8. Distributed File System

Block-based distributed storage with replication.

**Features:**
- Block-based storage
- Configurable replication
- Data integrity verification (checksums)
- Eventual or strong consistency

**Key Classes:**
- `DistributedFileSystem`: Main DFS implementation
- `Block`: Data block representation
- `FileMetadata`: File metadata management

**Location:** `pyflow/storage/dfs.py`

### 9. Monitoring & Metrics

Real-time cluster monitoring and performance metrics.

**Features:**
- Cluster health dashboard
- Job and task metrics
- Resource utilization (CPU, memory, disk)
- Performance profiling
- Web-based UI

**Components:**
- Web dashboard (Flask)
- Metrics collection
- Performance profiler

**Location:** `pyflow/monitoring/`

## Data Flow

### Job Submission Flow

```
1. Client Application
   └─> PyFlowContext.parallelize() or read_*()
       └─> Create Dataset with initial data

2. Transformations (Lazy)
   └─> Dataset.map(), filter(), etc.
       └─> Build DAG of operations
           └─> No execution yet

3. Action (Trigger)
   └─> Dataset.collect(), count(), etc.
       └─> DAG Scheduler optimizes plan
           └─> Execution Engine runs operations
               └─> Return results to client
```

### Distributed Execution Flow

```
1. Master receives job
   └─> Scheduler creates tasks

2. Tasks assigned to workers
   └─> Based on data locality
   └─> Round-robin for load balancing

3. Workers execute tasks
   └─> Read input partitions
   └─> Apply transformations
   └─> Write output partitions

4. Shuffle (if needed)
   └─> Redistribute data across workers
   └─> Based on partitioning strategy

5. Results collected
   └─> Final data returned to client
```

## Fault Tolerance

PyFlow implements multiple fault tolerance mechanisms:

### 1. Task Retry
- Failed tasks automatically retried (configurable limit)
- Exponential backoff for retries

### 2. Worker Failure Detection
- Heartbeat monitoring (default: 5s interval)
- Timeout-based failure detection (default: 30s)
- Automatic task rescheduling

### 3. Lineage-Based Recovery
- Complete transformation history tracked
- Lost partitions recomputed from source
- Minimal recomputation (only affected partitions)

### 4. Data Replication
- Configurable replication factor (default: 2)
- Multiple copies across workers
- Automatic failover to replicas

## Optimization Techniques

### 1. Lazy Evaluation
- Operations not executed until action called
- Allows optimization across entire pipeline

### 2. Operation Pipelining
- Narrow transformations combined into single stage
- Reduces data serialization overhead

### 3. In-Memory Caching
- Frequently used datasets cached in memory
- Marked with `.cache()` method
- Reduces recomputation

### 4. Shuffle Optimization
- Minimize data movement
- Local aggregation before shuffle
- Efficient serialization (msgpack)

### 5. Partition Pruning
- Skip unnecessary partitions
- Filter pushdown when possible

## Configuration

Key configuration parameters:

```python
# Master
master.host = "localhost"
master.port = 5000
master.heartbeat_interval = 5
master.heartbeat_timeout = 30

# Worker
worker.cores = 4
worker.memory = "4g"
worker.heartbeat_interval = 3

# Task Execution
task.max_retries = 3
task.retry_delay = 1
task.timeout = 300

# Storage
storage.replication_factor = 2
storage.block_size = 67108864  # 64MB
storage.consistency = "eventual"

# Execution
execution.parallelism = 8
execution.shuffle_partitions = 200
execution.memory_fraction = 0.6
execution.storage_fraction = 0.3
```

## Performance Characteristics

### Scalability
- **Horizontal**: Add more workers for increased capacity
- **Vertical**: Increase worker resources (CPU, memory)
- **Data**: Handles datasets larger than memory via partitioning

### Throughput
- Depends on:
  - Number of workers
  - Worker resources
  - Network bandwidth
  - Data locality
  - Shuffle volume

### Latency
- Overhead:
  - Job scheduling: ~10-50ms
  - Task startup: ~50-100ms
  - Network serialization: ~1-10ms per MB

## Comparison with Production Systems

| Feature | PyFlow | Apache Spark | Hadoop MapReduce |
|---------|--------|--------------|------------------|
| Language | Python | Scala/Java/Python | Java |
| API Complexity | Simple | Moderate | Complex |
| Fault Tolerance | Lineage + Retry | Lineage (RDD) | Replication |
| Execution | In-memory | In-memory | Disk-based |
| Use Case | Education/Research | Production | Legacy batch |
| Scalability | 10-100 nodes | 1000+ nodes | 1000+ nodes |

## Limitations

Current limitations (educational implementation):

1. **No persistent storage**: Data lost on cluster shutdown
2. **Limited security**: No authentication or encryption
3. **Simple scheduler**: FIFO only, no advanced scheduling
4. **Local shuffle**: Not optimized for large-scale shuffles
5. **No SQL support**: Only programmatic API
6. **Single master**: No high availability

## Future Enhancements

Potential improvements:

1. **SQL Layer**: Add DataFrame API and SQL support
2. **Streaming**: Real-time stream processing
3. **ML Library**: Distributed machine learning
4. **Graph Processing**: GraphX-like capabilities
5. **Advanced Scheduler**: Fair scheduler, capacity scheduler
6. **State Management**: Persistent cluster state
7. **Security**: Authentication, authorization, encryption
8. **Optimization**: Cost-based optimizer, adaptive execution
