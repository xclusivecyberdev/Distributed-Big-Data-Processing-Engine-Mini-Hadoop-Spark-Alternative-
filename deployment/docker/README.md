# Docker Deployment for PyFlow

This directory contains Docker configurations for deploying PyFlow in a containerized environment.

## Quick Start

### Using Docker Compose (Recommended)

1. **Start the entire cluster**:
   ```bash
   docker-compose up -d
   ```

   This will start:
   - 1 Master node on port 5000
   - 3 Worker nodes on ports 5001, 5002, 5003
   - 1 Dashboard on port 8080

2. **Scale workers**:
   ```bash
   docker-compose up -d --scale worker=5
   ```

3. **View logs**:
   ```bash
   docker-compose logs -f
   ```

4. **Stop the cluster**:
   ```bash
   docker-compose down
   ```

### Using Docker Commands

1. **Build images**:
   ```bash
   # Build master image
   docker build -f Dockerfile.master -t pyflow-master:latest ../..

   # Build worker image
   docker build -f Dockerfile.worker -t pyflow-worker:latest ../..
   ```

2. **Create network**:
   ```bash
   docker network create pyflow-network
   ```

3. **Run master node**:
   ```bash
   docker run -d \
     --name pyflow-master \
     --network pyflow-network \
     -p 5000:5000 \
     pyflow-master:latest
   ```

4. **Run worker nodes**:
   ```bash
   # Worker 1
   docker run -d \
     --name pyflow-worker1 \
     --network pyflow-network \
     -p 5001:5001 \
     -e MASTER_URL=http://pyflow-master:5000 \
     pyflow-worker:latest

   # Worker 2
   docker run -d \
     --name pyflow-worker2 \
     --network pyflow-network \
     -p 5002:5001 \
     -e MASTER_URL=http://pyflow-master:5000 \
     pyflow-worker:latest
   ```

5. **Run dashboard**:
   ```bash
   docker run -d \
     --name pyflow-dashboard \
     --network pyflow-network \
     -p 8080:8080 \
     pyflow-master:latest \
     python -m pyflow.monitoring.dashboard --master http://pyflow-master:5000 --port 8080
   ```

## Accessing the Cluster

- **Master API**: http://localhost:5000
- **Dashboard**: http://localhost:8080
- **Master Health**: http://localhost:5000/health
- **Worker 1**: http://localhost:5001/health
- **Worker 2**: http://localhost:5002/health
- **Worker 3**: http://localhost:5003/health

## Environment Variables

### Master Node
- `PYFLOW_MASTER_HOST`: Host to bind to (default: 0.0.0.0)
- `PYFLOW_MASTER_PORT`: Port to listen on (default: 5000)

### Worker Node
- `MASTER_URL`: URL of the master node (required)
- `PYFLOW_WORKER_CORES`: Number of CPU cores (default: auto-detect)
- `PYFLOW_WORKER_MEMORY`: Memory allocation (default: 4g)

## Resource Configuration

Adjust resources in `docker-compose.yml`:

```yaml
services:
  worker1:
    deploy:
      resources:
        limits:
          cpus: '4'
          memory: 4G
        reservations:
          cpus: '2'
          memory: 2G
```

## Persistent Storage

To persist data, add volumes:

```yaml
services:
  master:
    volumes:
      - pyflow-data:/data
      - pyflow-logs:/var/log/pyflow

volumes:
  pyflow-data:
  pyflow-logs:
```

## Production Considerations

1. **Security**: Add authentication and TLS
2. **Monitoring**: Integrate with Prometheus/Grafana
3. **Logging**: Use centralized logging (ELK, Loki)
4. **Scaling**: Use orchestration (Kubernetes, Docker Swarm)
5. **Backup**: Implement data backup strategies
