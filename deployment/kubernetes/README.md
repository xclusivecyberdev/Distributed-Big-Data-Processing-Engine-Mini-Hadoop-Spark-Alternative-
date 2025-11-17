# Kubernetes Deployment for PyFlow

This directory contains Kubernetes manifests for deploying PyFlow on a Kubernetes cluster.

## Prerequisites

- Kubernetes cluster (v1.20+)
- kubectl configured
- Docker images built and available

## Quick Start

### 1. Build and Push Images

```bash
# Build images
cd ../..
docker build -f deployment/docker/Dockerfile.master -t pyflow-master:latest .
docker build -f deployment/docker/Dockerfile.worker -t pyflow-worker:latest .

# Tag for your registry (optional)
docker tag pyflow-master:latest your-registry/pyflow-master:latest
docker tag pyflow-worker:latest your-registry/pyflow-worker:latest

# Push to registry (optional, for remote clusters)
docker push your-registry/pyflow-master:latest
docker push your-registry/pyflow-worker:latest
```

### 2. Deploy to Kubernetes

```bash
cd deployment/kubernetes

# Create namespace (optional)
kubectl create namespace pyflow

# Deploy master node
kubectl apply -f master-deployment.yaml

# Deploy worker nodes
kubectl apply -f worker-deployment.yaml

# Deploy dashboard
kubectl apply -f dashboard-deployment.yaml
```

### 3. Verify Deployment

```bash
# Check pods
kubectl get pods -l app=pyflow

# Check services
kubectl get services -l app=pyflow

# Check logs
kubectl logs -f deployment/pyflow-master
kubectl logs -f deployment/pyflow-worker
```

## Scaling

### Scale Workers

```bash
# Scale to 5 workers
kubectl scale deployment pyflow-worker --replicas=5

# Auto-scale based on CPU
kubectl autoscale deployment pyflow-worker \
  --min=2 --max=10 --cpu-percent=80
```

## Accessing the Cluster

### Using Port Forward

```bash
# Master API
kubectl port-forward service/pyflow-master-service 5000:5000

# Dashboard
kubectl port-forward service/pyflow-dashboard-service 8080:8080
```

Then access:
- Master API: http://localhost:5000
- Dashboard: http://localhost:8080

### Using LoadBalancer

If your cluster supports LoadBalancer services:

```bash
# Get external IPs
kubectl get services

# Access using external IP
# Master: http://<EXTERNAL-IP>:5000
# Dashboard: http://<EXTERNAL-IP>:8080
```

## Configuration

### Resource Limits

Edit deployments to adjust resources:

```yaml
resources:
  requests:
    memory: "2Gi"
    cpu: "1000m"
  limits:
    memory: "4Gi"
    cpu: "4000m"
```

### Environment Variables

Master:
- `PYFLOW_MASTER_HOST`: Host to bind (default: 0.0.0.0)
- `PYFLOW_MASTER_PORT`: API port (default: 5000)

Worker:
- `MASTER_URL`: Master service URL
- `PYFLOW_WORKER_CORES`: CPU cores
- `PYFLOW_WORKER_MEMORY`: Memory allocation

## Persistent Storage

Create a PersistentVolumeClaim for data storage:

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: pyflow-data
spec:
  accessModes:
    - ReadWriteOnce
  resources:
    requests:
      storage: 10Gi
```

Mount in deployment:

```yaml
volumes:
- name: data
  persistentVolumeClaim:
    claimName: pyflow-data

volumeMounts:
- name: data
  mountPath: /data
```

## Monitoring

### Using Prometheus

Add Prometheus annotations:

```yaml
metadata:
  annotations:
    prometheus.io/scrape: "true"
    prometheus.io/port: "5000"
    prometheus.io/path: "/metrics"
```

### Health Checks

All pods have liveness and readiness probes configured:

```yaml
livenessProbe:
  httpGet:
    path: /health
    port: 5000
  initialDelaySeconds: 30
  periodSeconds: 10
```

## Security

### Network Policies

Create network policies to restrict traffic:

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: pyflow-network-policy
spec:
  podSelector:
    matchLabels:
      app: pyflow
  policyTypes:
  - Ingress
  - Egress
  ingress:
  - from:
    - podSelector:
        matchLabels:
          app: pyflow
```

### RBAC

Create ServiceAccount and RBAC policies:

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: pyflow-sa
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: pyflow-role
rules:
- apiGroups: [""]
  resources: ["pods", "services"]
  verbs: ["get", "list", "watch"]
```

## Cleanup

```bash
# Delete all PyFlow resources
kubectl delete -f .

# Or delete by label
kubectl delete all -l app=pyflow

# Delete namespace (if created)
kubectl delete namespace pyflow
```

## Production Considerations

1. **High Availability**: Run multiple master replicas with leader election
2. **Storage**: Use distributed storage (Ceph, GlusterFS)
3. **Monitoring**: Integrate with Prometheus, Grafana
4. **Logging**: Use Fluentd/Fluent Bit with ELK or Loki
5. **Security**: Enable TLS, authentication, RBAC
6. **Backup**: Implement etcd backup strategies
7. **Auto-scaling**: Configure HPA based on metrics
