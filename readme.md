# Kubernetes Pod Eviction Watcher

Go app which monitors for Kubernetes pod eviction events and pushes custom metrics to AWS CloudWatch, although it could be extended to support other types of events.
This can be useful to correlate against HTTP response codes or latency to ensure eviction events are not causing availability or performance issues.
The app is designed to run either in-cluster or locally.
It can be optionally configured to filter events by pod name, but defaults to all pods.

## Features

- Watches for Kubernetes pod `Killing` events (evictions) and writes a Cloudwatch custom metric for each.
- Optionally filters by pod name substrings, but defaults to all pods.
- Supports configurable log levels.
- Leader election for high availability in multi-replica deployments.
- Graceful shutdown on SIGTERM/SIGINT.
- Health endpoint for K8s health probes (/healthz port 8080).

## Configuration

The service is configured via environment variables:

| Variable                  | Description                                                | Default             |
|---------------------------|------------------------------------------------------------|---------------------|
| `NAMESPACE`               | Namespace the app is running in. Used for leader elections | (required)          |
| `TARGET_PODS`             | Comma-separated list of pod name substrings to filter on   | (all pods)          |
| `TARGET_METRIC_NAME`      | Name of the CloudWatch metric to push                      | Evictions           |
| `TARGET_METRIC_NAMESPACE` | Name of the namespace to push the Cloudwatch metric to     | K8s                 |
| `LOG_LEVEL`               | Log level (`DEBUG`, `INFO`, `WARN`, `ERROR`)               | INFO                |
| `KUBE_CONTEXT`            | Kubeconfig context name (for local development)            | (in-cluster config) |

## Usage

1. **AWS Credentials**

   The service uses the default AWS SDK credential provider chain. Ensure your AWS principle is configured with `cloudwatch:PutMetricData` permissions.

2. **K8s RBAC** 

    The K8s identity requires the `list` and `watch` RBAC permissions for `events` at the cluster level.

3. **Build and Run**

   ```sh
   go run main.go
   ```