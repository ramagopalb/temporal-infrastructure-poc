"""
Pytest configuration and shared fixtures for the Temporal Infrastructure POC test suite.

Fixtures are organized into layers:
  - Unit fixtures: pure Python objects, no I/O
  - Integration fixtures: require mock/stub services
  - Kubernetes fixtures: fake k8s client for controller logic
"""
import pytest
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch


# ──────────────────────────────────────────────────────────────────────────────
# Shared data fixtures
# ──────────────────────────────────────────────────────────────────────────────

@pytest.fixture
def temporal_cluster_spec():
    """Minimal valid TemporalCluster spec dictionary."""
    return {
        "version": "1.24.0",
        "persistenceStore": "cassandra",
        "frontendReplicas": 2,
        "historyReplicas": 3,
        "matchingReplicas": 2,
        "workerQueues": [
            {"name": "default", "minReplicas": 2, "maxReplicas": 20, "scaleUpThreshold": 100},
            {"name": "critical", "minReplicas": 3, "maxReplicas": 50, "scaleUpThreshold": 50},
        ],
        "namespaces": [
            {"name": "production", "retentionDays": 30},
            {"name": "staging", "retentionDays": 7},
        ],
        "observability": {
            "prometheusEnabled": True,
            "tracingEnabled": True,
            "otelCollectorEndpoint": "http://otel-collector:4317",
        },
    }


@pytest.fixture
def cassandra_ring_spec():
    """Minimal valid CassandraRing spec dictionary."""
    return {
        "nodesPerAZ": 3,
        "availabilityZones": ["us-east-1a", "us-east-1b", "us-east-1c"],
        "replicationFactor": 3,
        "consistencyLevel": "LOCAL_QUORUM",
        "storageClass": "gp3",
        "storageSizeGi": 500,
        "image": "cassandra:4.1",
        "coldTier": {
            "enabled": True,
            "s3Bucket": "temporal-cold-tier-test",
            "ageDays": 30,
            "retentionDays": 365,
        },
        "compaction": {
            "windowStartHour": 2,
            "windowEndHour": 6,
            "strategy": "TWCS",
        },
    }


@pytest.fixture
def mock_k8s_pod_running():
    """A mock Kubernetes Pod object in Running/Ready state."""
    pod = MagicMock()
    pod.metadata.name = "cassandra-ring-node-0"
    pod.metadata.namespace = "temporal"
    pod.metadata.labels = {
        "app.kubernetes.io/component": "cassandra",
        "app.kubernetes.io/instance": "temporal-cassandra",
        "topology.kubernetes.io/zone": "us-east-1a",
    }
    pod.status.phase = "Running"
    pod.status.start_time = datetime(2025, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    container_status = MagicMock()
    container_status.ready = True
    container_status.name = "cassandra"
    pod.status.container_statuses = [container_status]
    return pod


@pytest.fixture
def mock_k8s_pod_failing():
    """A mock Kubernetes Pod object in a failed/not-ready state."""
    pod = MagicMock()
    pod.metadata.name = "cassandra-ring-node-2"
    pod.metadata.namespace = "temporal"
    pod.metadata.labels = {
        "app.kubernetes.io/component": "cassandra",
        "app.kubernetes.io/instance": "temporal-cassandra",
        "topology.kubernetes.io/zone": "us-east-1c",
    }
    pod.status.phase = "Running"
    pod.status.start_time = datetime(2024, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    container_status = MagicMock()
    container_status.ready = False
    container_status.name = "cassandra"
    pod.status.container_statuses = [container_status]
    return pod


@pytest.fixture
def terraform_eks_vars():
    """Valid variable set for the EKS Terraform module."""
    return {
        "project": "temporal-poc",
        "environment": "staging",
        "vpc_id": "vpc-0123456789abcdef0",
        "private_subnet_ids": [
            "subnet-0abc1234",
            "subnet-0def5678",
            "subnet-0ghi9012",
        ],
        "kubernetes_version": "1.29",
        "enable_public_endpoint": False,
        "cassandra_desired_nodes": 9,
        "cassandra_min_nodes": 3,
        "cassandra_max_nodes": 12,
        "worker_max_nodes": 50,
        "cold_tier_s3_bucket": "temporal-cold-tier-test",
        "tags": {
            "Owner": "platform-team",
            "CostCenter": "temporal-cds",
        },
    }


@pytest.fixture
def node_status_healthy():
    """A healthy CassandraDB NodeStatus dict."""
    return {
        "pod_name": "cassandra-0",
        "host_id": "550e8400-e29b-41d4-a716-446655440000",
        "state": "UN",
        "load": "1.2 GiB",
        "tokens": 256,
        "owns": 33.3,
        "datacenter": "dc1",
        "rack": "rack1",
    }


@pytest.fixture
def node_status_down():
    """A down CassandraDB NodeStatus dict."""
    return {
        "pod_name": "cassandra-2",
        "host_id": "550e8400-e29b-41d4-a716-446655440002",
        "state": "DN",
        "load": "0 B",
        "tokens": 256,
        "owns": 33.3,
        "datacenter": "dc1",
        "rack": "rack3",
    }


@pytest.fixture
def ring_health_healthy():
    """A fully healthy RingHealth dict (all nodes up)."""
    return {
        "total_nodes": 9,
        "up_nodes": 9,
        "down_nodes": 0,
        "under_replicated": False,
    }


@pytest.fixture
def ring_health_degraded():
    """A degraded RingHealth dict (nodes down but not under-replicated)."""
    return {
        "total_nodes": 9,
        "up_nodes": 7,
        "down_nodes": 2,
        "under_replicated": False,
    }


@pytest.fixture
def ring_health_critical():
    """A critical RingHealth dict (under-replicated — down nodes < RF)."""
    return {
        "total_nodes": 9,
        "up_nodes": 2,
        "down_nodes": 7,
        "under_replicated": True,
    }


@pytest.fixture
def queue_metrics_normal():
    """Queue metrics within normal operating range."""
    return [
        {"queue_name": "default", "tasks_waiting": 50, "poller_count": 5, "p99_latency_ms": 120.0},
        {"queue_name": "critical", "tasks_waiting": 30, "poller_count": 3, "p99_latency_ms": 80.0},
    ]


@pytest.fixture
def queue_metrics_high_load():
    """Queue metrics indicating high load requiring scale-up."""
    return [
        {"queue_name": "default", "tasks_waiting": 500, "poller_count": 10, "p99_latency_ms": 890.0},
        {"queue_name": "critical", "tasks_waiting": 1200, "poller_count": 15, "p99_latency_ms": 1800.0},
    ]


@pytest.fixture
def queue_metrics_idle():
    """Queue metrics indicating idle state requiring scale-down."""
    return [
        {"queue_name": "default", "tasks_waiting": 5, "poller_count": 10, "p99_latency_ms": 30.0},
        {"queue_name": "critical", "tasks_waiting": 2, "poller_count": 8, "p99_latency_ms": 15.0},
    ]


@pytest.fixture
def prometheus_config():
    """Sample Prometheus scrape config for Temporal metrics."""
    return {
        "global": {"scrape_interval": "15s", "evaluation_interval": "15s"},
        "scrape_configs": [
            {
                "job_name": "temporal-frontend",
                "kubernetes_sd_configs": [{"role": "pod"}],
                "relabel_configs": [
                    {
                        "source_labels": ["__meta_kubernetes_pod_label_app_kubernetes_io_component"],
                        "regex": "frontend",
                        "action": "keep",
                    }
                ],
            }
        ],
    }


@pytest.fixture
def otel_collector_config():
    """Sample OpenTelemetry collector configuration."""
    return {
        "receivers": {
            "otlp": {
                "protocols": {
                    "grpc": {"endpoint": "0.0.0.0:4317"},
                    "http": {"endpoint": "0.0.0.0:4318"},
                }
            }
        },
        "processors": {
            "batch": {"timeout": "10s"},
            "resource": {
                "attributes": [
                    {"key": "service.name", "action": "upsert", "value": "temporal"},
                ]
            },
        },
        "exporters": {
            "prometheus": {"endpoint": "0.0.0.0:8889"},
        },
        "service": {
            "pipelines": {
                "traces": {
                    "receivers": ["otlp"],
                    "processors": ["batch", "resource"],
                    "exporters": [],
                },
                "metrics": {
                    "receivers": ["otlp"],
                    "processors": ["batch"],
                    "exporters": ["prometheus"],
                },
            }
        },
    }
