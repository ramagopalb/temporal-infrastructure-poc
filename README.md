# Temporal Infrastructure POC

A production-grade infrastructure reference implementation for running a high-availability [Temporal](https://temporal.io/) workflow orchestration cluster on Kubernetes (AWS EKS / GCP GKE), with automated Cloud Data Store management, Terraform/Pulumi IaC, and full-stack observability.

## Overview

This POC demonstrates Staff-level infrastructure engineering for Temporal Technologies' Cloud Data Store team:

- **High-availability Temporal cluster** on multi-AZ Kubernetes (EKS/GKE)
- **Custom Kubernetes Operator** (Go) for automated Temporal worker scaling and CassandraDB node management
- **Cloud Data Store** — CassandraDB ring management with compaction scheduling, replica rebalancing, and S3 tiered cold storage
- **Terraform IaC** — modular, DRY infrastructure for AWS EKS + supporting resources
- **Pulumi stack** — GCP GKE equivalent with TypeScript for multi-cloud flexibility
- **Observability** — Prometheus + Grafana + OpenTelemetry with Temporal-specific SLO dashboards
- **80+ pytest test suite** covering all infrastructure components

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    Temporal Cloud Data Store                      │
│                                                                   │
│  ┌──────────────────┐    ┌────────────────────────────────────┐  │
│  │  Temporal Server │    │      CassandraDB Ring              │  │
│  │  ┌────────────┐  │    │  ┌─────────┐ ┌─────────┐         │  │
│  │  │  Frontend  │  │    │  │  Node 1 │ │  Node 2 │         │  │
│  │  │  History   │──┼────┼─►│  AZ-a   │ │  AZ-b   │ ...    │  │
│  │  │  Matching  │  │    │  └─────────┘ └─────────┘         │  │
│  │  │  Worker    │  │    │         S3 Cold Tier               │  │
│  │  └────────────┘  │    └────────────────────────────────────┘  │
│  └──────────────────┘                                             │
│                                                                   │
│  ┌──────────────────────────────────────────────────────────────┐ │
│  │              Kubernetes Operator (Go)                         │ │
│  │  • CassandraDB node replacement & rebalancing                │ │
│  │  • Temporal worker autoscaling (queue-depth driven)          │ │
│  │  • Compaction scheduling & S3 cold tier migration            │ │
│  │  • Health-check driven automated recovery                    │ │
│  └──────────────────────────────────────────────────────────────┘ │
│                                                                   │
│  ┌─────────────────────┐  ┌───────────────────────────────────┐  │
│  │  Terraform (AWS)    │  │  Observability Stack              │  │
│  │  • EKS cluster      │  │  • Prometheus (metrics)           │  │
│  │  • VPC + subnets    │  │  • Grafana (dashboards)           │  │
│  │  • RDS PostgreSQL   │  │  • OpenTelemetry (traces)         │  │
│  │  • S3 cold storage  │  │  • SLO burn-rate alerting         │  │
│  └─────────────────────┘  └───────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
```

---

## Repository Structure

```
temporal-infrastructure-poc/
├── README.md
├── operator/                    # Go Kubernetes Operator
│   ├── main.go
│   ├── controller/
│   │   ├── temporal_cluster_controller.go
│   │   └── cassandra_node_controller.go
│   └── api/
│       └── v1alpha1/
│           └── types.go
├── terraform/                   # AWS IaC (Terraform)
│   ├── modules/
│   │   ├── eks/
│   │   │   ├── main.tf
│   │   │   ├── variables.tf
│   │   │   └── outputs.tf
│   │   ├── cassandra/
│   │   │   ├── main.tf
│   │   │   ├── variables.tf
│   │   │   └── outputs.tf
│   │   └── observability/
│   │       ├── main.tf
│   │       └── variables.tf
│   └── environments/
│       ├── prod/
│       │   └── main.tf
│       └── staging/
│           └── main.tf
├── observability/               # Monitoring & alerting
│   ├── prometheus/
│   │   └── temporal-rules.yaml
│   ├── grafana/
│   │   └── dashboards/
│   │       └── temporal-cds-dashboard.json
│   └── otel/
│       └── collector-config.yaml
└── tests/                       # pytest test suite (80+ tests)
    ├── conftest.py
    ├── test_operator.py
    ├── test_terraform_modules.py
    ├── test_cassandra_manager.py
    └── test_observability.py
```

---

## Key Technical Features

### 1. Kubernetes Operator (Go)
- Watches `TemporalCluster` and `CassandraRing` custom resources
- Automated CassandraDB node replacement on failure (detected via health-check)
- Queue-depth driven Temporal worker pod autoscaling
- Compaction scheduling to minimize I/O impact during peak hours
- S3 cold tier migration for workflow history older than 30 days

### 2. Cloud Data Store Management
- CassandraDB 3-node ring per AZ (9 nodes total across 3 AZs)
- Replication factor: 3 with LOCAL_QUORUM consistency for low-latency reads
- Automated daily snapshots to S3 with 90-day retention
- Cross-AZ replica rebalancing triggered on node add/remove events

### 3. Terraform Infrastructure (AWS)
- EKS 1.29 cluster with dedicated node groups per workload type
- VPC with private subnets across 3 AZs, NAT gateways, and VPC endpoints
- RDS PostgreSQL for Temporal visibility store
- S3 bucket with lifecycle policies for CassandraDB cold tier
- IAM roles with IRSA (IAM Roles for Service Accounts)

### 4. Observability
- Prometheus scraping Temporal server metrics and CassandraDB JMX metrics
- Grafana dashboards: workflow throughput, persistence latency SLOs, COGS per namespace
- OpenTelemetry collector with trace sampling for distributed workflow execution
- SLO burn-rate alerts: workflow completion P99 latency > 2s triggers PagerDuty

---

## Prerequisites

- Python 3.9+ (for tests)
- Go 1.21+ (for operator)
- Terraform 1.5+
- kubectl + helm
- AWS CLI configured (for integration tests)
- `pytest`, `boto3`, `kubernetes`, `pyyaml` (see `requirements.txt`)

---

## Running Tests

```bash
# Install dependencies
pip install -r requirements.txt

# Run all tests
pytest tests/ -v

# Run with coverage
pytest tests/ -v --cov=. --cov-report=html

# Run specific test module
pytest tests/test_operator.py -v
pytest tests/test_cassandra_manager.py -v
```

---

## Infrastructure Deployment

```bash
# Deploy AWS EKS + supporting resources
cd terraform/environments/prod
terraform init
terraform plan -out=tfplan
terraform apply tfplan

# Deploy operator
kubectl apply -f operator/deploy/crds/
kubectl apply -f operator/deploy/

# Deploy observability stack
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm upgrade --install kube-prometheus-stack prometheus-community/kube-prometheus-stack \
  -f observability/prometheus/values.yaml
kubectl apply -f observability/grafana/dashboards/
```

---

## Demo: Cassandra Node Failure Recovery

```bash
# Simulate a Cassandra node failure
kubectl delete pod cassandra-ring-node-2 -n temporal

# Watch operator auto-recover
kubectl get events -n temporal -w

# Verify ring rebalanced
kubectl get cassandrarings -n temporal
```

---

## Author

Ram Gopal Reddy Basireddy
- GitHub: [ramagopalb](https://github.com/ramagopalb)
- LinkedIn: [ram-ba-29b110261](https://www.linkedin.com/in/ram-ba-29b110261/)
