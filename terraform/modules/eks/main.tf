/**
 * # EKS Module — Temporal Cloud Data Store
 *
 * Provisions an AWS EKS cluster optimised for running Temporal server and CassandraDB,
 * with dedicated node groups per workload type to isolate noisy-neighbour effects:
 *
 *   - temporal-system:     Temporal frontend, history, matching services
 *   - cassandra-data:      CassandraDB nodes (storage-optimised, EBS-backed)
 *   - temporal-workers:    Temporal workflow workers (burstable, spot-friendly)
 *   - monitoring:          Prometheus, Grafana, OTEL collector
 *
 * Network topology:
 *   - Private subnets only for all pods (no public IPs)
 *   - VPC endpoints for S3, ECR, EC2, EKS (reduce NAT gateway egress COGS)
 *   - Calico CNI for NetworkPolicy enforcement (namespace isolation)
 */

terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "~> 2.25"
    }
  }
  required_version = ">= 1.5"
}

locals {
  cluster_name = "${var.project}-${var.environment}-eks"

  common_tags = merge(var.tags, {
    Project     = var.project
    Environment = var.environment
    ManagedBy   = "terraform"
    Component   = "eks"
  })

  # Node group configurations indexed by purpose
  node_groups = {
    temporal_system = {
      name           = "temporal-system"
      instance_types = var.temporal_instance_types
      min_size       = 2
      max_size       = 6
      desired_size   = var.temporal_desired_nodes
      capacity_type  = "ON_DEMAND"
      labels = {
        "temporal.io/workload" = "system"
      }
      taints = [{
        key    = "temporal.io/workload"
        value  = "system"
        effect = "NO_SCHEDULE"
      }]
    }

    cassandra_data = {
      name           = "cassandra-data"
      instance_types = var.cassandra_instance_types
      min_size       = var.cassandra_min_nodes
      max_size       = var.cassandra_max_nodes
      desired_size   = var.cassandra_desired_nodes
      capacity_type  = "ON_DEMAND"
      labels = {
        "temporal.io/workload" = "cassandra"
      }
      taints = [{
        key    = "temporal.io/workload"
        value  = "cassandra"
        effect = "NO_SCHEDULE"
      }]
    }

    temporal_workers = {
      name           = "temporal-workers"
      instance_types = var.worker_instance_types
      min_size       = 1
      max_size       = var.worker_max_nodes
      desired_size   = var.worker_desired_nodes
      capacity_type  = "SPOT"
      labels = {
        "temporal.io/workload" = "worker"
      }
      taints = []
    }

    monitoring = {
      name           = "monitoring"
      instance_types = ["t3.large"]
      min_size       = 1
      max_size       = 3
      desired_size   = 1
      capacity_type  = "ON_DEMAND"
      labels = {
        "temporal.io/workload" = "monitoring"
      }
      taints = []
    }
  }
}

# ─── EKS Control Plane ────────────────────────────────────────────────────────

resource "aws_eks_cluster" "main" {
  name     = local.cluster_name
  role_arn = aws_iam_role.eks_cluster.arn
  version  = var.kubernetes_version

  vpc_config {
    subnet_ids              = var.private_subnet_ids
    endpoint_private_access = true
    endpoint_public_access  = var.enable_public_endpoint
    public_access_cidrs     = var.enable_public_endpoint ? var.public_access_cidrs : []
    security_group_ids      = [aws_security_group.eks_cluster.id]
  }

  encryption_config {
    provider {
      key_arn = aws_kms_key.eks.arn
    }
    resources = ["secrets"]
  }

  enabled_cluster_log_types = ["api", "audit", "authenticator", "controllerManager", "scheduler"]

  tags = local.common_tags

  depends_on = [
    aws_iam_role_policy_attachment.eks_cluster_policy,
    aws_cloudwatch_log_group.eks,
  ]
}

# ─── EKS Node Groups ──────────────────────────────────────────────────────────

resource "aws_eks_node_group" "main" {
  for_each = local.node_groups

  cluster_name    = aws_eks_cluster.main.name
  node_group_name = "${local.cluster_name}-${each.value.name}"
  node_role_arn   = aws_iam_role.eks_node.arn
  subnet_ids      = var.private_subnet_ids
  instance_types  = each.value.instance_types
  capacity_type   = each.value.capacity_type

  scaling_config {
    min_size     = each.value.min_size
    max_size     = each.value.max_size
    desired_size = each.value.desired_size
  }

  update_config {
    max_unavailable_percentage = 25
  }

  labels = each.value.labels

  dynamic "taint" {
    for_each = each.value.taints
    content {
      key    = taint.value.key
      value  = taint.value.value
      effect = taint.value.effect
    }
  }

  launch_template {
    id      = aws_launch_template.node_group[each.key].id
    version = aws_launch_template.node_group[each.key].latest_version
  }

  tags = merge(local.common_tags, {
    "NodeGroup" = each.value.name
  })

  depends_on = [
    aws_iam_role_policy_attachment.eks_node_policy,
    aws_iam_role_policy_attachment.eks_cni_policy,
    aws_iam_role_policy_attachment.eks_ecr_policy,
  ]

  lifecycle {
    ignore_changes = [scaling_config[0].desired_size]
  }
}

# ─── Launch Templates (user-data for node bootstrap) ──────────────────────────

resource "aws_launch_template" "node_group" {
  for_each = local.node_groups

  name_prefix = "${local.cluster_name}-${each.value.name}-"

  block_device_mappings {
    device_name = "/dev/xvda"
    ebs {
      volume_size           = each.key == "cassandra_data" ? 500 : 50
      volume_type           = "gp3"
      iops                  = each.key == "cassandra_data" ? 16000 : 3000
      throughput            = each.key == "cassandra_data" ? 1000 : 125
      delete_on_termination = true
      encrypted             = true
      kms_key_id            = aws_kms_key.eks.arn
    }
  }

  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"  # IMDSv2
    http_put_response_hop_limit = 1
  }

  monitoring {
    enabled = true
  }

  tag_specifications {
    resource_type = "instance"
    tags = merge(local.common_tags, {
      "NodeGroup" = each.value.name
    })
  }

  tags = local.common_tags
}

# ─── IAM Roles ────────────────────────────────────────────────────────────────

resource "aws_iam_role" "eks_cluster" {
  name = "${local.cluster_name}-cluster-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action = "sts:AssumeRole"
      Effect = "Allow"
      Principal = {
        Service = "eks.amazonaws.com"
      }
    }]
  })

  tags = local.common_tags
}

resource "aws_iam_role_policy_attachment" "eks_cluster_policy" {
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKSClusterPolicy"
  role       = aws_iam_role.eks_cluster.name
}

resource "aws_iam_role" "eks_node" {
  name = "${local.cluster_name}-node-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action = "sts:AssumeRole"
      Effect = "Allow"
      Principal = {
        Service = "ec2.amazonaws.com"
      }
    }]
  })

  tags = local.common_tags
}

resource "aws_iam_role_policy_attachment" "eks_node_policy" {
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKSWorkerNodePolicy"
  role       = aws_iam_role.eks_node.name
}

resource "aws_iam_role_policy_attachment" "eks_cni_policy" {
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKS_CNI_Policy"
  role       = aws_iam_role.eks_node.name
}

resource "aws_iam_role_policy_attachment" "eks_ecr_policy" {
  policy_arn = "arn:aws:iam::aws:policy/AmazonEC2ContainerRegistryReadOnly"
  role       = aws_iam_role.eks_node.name
}

# IRSA for Temporal operator (access to S3 cold tier bucket)
resource "aws_iam_role" "temporal_operator" {
  name = "${local.cluster_name}-temporal-operator"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = {
        Federated = aws_iam_openid_connect_provider.eks.arn
      }
      Action = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = {
          "${replace(aws_iam_openid_connect_provider.eks.url, "https://", "")}:sub" = "system:serviceaccount:temporal:temporal-operator"
          "${replace(aws_iam_openid_connect_provider.eks.url, "https://", "")}:aud" = "sts.amazonaws.com"
        }
      }
    }]
  })

  tags = local.common_tags
}

resource "aws_iam_role_policy" "temporal_operator_s3" {
  name = "temporal-operator-s3"
  role = aws_iam_role.temporal_operator.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:PutObject",
          "s3:GetObject",
          "s3:DeleteObject",
          "s3:ListBucket",
        ]
        Resource = [
          "arn:aws:s3:::${var.cold_tier_s3_bucket}",
          "arn:aws:s3:::${var.cold_tier_s3_bucket}/*",
        ]
      }
    ]
  })
}

# ─── OIDC Provider for IRSA ───────────────────────────────────────────────────

data "tls_certificate" "eks" {
  url = aws_eks_cluster.main.identity[0].oidc[0].issuer
}

resource "aws_iam_openid_connect_provider" "eks" {
  client_id_list  = ["sts.amazonaws.com"]
  thumbprint_list = [data.tls_certificate.eks.certificates[0].sha1_fingerprint]
  url             = aws_eks_cluster.main.identity[0].oidc[0].issuer

  tags = local.common_tags
}

# ─── KMS Key for secrets encryption ───────────────────────────────────────────

resource "aws_kms_key" "eks" {
  description             = "EKS cluster secrets encryption key for ${local.cluster_name}"
  deletion_window_in_days = 7
  enable_key_rotation     = true

  tags = local.common_tags
}

resource "aws_kms_alias" "eks" {
  name          = "alias/${local.cluster_name}"
  target_key_id = aws_kms_key.eks.key_id
}

# ─── Security Groups ──────────────────────────────────────────────────────────

resource "aws_security_group" "eks_cluster" {
  name_prefix = "${local.cluster_name}-cluster-"
  vpc_id      = var.vpc_id
  description = "EKS cluster control plane security group"

  tags = merge(local.common_tags, { Name = "${local.cluster_name}-cluster" })

  lifecycle {
    create_before_destroy = true
  }
}

# ─── CloudWatch Log Group ─────────────────────────────────────────────────────

resource "aws_cloudwatch_log_group" "eks" {
  name              = "/aws/eks/${local.cluster_name}/cluster"
  retention_in_days = 30
  kms_key_id        = aws_kms_key.eks.arn

  tags = local.common_tags
}
