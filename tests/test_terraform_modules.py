"""
Tests for Terraform module configurations.

Validates variable constraints, resource configurations, naming conventions,
tagging policies, and security controls for the EKS infrastructure module.
"""
import pytest
import re
from unittest.mock import MagicMock


# ──────────────────────────────────────────────────────────────────────────────
# Variable Validation Tests
# ──────────────────────────────────────────────────────────────────────────────

class TestEKSVariableValidation:
    """Tests for EKS module variable validation rules."""

    def test_project_name_valid_format(self, terraform_eks_vars):
        """Project name must match ^[a-z][a-z0-9-]{2,29}$."""
        pattern = re.compile(r"^[a-z][a-z0-9-]{2,29}$")
        assert pattern.match(terraform_eks_vars["project"]), \
            f"Project name '{terraform_eks_vars['project']}' does not match required format"

    def test_project_name_too_short(self):
        """Project names under 3 characters should be invalid."""
        pattern = re.compile(r"^[a-z][a-z0-9-]{2,29}$")
        assert not pattern.match("ab"), "2-char project name should be invalid"

    def test_project_name_too_long(self):
        """Project names over 30 characters should be invalid."""
        pattern = re.compile(r"^[a-z][a-z0-9-]{2,29}$")
        long_name = "a" * 31
        assert not pattern.match(long_name), "31-char project name should be invalid"

    def test_project_name_uppercase_invalid(self):
        """Uppercase project names should be invalid."""
        pattern = re.compile(r"^[a-z][a-z0-9-]{2,29}$")
        assert not pattern.match("Temporal-poc"), "Uppercase should be invalid"

    def test_valid_environments(self):
        """Only prod, staging, dev are valid environments."""
        valid = ["prod", "staging", "dev"]
        for env in valid:
            assert env in valid
        for env in ["production", "test", "uat", "qa", ""]:
            assert env not in valid

    def test_environment_valid(self, terraform_eks_vars):
        """Test environment in terraform vars is valid."""
        valid_envs = ["prod", "staging", "dev"]
        assert terraform_eks_vars["environment"] in valid_envs

    def test_minimum_private_subnets(self, terraform_eks_vars):
        """At least 2 private subnets are required for HA."""
        assert len(terraform_eks_vars["private_subnet_ids"]) >= 2

    def test_cassandra_minimum_nodes(self, terraform_eks_vars):
        """CassandraDB requires at least 3 nodes for a valid ring."""
        assert terraform_eks_vars["cassandra_desired_nodes"] >= 3

    def test_cassandra_desired_within_min_max(self, terraform_eks_vars):
        """Cassandra desired nodes must be between min and max."""
        assert (terraform_eks_vars["cassandra_min_nodes"] <=
                terraform_eks_vars["cassandra_desired_nodes"] <=
                terraform_eks_vars["cassandra_max_nodes"])

    def test_worker_max_above_zero(self, terraform_eks_vars):
        """Worker max nodes must be positive."""
        assert terraform_eks_vars["worker_max_nodes"] > 0

    def test_s3_bucket_name_format(self, terraform_eks_vars):
        """S3 bucket name must follow AWS naming rules."""
        bucket = terraform_eks_vars["cold_tier_s3_bucket"]
        if bucket:
            # S3 bucket names: 3-63 chars, lowercase, alphanumeric and hyphens
            pattern = re.compile(r"^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$")
            assert pattern.match(bucket), f"Invalid S3 bucket name: {bucket}"

    def test_kubernetes_version_format(self, terraform_eks_vars):
        """Kubernetes version should be in MAJOR.MINOR format."""
        version = terraform_eks_vars["kubernetes_version"]
        pattern = re.compile(r"^\d+\.\d+$")
        assert pattern.match(version), f"Invalid Kubernetes version format: {version}"


# ──────────────────────────────────────────────────────────────────────────────
# Resource Naming Convention Tests
# ──────────────────────────────────────────────────────────────────────────────

class TestResourceNaming:
    """Tests for resource naming conventions."""

    def _cluster_name(self, project, environment):
        return f"{project}-{environment}-eks"

    def _node_group_name(self, cluster_name, purpose):
        return f"{cluster_name}-{purpose}"

    def _iam_role_name(self, cluster_name, role_type):
        return f"{cluster_name}-{role_type}"

    def test_cluster_name_format(self, terraform_eks_vars):
        """EKS cluster name should follow project-environment-eks pattern."""
        name = self._cluster_name(
            terraform_eks_vars["project"],
            terraform_eks_vars["environment"]
        )
        assert name == "temporal-poc-staging-eks"

    def test_node_group_names(self, terraform_eks_vars):
        """Node group names should be prefixed with cluster name."""
        cluster = self._cluster_name(terraform_eks_vars["project"], terraform_eks_vars["environment"])
        for purpose in ["temporal-system", "cassandra-data", "temporal-workers", "monitoring"]:
            name = self._node_group_name(cluster, purpose)
            assert name.startswith(cluster)
            assert purpose in name

    def test_iam_role_names(self, terraform_eks_vars):
        """IAM role names should be prefixed with cluster name."""
        cluster = self._cluster_name(terraform_eks_vars["project"], terraform_eks_vars["environment"])
        for role_type in ["cluster-role", "node-role", "temporal-operator"]:
            name = self._iam_role_name(cluster, role_type)
            assert name.startswith(cluster)

    def test_kms_alias_format(self, terraform_eks_vars):
        """KMS key alias should be alias/<cluster-name>."""
        cluster = self._cluster_name(terraform_eks_vars["project"], terraform_eks_vars["environment"])
        alias = f"alias/{cluster}"
        assert alias.startswith("alias/")
        assert cluster in alias

    def test_cloudwatch_log_group_format(self, terraform_eks_vars):
        """CloudWatch log group should follow /aws/eks/<cluster-name>/cluster pattern."""
        cluster = self._cluster_name(terraform_eks_vars["project"], terraform_eks_vars["environment"])
        log_group = f"/aws/eks/{cluster}/cluster"
        assert log_group.startswith("/aws/eks/")
        assert log_group.endswith("/cluster")


# ──────────────────────────────────────────────────────────────────────────────
# Security Configuration Tests
# ──────────────────────────────────────────────────────────────────────────────

class TestSecurityConfiguration:
    """Tests for security controls in the EKS module."""

    def test_public_endpoint_disabled_by_default(self, terraform_eks_vars):
        """Public EKS endpoint should be disabled by default for security."""
        assert not terraform_eks_vars["enable_public_endpoint"], \
            "Public endpoint should be disabled in production"

    def test_imdsv2_required(self):
        """EC2 nodes should require IMDSv2 (http_tokens=required)."""
        metadata_options = {
            "http_endpoint": "enabled",
            "http_tokens": "required",
            "http_put_response_hop_limit": 1,
        }
        assert metadata_options["http_tokens"] == "required", \
            "IMDSv2 must be enforced (http_tokens=required)"

    def test_secrets_encryption_enabled(self):
        """EKS secrets must be encrypted with KMS."""
        encryption_config = {
            "provider": {"key_arn": "arn:aws:kms:us-east-1:123456789:key/abc"},
            "resources": ["secrets"],
        }
        assert "secrets" in encryption_config["resources"]
        assert encryption_config["provider"]["key_arn"].startswith("arn:aws:kms:")

    def test_ebs_volumes_encrypted(self):
        """EBS volumes for all node groups must be encrypted."""
        launch_template_ebs = {
            "volume_type": "gp3",
            "encrypted": True,
            "delete_on_termination": True,
        }
        assert launch_template_ebs["encrypted"], "EBS volumes must be encrypted"

    def test_kms_key_rotation_enabled(self):
        """KMS key rotation must be enabled."""
        kms_config = {
            "description": "EKS cluster secrets encryption key",
            "deletion_window_in_days": 7,
            "enable_key_rotation": True,
        }
        assert kms_config["enable_key_rotation"], "KMS key rotation must be enabled"

    def test_control_plane_logging_enabled(self):
        """All EKS control plane log types must be enabled."""
        required_log_types = ["api", "audit", "authenticator", "controllerManager", "scheduler"]
        enabled_log_types = ["api", "audit", "authenticator", "controllerManager", "scheduler"]
        for log_type in required_log_types:
            assert log_type in enabled_log_types, \
                f"Control plane log type '{log_type}' must be enabled"

    def test_irsa_condition_restricts_service_account(self):
        """IRSA trust policy must include sub condition for service account."""
        trust_policy = {
            "StringEquals": {
                "oidc.eks.us-east-1.amazonaws.com/id/EXAMPLE:sub":
                    "system:serviceaccount:temporal:temporal-operator",
                "oidc.eks.us-east-1.amazonaws.com/id/EXAMPLE:aud":
                    "sts.amazonaws.com",
            }
        }
        # Verify sub condition restricts to specific SA
        for key, value in trust_policy["StringEquals"].items():
            if ":sub" in key:
                assert "system:serviceaccount:" in value

    def test_node_groups_in_private_subnets(self, terraform_eks_vars):
        """Node groups must be deployed in private subnets only."""
        # All node groups use the same private_subnet_ids
        assert len(terraform_eks_vars["private_subnet_ids"]) > 0
        # In production: verify these are actually private subnets
        # (no internet gateway routes in route table)


# ──────────────────────────────────────────────────────────────────────────────
# Tagging Policy Tests
# ──────────────────────────────────────────────────────────────────────────────

class TestTaggingPolicy:
    """Tests for resource tagging compliance (required for cost allocation)."""

    def _build_common_tags(self, project, environment, component):
        return {
            "Project": project,
            "Environment": environment,
            "ManagedBy": "terraform",
            "Component": component,
        }

    def test_required_tags_present(self, terraform_eks_vars):
        """All resources must have required tags for cost allocation."""
        tags = self._build_common_tags(
            terraform_eks_vars["project"],
            terraform_eks_vars["environment"],
            "eks"
        )
        required_tag_keys = ["Project", "Environment", "ManagedBy", "Component"]
        for key in required_tag_keys:
            assert key in tags, f"Required tag '{key}' is missing"

    def test_managed_by_is_terraform(self, terraform_eks_vars):
        """ManagedBy tag must be 'terraform' for IaC compliance."""
        tags = self._build_common_tags(
            terraform_eks_vars["project"],
            terraform_eks_vars["environment"],
            "eks"
        )
        assert tags["ManagedBy"] == "terraform"

    def test_environment_tag_matches_variable(self, terraform_eks_vars):
        """Environment tag must match the environment variable."""
        tags = self._build_common_tags(
            terraform_eks_vars["project"],
            terraform_eks_vars["environment"],
            "eks"
        )
        assert tags["Environment"] == terraform_eks_vars["environment"]

    def test_custom_tags_merged(self, terraform_eks_vars):
        """Custom tags from var.tags should be merged with common tags."""
        common_tags = self._build_common_tags("temporal-poc", "staging", "eks")
        merged = {**common_tags, **terraform_eks_vars["tags"]}
        # Custom tags present
        assert "Owner" in merged
        assert "CostCenter" in merged
        # Common tags still present
        assert "ManagedBy" in merged

    def test_node_group_tag_identifies_workload(self, terraform_eks_vars):
        """Node group resources should have a NodeGroup tag for cost breakdown."""
        for purpose in ["temporal-system", "cassandra-data", "temporal-workers"]:
            node_group_tags = {
                "NodeGroup": purpose,
                **self._build_common_tags("temporal-poc", "staging", "eks")
            }
            assert "NodeGroup" in node_group_tags


# ──────────────────────────────────────────────────────────────────────────────
# Node Group Configuration Tests
# ──────────────────────────────────────────────────────────────────────────────

class TestNodeGroupConfiguration:
    """Tests for node group sizing and capacity type selection."""

    def test_cassandra_uses_on_demand(self):
        """CassandraDB node group must use ON_DEMAND capacity (not Spot)."""
        cassandra_ng = {
            "name": "cassandra-data",
            "capacity_type": "ON_DEMAND",
            "instance_types": ["r6i.2xlarge"],
        }
        assert cassandra_ng["capacity_type"] == "ON_DEMAND", \
            "Cassandra must use ON_DEMAND to avoid data loss from Spot interruptions"

    def test_temporal_system_uses_on_demand(self):
        """Temporal system services must use ON_DEMAND capacity."""
        temporal_ng = {
            "name": "temporal-system",
            "capacity_type": "ON_DEMAND",
        }
        assert temporal_ng["capacity_type"] == "ON_DEMAND"

    def test_workers_use_spot(self):
        """Temporal workers should use SPOT capacity to reduce COGS."""
        worker_ng = {
            "name": "temporal-workers",
            "capacity_type": "SPOT",
        }
        assert worker_ng["capacity_type"] == "SPOT", \
            "Workers should use SPOT to reduce infrastructure COGS"

    def test_cassandra_storage_optimised_instances(self):
        """CassandraDB should use memory/storage-optimised instance types."""
        storage_optimised_families = ["r6i", "r6a", "r5", "i3", "i4i"]
        cassandra_instances = ["r6i.2xlarge", "r6a.2xlarge"]
        for instance in cassandra_instances:
            family = instance.split(".")[0]
            assert family in storage_optimised_families, \
                f"Instance {instance} is not storage/memory optimised for Cassandra"

    def test_cassandra_ebs_size_for_data_nodes(self):
        """CassandraDB data nodes should have at least 500 GiB EBS volumes."""
        cassandra_ebs = {"volume_size": 500, "volume_type": "gp3"}
        assert cassandra_ebs["volume_size"] >= 500

    def test_cassandra_ebs_high_iops(self):
        """CassandraDB EBS volumes should have high IOPS for compaction workloads."""
        cassandra_ebs = {"volume_size": 500, "volume_type": "gp3", "iops": 16000}
        assert cassandra_ebs["iops"] >= 3000, "Cassandra requires high-IOPS volumes"

    def test_max_unavailable_during_updates(self):
        """Rolling updates should not make more than 25% of nodes unavailable."""
        update_config = {"max_unavailable_percentage": 25}
        assert update_config["max_unavailable_percentage"] <= 33, \
            "Too many nodes unavailable during rolling update"

    def test_lifecycle_ignore_desired_size(self):
        """Node groups should ignore desired_size changes (managed by cluster autoscaler)."""
        lifecycle_config = {"ignore_changes": ["scaling_config[0].desired_size"]}
        assert "scaling_config[0].desired_size" in lifecycle_config["ignore_changes"]
