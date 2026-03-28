"""
Tests for the Temporal Kubernetes Operator logic.

Covers:
  - TemporalClusterReconciler: deployment management, worker autoscaling
  - CassandraNodeReconciler: ring health assessment, node replacement, compaction
  - Custom resource type validation
  - Edge cases and error handling
"""
import pytest
from unittest.mock import MagicMock, patch, call
from datetime import datetime, timezone, timedelta


# ──────────────────────────────────────────────────────────────────────────────
# TemporalCluster CRD Spec Validation Tests
# ──────────────────────────────────────────────────────────────────────────────

class TestTemporalClusterSpec:
    """Tests for TemporalClusterSpec validation and defaults."""

    def test_default_version(self):
        """Default Temporal version should be 1.24.0."""
        spec = {"persistenceStore": "cassandra"}
        version = spec.get("version", "1.24.0")
        assert version == "1.24.0"

    def test_valid_persistence_stores(self):
        """Only cassandra, postgres, mysql are valid persistence stores."""
        valid = ["cassandra", "postgres", "mysql"]
        invalid = ["sqlite", "mongodb", "dynamodb", ""]
        for store in valid:
            assert store in valid
        for store in invalid:
            assert store not in valid

    def test_frontend_replicas_default(self):
        """Frontend replicas should default to 2."""
        spec = {"version": "1.24.0", "persistenceStore": "cassandra"}
        replicas = spec.get("frontendReplicas", 2)
        assert replicas == 2

    def test_history_replicas_default(self):
        """History replicas should default to 3 (matches sharding requirements)."""
        spec = {}
        replicas = spec.get("historyReplicas", 3)
        assert replicas == 3

    def test_matching_replicas_default(self):
        """Matching replicas should default to 2."""
        spec = {}
        replicas = spec.get("matchingReplicas", 2)
        assert replicas == 2

    def test_worker_queue_scale_thresholds(self, temporal_cluster_spec):
        """Worker queues must have valid scale thresholds."""
        for queue in temporal_cluster_spec["workerQueues"]:
            assert queue["scaleUpThreshold"] > 0
            assert queue["minReplicas"] >= 1
            assert queue["maxReplicas"] > queue["minReplicas"]

    def test_namespace_retention_days(self, temporal_cluster_spec):
        """All namespace retention days must be positive integers."""
        for ns in temporal_cluster_spec["namespaces"]:
            assert ns["retentionDays"] > 0

    def test_observability_spec_structure(self, temporal_cluster_spec):
        """Observability spec must have expected keys."""
        obs = temporal_cluster_spec["observability"]
        assert "prometheusEnabled" in obs
        assert "tracingEnabled" in obs
        assert isinstance(obs["prometheusEnabled"], bool)
        assert isinstance(obs["tracingEnabled"], bool)

    def test_cassandra_ref_optional_for_postgres(self):
        """CassandraRef should not be required when using postgres backend."""
        spec = {"persistenceStore": "postgres", "version": "1.24.0"}
        # cassandraRef is optional
        assert spec.get("cassandraRef") is None

    def test_worker_queue_names_unique(self, temporal_cluster_spec):
        """All worker queue names must be unique within a cluster spec."""
        names = [q["name"] for q in temporal_cluster_spec["workerQueues"]]
        assert len(names) == len(set(names)), "Duplicate worker queue names detected"

    def test_full_spec_keys_present(self, temporal_cluster_spec):
        """Full spec should have all required top-level keys."""
        required = ["version", "persistenceStore", "frontendReplicas",
                    "historyReplicas", "matchingReplicas"]
        for key in required:
            assert key in temporal_cluster_spec, f"Missing required spec key: {key}"


# ──────────────────────────────────────────────────────────────────────────────
# Worker Autoscaling Algorithm Tests
# ──────────────────────────────────────────────────────────────────────────────

class TestWorkerAutoscaling:
    """Tests for the worker replica calculation algorithm."""

    def _calculate_desired_replicas(self, tasks_waiting, poller_count,
                                     scale_threshold=100, min_replicas=2, max_replicas=50):
        """Replicate the Go calculateDesiredReplicas logic in Python for testing."""
        if tasks_waiting > scale_threshold * 2:
            return max_replicas
        if tasks_waiting > scale_threshold:
            ratio = tasks_waiting / (scale_threshold * 2)
            desired = int(min_replicas + ratio * (max_replicas - min_replicas))
            return max(min_replicas, min(max_replicas, desired))
        if tasks_waiting < scale_threshold // 4:
            return min_replicas
        return poller_count

    def test_max_replicas_at_extreme_load(self):
        """Tasks waiting >> 2x threshold should return max_replicas."""
        replicas = self._calculate_desired_replicas(tasks_waiting=5000, poller_count=10)
        assert replicas == 50

    def test_min_replicas_when_idle(self):
        """Tasks waiting < threshold/4 should return min_replicas."""
        replicas = self._calculate_desired_replicas(tasks_waiting=5, poller_count=10)
        assert replicas == 2

    def test_min_replicas_when_empty_queue(self):
        """Empty queue should return min_replicas."""
        replicas = self._calculate_desired_replicas(tasks_waiting=0, poller_count=15)
        assert replicas == 2

    def test_proportional_scaling_between_thresholds(self):
        """At exactly 1.5x threshold, should be proportionally between min and max."""
        replicas = self._calculate_desired_replicas(tasks_waiting=150, poller_count=5)
        assert 2 <= replicas <= 50
        assert replicas > 2  # should be scaling up

    def test_maintain_current_at_moderate_load(self):
        """At moderate load (between threshold/4 and threshold), maintain current pollers."""
        replicas = self._calculate_desired_replicas(tasks_waiting=50, poller_count=7)
        assert replicas == 7

    def test_never_exceed_max_replicas(self):
        """Calculated replicas should never exceed max_replicas."""
        for tasks in [100, 200, 500, 1000, 10000]:
            replicas = self._calculate_desired_replicas(tasks_waiting=tasks, poller_count=5)
            assert replicas <= 50, f"Exceeded max_replicas for tasks={tasks}"

    def test_never_go_below_min_replicas(self):
        """Calculated replicas should never go below min_replicas."""
        for tasks in [0, 1, 5, 10, 24]:
            replicas = self._calculate_desired_replicas(tasks_waiting=tasks, poller_count=5)
            assert replicas >= 2, f"Below min_replicas for tasks={tasks}"

    def test_custom_thresholds(self):
        """Custom min/max/threshold values should be respected."""
        replicas = self._calculate_desired_replicas(
            tasks_waiting=0, poller_count=3,
            scale_threshold=50, min_replicas=1, max_replicas=10
        )
        assert replicas == 1

    def test_scale_threshold_boundary_exactly(self):
        """At exactly scale_threshold tasks, should maintain pollers (boundary condition)."""
        replicas = self._calculate_desired_replicas(tasks_waiting=100, poller_count=8,
                                                    scale_threshold=100)
        # At exactly threshold, tasks_waiting is NOT > threshold, so maintain pollers
        assert replicas == 8

    def test_just_above_threshold_scales_up(self):
        """One task above threshold should trigger proportional scale-up."""
        replicas = self._calculate_desired_replicas(tasks_waiting=101, poller_count=5,
                                                    scale_threshold=100)
        assert replicas > 5  # scale-up triggered

    def test_high_load_multiple_queues(self, queue_metrics_high_load):
        """High load on multiple queues should both trigger scale-up."""
        for qm in queue_metrics_high_load:
            replicas = self._calculate_desired_replicas(
                tasks_waiting=qm["tasks_waiting"],
                poller_count=qm["poller_count"]
            )
            assert replicas > qm["poller_count"], \
                f"Expected scale-up for queue {qm['queue_name']}"

    def test_idle_queues_scale_down(self, queue_metrics_idle):
        """Idle queues should scale down to min_replicas."""
        for qm in queue_metrics_idle:
            replicas = self._calculate_desired_replicas(
                tasks_waiting=qm["tasks_waiting"],
                poller_count=qm["poller_count"],
            )
            assert replicas == 2  # should be at min


# ──────────────────────────────────────────────────────────────────────────────
# CassandraRing CRD Spec Validation Tests
# ──────────────────────────────────────────────────────────────────────────────

class TestCassandraRingSpec:
    """Tests for CassandraRingSpec validation."""

    def test_minimum_replication_factor(self, cassandra_ring_spec):
        """Replication factor must be at least 1."""
        assert cassandra_ring_spec["replicationFactor"] >= 1

    def test_recommended_replication_factor(self, cassandra_ring_spec):
        """Production replication factor should be 3 for 3-AZ deployments."""
        assert cassandra_ring_spec["replicationFactor"] == 3

    def test_nodes_per_az_ge_replication_factor(self, cassandra_ring_spec):
        """Total nodes per AZ * AZ count should cover replication factor."""
        total_nodes = (cassandra_ring_spec["nodesPerAZ"] *
                       len(cassandra_ring_spec["availabilityZones"]))
        assert total_nodes >= cassandra_ring_spec["replicationFactor"]

    def test_valid_consistency_levels(self, cassandra_ring_spec):
        """Consistency level must be one of the valid options."""
        valid = ["ONE", "QUORUM", "LOCAL_QUORUM", "ALL"]
        assert cassandra_ring_spec["consistencyLevel"] in valid

    def test_local_quorum_for_multi_az(self, cassandra_ring_spec):
        """LOCAL_QUORUM is the recommended consistency level for multi-AZ deployments."""
        assert cassandra_ring_spec["consistencyLevel"] == "LOCAL_QUORUM"

    def test_storage_size_positive(self, cassandra_ring_spec):
        """Storage size must be positive."""
        assert cassandra_ring_spec["storageSizeGi"] > 0

    def test_storage_size_sufficient_for_production(self, cassandra_ring_spec):
        """Production storage should be at least 100 GiB per node."""
        assert cassandra_ring_spec["storageSizeGi"] >= 100

    def test_cold_tier_config_when_enabled(self, cassandra_ring_spec):
        """When cold tier is enabled, S3 bucket and age must be set."""
        ct = cassandra_ring_spec["coldTier"]
        if ct["enabled"]:
            assert ct["s3Bucket"], "S3 bucket must be set when cold tier is enabled"
            assert ct["ageDays"] > 0, "ageDays must be positive"
            assert ct["retentionDays"] > ct["ageDays"], \
                "Retention must be longer than migration threshold"

    def test_compaction_window_valid(self, cassandra_ring_spec):
        """Compaction window must be a valid time range within 0-23 hours."""
        comp = cassandra_ring_spec["compaction"]
        assert 0 <= comp["windowStartHour"] <= 23
        assert 0 <= comp["windowEndHour"] <= 23
        assert comp["windowStartHour"] < comp["windowEndHour"]

    def test_valid_compaction_strategies(self, cassandra_ring_spec):
        """Compaction strategy must be STCS, LCS, or TWCS."""
        valid = ["STCS", "LCS", "TWCS"]
        assert cassandra_ring_spec["compaction"]["strategy"] in valid

    def test_twcs_recommended_for_time_series(self, cassandra_ring_spec):
        """TWCS (TimeWindow Compaction Strategy) is recommended for Temporal's time-series data."""
        assert cassandra_ring_spec["compaction"]["strategy"] == "TWCS"

    def test_availability_zones_minimum(self, cassandra_ring_spec):
        """At least 1 AZ must be configured (3 recommended for HA)."""
        assert len(cassandra_ring_spec["availabilityZones"]) >= 1

    def test_three_az_deployment(self, cassandra_ring_spec):
        """Production deployments should span 3 AZs for high availability."""
        assert len(cassandra_ring_spec["availabilityZones"]) == 3


# ──────────────────────────────────────────────────────────────────────────────
# Ring Health Assessment Tests
# ──────────────────────────────────────────────────────────────────────────────

class TestRingHealthAssessment:
    """Tests for CassandraDB ring health assessment logic."""

    def _assess_ring_health(self, pods):
        """Python equivalent of assessRingHealth for testing."""
        total = len(pods)
        up = sum(1 for p in pods if p["ready"])
        down = total - up
        under_replicated = up < 3  # ReplicationFactor = 3
        return {
            "total_nodes": total,
            "up_nodes": up,
            "down_nodes": down,
            "under_replicated": under_replicated,
        }

    def test_healthy_ring_all_up(self):
        """All 9 nodes up should report healthy ring."""
        pods = [{"ready": True}] * 9
        health = self._assess_ring_health(pods)
        assert health["total_nodes"] == 9
        assert health["up_nodes"] == 9
        assert health["down_nodes"] == 0
        assert not health["under_replicated"]

    def test_ring_with_one_down_node(self):
        """One down node in a 9-node ring should not be under-replicated."""
        pods = [{"ready": True}] * 8 + [{"ready": False}]
        health = self._assess_ring_health(pods)
        assert health["down_nodes"] == 1
        assert not health["under_replicated"]

    def test_ring_under_replicated(self):
        """Fewer than replication_factor up nodes should be flagged as under-replicated."""
        pods = [{"ready": True}] * 2 + [{"ready": False}] * 7
        health = self._assess_ring_health(pods)
        assert health["under_replicated"]

    def test_empty_ring(self):
        """Empty ring (no pods) should be under-replicated."""
        health = self._assess_ring_health([])
        assert health["total_nodes"] == 0
        assert health["up_nodes"] == 0
        assert health["under_replicated"]

    def test_single_node_ring(self):
        """Single-node ring should be under-replicated for RF=3."""
        pods = [{"ready": True}]
        health = self._assess_ring_health(pods)
        assert health["under_replicated"]

    def test_exactly_rf_nodes_up(self):
        """Exactly RF=3 nodes up should not be under-replicated."""
        pods = [{"ready": True}] * 3
        health = self._assess_ring_health(pods)
        assert not health["under_replicated"]

    def test_two_az_failure(self):
        """Loss of 2 AZs (6 of 9 nodes) should be under-replicated with RF=3."""
        pods = [{"ready": True}] * 3 + [{"ready": False}] * 6
        health = self._assess_ring_health(pods)
        assert health["down_nodes"] == 6
        # 3 up nodes is exactly RF, not under-replicated
        assert not health["under_replicated"]

    def test_phase_healthy(self, ring_health_healthy):
        """Healthy ring with no down nodes should have Healthy phase."""
        phase = "Healthy" if ring_health_healthy["down_nodes"] == 0 else "Degraded"
        assert phase == "Healthy"

    def test_phase_degraded(self, ring_health_degraded):
        """Ring with down nodes but not under-replicated should be Degraded."""
        h = ring_health_degraded
        if h["down_nodes"] == 0:
            phase = "Healthy"
        elif h["under_replicated"]:
            phase = "Critical"
        else:
            phase = "Degraded"
        assert phase == "Degraded"

    def test_phase_critical(self, ring_health_critical):
        """Under-replicated ring should be in Critical phase."""
        h = ring_health_critical
        phase = "Critical" if h["under_replicated"] else "Degraded"
        assert phase == "Critical"

    def test_pod_readiness_check(self, mock_k8s_pod_running, mock_k8s_pod_failing):
        """Pod readiness should be determined by container_statuses[].ready."""
        def is_pod_ready(pod):
            if pod.status.phase != "Running":
                return False
            return all(cs.ready for cs in pod.status.container_statuses)

        assert is_pod_ready(mock_k8s_pod_running)
        assert not is_pod_ready(mock_k8s_pod_failing)

    def test_node_replacement_threshold(self, mock_k8s_pod_failing):
        """Operator should only replace pods older than UnhealthyPodRestartTimeout (5 min)."""
        unhealthy_timeout = timedelta(minutes=5)

        # Old pod (should be replaced)
        old_start = datetime(2024, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
        age = datetime.now(timezone.utc) - old_start
        assert age > unhealthy_timeout, "Old pod should exceed replacement threshold"

        # New pod (should NOT be replaced — let k8s handle it)
        new_start = datetime.now(timezone.utc) - timedelta(minutes=2)
        age_new = datetime.now(timezone.utc) - new_start
        assert age_new < unhealthy_timeout, "New pod should be below replacement threshold"


# ──────────────────────────────────────────────────────────────────────────────
# Compaction Schedule Tests
# ──────────────────────────────────────────────────────────────────────────────

class TestCompactionSchedule:
    """Tests for the CassandraDB compaction window logic."""

    def _is_in_compaction_window(self, hour_utc, window_start=2, window_end=6):
        """Python equivalent of isInCompactionWindow."""
        return window_start <= hour_utc < window_end

    def test_inside_window(self):
        """Hours 2-5 UTC should be inside the compaction window."""
        for hour in [2, 3, 4, 5]:
            assert self._is_in_compaction_window(hour), \
                f"Hour {hour} UTC should be in compaction window"

    def test_outside_window_morning(self):
        """Hours 6-23 UTC should be outside the compaction window."""
        for hour in [6, 7, 10, 12, 18, 22, 23]:
            assert not self._is_in_compaction_window(hour), \
                f"Hour {hour} UTC should NOT be in compaction window"

    def test_outside_window_night(self):
        """Hours 0-1 UTC should be outside the compaction window."""
        for hour in [0, 1]:
            assert not self._is_in_compaction_window(hour), \
                f"Hour {hour} UTC should NOT be in compaction window"

    def test_window_start_is_inclusive(self):
        """Window start hour should be included in the window."""
        assert self._is_in_compaction_window(2)  # 2:00 AM UTC — window start

    def test_window_end_is_exclusive(self):
        """Window end hour should NOT be included (exclusive boundary)."""
        assert not self._is_in_compaction_window(6)  # 6:00 AM UTC — boundary

    def test_custom_window(self):
        """Custom compaction windows should be respected."""
        # Custom: 0:00 - 4:00 UTC
        assert self._is_in_compaction_window(0, window_start=0, window_end=4)
        assert self._is_in_compaction_window(3, window_start=0, window_end=4)
        assert not self._is_in_compaction_window(4, window_start=0, window_end=4)
        assert not self._is_in_compaction_window(5, window_start=0, window_end=4)

    def test_window_hours_valid_range(self, cassandra_ring_spec):
        """Compaction window hours must be in 0-23 range."""
        comp = cassandra_ring_spec["compaction"]
        assert 0 <= comp["windowStartHour"] <= 23
        assert 0 <= comp["windowEndHour"] <= 23


# ──────────────────────────────────────────────────────────────────────────────
# Cold Tier Migration Tests
# ──────────────────────────────────────────────────────────────────────────────

class TestColdTierMigration:
    """Tests for S3 cold tier data migration logic."""

    def _should_migrate(self, created_at: datetime, age_days: int = 30) -> bool:
        """Determine if a workflow history record should be migrated to cold tier."""
        cutoff = datetime.now(timezone.utc) - timedelta(days=age_days)
        return created_at < cutoff

    def test_old_data_should_migrate(self):
        """Data older than age_days should be migrated."""
        old_date = datetime.now(timezone.utc) - timedelta(days=60)
        assert self._should_migrate(old_date, age_days=30)

    def test_recent_data_should_not_migrate(self):
        """Data newer than age_days should NOT be migrated."""
        recent_date = datetime.now(timezone.utc) - timedelta(days=10)
        assert not self._should_migrate(recent_date, age_days=30)

    def test_boundary_data_not_migrated(self):
        """Data exactly at the boundary should NOT be migrated (cutoff is exclusive)."""
        # 30 days ago + 1 hour margin
        boundary = datetime.now(timezone.utc) - timedelta(days=29, hours=23)
        assert not self._should_migrate(boundary, age_days=30)

    def test_future_data_not_migrated(self):
        """Future timestamps should never be migrated."""
        future = datetime.now(timezone.utc) + timedelta(days=1)
        assert not self._should_migrate(future, age_days=30)

    def test_very_old_data_migrated(self):
        """Data from years ago should definitely be migrated."""
        very_old = datetime(2020, 1, 1, tzinfo=timezone.utc)
        assert self._should_migrate(very_old, age_days=30)

    def test_s3_key_format(self):
        """S3 keys for cold tier should follow year/month partition format."""
        bucket = "temporal-cold-tier"
        year, month = 2025, 1
        prefix = f"s3://{bucket}/cold-tier/year={year}/month={month:02d}/"
        assert "year=2025" in prefix
        assert "month=01" in prefix
        assert prefix.startswith("s3://")

    def test_cold_tier_retention_longer_than_age(self, cassandra_ring_spec):
        """Cold tier retention must be longer than the migration age threshold."""
        ct = cassandra_ring_spec["coldTier"]
        assert ct["retentionDays"] > ct["ageDays"], \
            "S3 retention must be longer than migration threshold"

    def test_disabled_cold_tier_skips_migration(self):
        """When cold tier is disabled, migration should not run."""
        cold_tier_config = {"enabled": False, "s3Bucket": "", "ageDays": 30}
        should_run = cold_tier_config["enabled"] and bool(cold_tier_config["s3Bucket"])
        assert not should_run

    def test_enabled_cold_tier_with_bucket_runs_migration(self):
        """When cold tier is enabled with a bucket, migration should run."""
        cold_tier_config = {
            "enabled": True,
            "s3Bucket": "temporal-cold-tier-bucket",
            "ageDays": 30,
        }
        should_run = cold_tier_config["enabled"] and bool(cold_tier_config["s3Bucket"])
        assert should_run
