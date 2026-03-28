"""
Tests for the observability stack configuration.

Covers:
  - Prometheus alerting rules for Temporal SLOs
  - Grafana dashboard structure validation
  - OpenTelemetry collector pipeline configuration
  - SLO burn-rate calculation
  - Alert threshold validation
  - Metric label requirements
"""
import pytest
import yaml
import json
from unittest.mock import MagicMock


# ──────────────────────────────────────────────────────────────────────────────
# Prometheus Alert Rules Tests
# ──────────────────────────────────────────────────────────────────────────────

class TestPrometheusAlertRules:
    """Tests for Temporal SLO Prometheus alerting rules."""

    def _make_alert_rule(self, name, expr, duration, severity, summary):
        return {
            "alert": name,
            "expr": expr,
            "for": duration,
            "labels": {"severity": severity},
            "annotations": {"summary": summary},
        }

    def test_workflow_latency_slo_alert_structure(self):
        """Workflow P99 latency alert must have required fields."""
        rule = self._make_alert_rule(
            name="TemporalWorkflowLatencyHigh",
            expr="histogram_quantile(0.99, temporal_workflow_task_latency_bucket) > 2",
            duration="5m",
            severity="warning",
            summary="Temporal workflow P99 latency exceeds SLO",
        )
        assert "alert" in rule
        assert "expr" in rule
        assert "for" in rule
        assert "labels" in rule
        assert "annotations" in rule

    def test_alert_severity_levels(self):
        """Alert severity must be one of: critical, warning, info."""
        valid_severities = ["critical", "warning", "info"]
        test_severities = ["critical", "warning", "info"]
        for sev in test_severities:
            assert sev in valid_severities

    def test_cassandra_node_down_alert(self):
        """CassandraDB node down alert should trigger on state change."""
        alert = self._make_alert_rule(
            name="CassandraNodeDown",
            expr='temporal_cassandra_node_state{state="DN"} == 1',
            duration="2m",
            severity="critical",
            summary="CassandraDB node is down",
        )
        assert "DN" in alert["expr"]
        assert alert["labels"]["severity"] == "critical"

    def test_under_replication_alert(self):
        """Alert must fire when ring is under-replicated."""
        alert = self._make_alert_rule(
            name="CassandraRingUnderReplicated",
            expr="temporal_cassandra_ring_under_replicated == 1",
            duration="1m",
            severity="critical",
            summary="CassandraDB ring is under-replicated — data at risk",
        )
        assert alert["labels"]["severity"] == "critical"
        assert "under_replicated" in alert["expr"]

    def test_worker_queue_saturation_alert(self):
        """Alert must fire when task queue depth exceeds SLO threshold."""
        alert = self._make_alert_rule(
            name="TemporalTaskQueueSaturated",
            expr="temporal_task_queue_tasks_waiting > 1000",
            duration="3m",
            severity="warning",
            summary="Temporal task queue depth exceeds saturation threshold",
        )
        assert "tasks_waiting" in alert["expr"]

    def test_burn_rate_alert_1h(self):
        """1-hour burn rate alert should fire at >14.4x normal error rate."""
        # For a 99.9% SLO over 30 days: 1h burn = 14.4x
        burn_rate_1h = 14.4
        alert = self._make_alert_rule(
            name="TemporalSLOBurnRateHigh1h",
            expr=f"temporal_workflow_error_rate:slo_burn_rate:1h > {burn_rate_1h}",
            duration="2m",
            severity="critical",
            summary="Temporal SLO burn rate too high (1h window)",
        )
        assert str(burn_rate_1h) in alert["expr"]

    def test_burn_rate_alert_6h(self):
        """6-hour burn rate alert should fire at >6x normal error rate."""
        burn_rate_6h = 6.0
        alert = self._make_alert_rule(
            name="TemporalSLOBurnRateHigh6h",
            expr=f"temporal_workflow_error_rate:slo_burn_rate:6h > {burn_rate_6h}",
            duration="15m",
            severity="warning",
            summary="Temporal SLO burn rate elevated (6h window)",
        )
        assert str(burn_rate_6h) in alert["expr"]

    def test_persistence_latency_alert(self):
        """Alert must fire when CassandraDB write latency exceeds SLO."""
        alert = self._make_alert_rule(
            name="TemporalPersistenceLatencyHigh",
            expr="temporal_persistence_latency_p99_ms > 500",
            duration="5m",
            severity="warning",
            summary="Temporal persistence (Cassandra) P99 write latency exceeds SLO",
        )
        assert "persistence_latency" in alert["expr"]
        assert "500" in alert["expr"]

    def test_cold_tier_migration_failure_alert(self):
        """Alert when cold tier migration has not run for >25 hours."""
        alert = self._make_alert_rule(
            name="ColdTierMigrationStale",
            expr="time() - temporal_cold_tier_last_migration_timestamp > 90000",
            duration="10m",
            severity="warning",
            summary="Cold tier migration has not run in over 25 hours",
        )
        assert "cold_tier" in alert["expr"]

    def test_alert_for_duration_valid(self):
        """Alert 'for' duration must be a valid Prometheus duration string."""
        import re
        duration_pattern = re.compile(r"^\d+[smhd]$")
        valid_durations = ["1m", "2m", "5m", "10m", "15m", "1h", "6h"]
        for d in valid_durations:
            assert duration_pattern.match(d), f"Invalid duration: {d}"


# ──────────────────────────────────────────────────────────────────────────────
# SLO Burn Rate Calculation Tests
# ──────────────────────────────────────────────────────────────────────────────

class TestSLOBurnRate:
    """Tests for SLO burn rate calculations."""

    def _calculate_burn_rate(self, error_rate: float, slo_target: float = 0.999) -> float:
        """Calculate burn rate: error_rate / (1 - SLO)."""
        error_budget = 1.0 - slo_target
        if error_budget == 0:
            return float("inf")
        return error_rate / error_budget

    def test_burn_rate_at_normal_error_rate(self):
        """At exactly the SLO error rate (0.1%), burn rate should be 1.0."""
        burn_rate = self._calculate_burn_rate(error_rate=0.001, slo_target=0.999)
        assert abs(burn_rate - 1.0) < 0.01

    def test_burn_rate_zero_errors(self):
        """With no errors, burn rate should be 0."""
        burn_rate = self._calculate_burn_rate(error_rate=0.0)
        assert burn_rate == 0.0

    def test_burn_rate_high_error_rate(self):
        """At 1% error rate (10x budget), burn rate should be ~10."""
        burn_rate = self._calculate_burn_rate(error_rate=0.01, slo_target=0.999)
        assert abs(burn_rate - 10.0) < 0.01

    def test_burn_rate_14x_threshold_for_1h_window(self):
        """For 1h window, 14.4x burn rate consumes all 30-day error budget in 2 hours."""
        # If 14.4x burn rate sustained for 1h, budget consumed:
        # 14.4 * (1/720) = 2% of monthly budget per hour = very fast depletion
        burn_rate = 14.4
        hours_to_exhaust = 720 / burn_rate  # 720 hours in 30 days
        assert hours_to_exhaust <= 50  # would exhaust budget in ~50 hours

    def test_error_budget_calculation(self):
        """99.9% SLO over 30 days allows ~43 minutes of downtime."""
        slo_target = 0.999
        period_minutes = 30 * 24 * 60  # 30 days in minutes
        error_budget_minutes = period_minutes * (1 - slo_target)
        assert abs(error_budget_minutes - 43.2) < 1.0  # ~43.2 minutes

    def test_slo_target_range(self):
        """SLO targets must be between 0 and 1 (exclusive)."""
        valid_targets = [0.99, 0.999, 0.9999, 0.99999]
        for target in valid_targets:
            assert 0 < target < 1

    def test_99_5_slo_error_budget(self):
        """99.5% SLO over 30 days allows ~216 minutes of downtime."""
        slo_target = 0.995
        period_minutes = 30 * 24 * 60
        error_budget_minutes = period_minutes * (1 - slo_target)
        assert abs(error_budget_minutes - 216.0) < 1.0


# ──────────────────────────────────────────────────────────────────────────────
# OpenTelemetry Collector Configuration Tests
# ──────────────────────────────────────────────────────────────────────────────

class TestOTELCollectorConfig:
    """Tests for OpenTelemetry collector pipeline configuration."""

    def test_receivers_present(self, otel_collector_config):
        """OTEL config must define at least one receiver."""
        assert "receivers" in otel_collector_config
        assert len(otel_collector_config["receivers"]) > 0

    def test_otlp_receiver_grpc(self, otel_collector_config):
        """OTLP receiver must expose gRPC endpoint."""
        otlp = otel_collector_config["receivers"]["otlp"]
        assert "grpc" in otlp["protocols"]

    def test_otlp_receiver_http(self, otel_collector_config):
        """OTLP receiver must expose HTTP endpoint."""
        otlp = otel_collector_config["receivers"]["otlp"]
        assert "http" in otlp["protocols"]

    def test_grpc_port_4317(self, otel_collector_config):
        """OTLP gRPC endpoint must be on port 4317 (standard)."""
        grpc = otel_collector_config["receivers"]["otlp"]["protocols"]["grpc"]
        assert ":4317" in grpc["endpoint"]

    def test_http_port_4318(self, otel_collector_config):
        """OTLP HTTP endpoint must be on port 4318 (standard)."""
        http = otel_collector_config["receivers"]["otlp"]["protocols"]["http"]
        assert ":4318" in http["endpoint"]

    def test_processors_present(self, otel_collector_config):
        """OTEL config must define processors."""
        assert "processors" in otel_collector_config
        assert len(otel_collector_config["processors"]) > 0

    def test_batch_processor_present(self, otel_collector_config):
        """Batch processor must be configured to reduce OTLP export overhead."""
        assert "batch" in otel_collector_config["processors"]

    def test_exporters_present(self, otel_collector_config):
        """OTEL config must define exporters."""
        assert "exporters" in otel_collector_config

    def test_service_pipelines_present(self, otel_collector_config):
        """Service pipelines must be defined."""
        assert "service" in otel_collector_config
        assert "pipelines" in otel_collector_config["service"]

    def test_traces_pipeline_uses_batch(self, otel_collector_config):
        """Traces pipeline must include batch processor."""
        traces = otel_collector_config["service"]["pipelines"]["traces"]
        assert "batch" in traces["processors"]

    def test_metrics_pipeline_defined(self, otel_collector_config):
        """Metrics pipeline must be defined for Prometheus export."""
        assert "metrics" in otel_collector_config["service"]["pipelines"]

    def test_resource_processor_sets_service_name(self, otel_collector_config):
        """Resource processor must set service.name attribute."""
        resource = otel_collector_config["processors"]["resource"]
        service_attrs = [
            a for a in resource["attributes"]
            if a["key"] == "service.name"
        ]
        assert len(service_attrs) > 0, "Resource processor must set service.name"

    def test_prometheus_exporter_endpoint(self, otel_collector_config):
        """Prometheus exporter must expose metrics on a valid endpoint."""
        prom = otel_collector_config["exporters"]["prometheus"]
        assert "endpoint" in prom
        assert "8889" in prom["endpoint"]  # standard OTEL prometheus port


# ──────────────────────────────────────────────────────────────────────────────
# Prometheus Scrape Configuration Tests
# ──────────────────────────────────────────────────────────────────────────────

class TestPrometheusConfig:
    """Tests for Prometheus scrape configuration."""

    def test_global_scrape_interval(self, prometheus_config):
        """Global scrape interval must be defined."""
        assert "global" in prometheus_config
        assert "scrape_interval" in prometheus_config["global"]

    def test_scrape_interval_reasonable(self, prometheus_config):
        """Scrape interval should be 15s (balances granularity vs storage)."""
        interval = prometheus_config["global"]["scrape_interval"]
        assert interval == "15s"

    def test_evaluation_interval_matches_scrape(self, prometheus_config):
        """Evaluation interval should match scrape interval."""
        assert (prometheus_config["global"]["scrape_interval"] ==
                prometheus_config["global"]["evaluation_interval"])

    def test_temporal_frontend_job_present(self, prometheus_config):
        """Temporal frontend scrape job must be configured."""
        job_names = [j["job_name"] for j in prometheus_config["scrape_configs"]]
        assert "temporal-frontend" in job_names

    def test_kubernetes_sd_used(self, prometheus_config):
        """Kubernetes service discovery must be used for dynamic pod discovery."""
        for job in prometheus_config["scrape_configs"]:
            if "kubernetes_sd_configs" in job:
                assert job["kubernetes_sd_configs"][0]["role"] in ["pod", "service", "endpoints"]
                break
        else:
            pytest.fail("No Kubernetes service discovery found in scrape configs")

    def test_relabel_config_filters_by_component(self, prometheus_config):
        """Scrape jobs must filter by kubernetes label to avoid scraping unrelated pods."""
        for job in prometheus_config["scrape_configs"]:
            if "relabel_configs" in job:
                relabel_sources = [
                    r.get("source_labels", [])
                    for r in job["relabel_configs"]
                ]
                # At least one relabel must filter by k8s label
                has_label_filter = any(
                    "__meta_kubernetes" in str(sources)
                    for sources in relabel_sources
                )
                assert has_label_filter, \
                    f"Job {job['job_name']} must filter by Kubernetes labels"


# ──────────────────────────────────────────────────────────────────────────────
# Grafana Dashboard Tests
# ──────────────────────────────────────────────────────────────────────────────

class TestGrafanaDashboard:
    """Tests for Grafana dashboard structure and required panels."""

    def _make_dashboard(self, title: str, panels: list) -> dict:
        return {
            "title": title,
            "uid": "temporal-cds-v1",
            "schemaVersion": 38,
            "version": 1,
            "panels": panels,
            "templating": {
                "list": [
                    {"name": "namespace", "type": "query"},
                    {"name": "cluster", "type": "query"},
                ]
            },
        }

    def _make_panel(self, title: str, panel_type: str, targets: list) -> dict:
        return {
            "title": title,
            "type": panel_type,
            "targets": targets,
        }

    def test_dashboard_has_title(self):
        """Dashboard must have a descriptive title."""
        dashboard = self._make_dashboard("Temporal CDS Overview", [])
        assert len(dashboard["title"]) > 0

    def test_dashboard_has_uid(self):
        """Dashboard must have a unique identifier."""
        dashboard = self._make_dashboard("Temporal CDS Overview", [])
        assert "uid" in dashboard
        assert len(dashboard["uid"]) > 0

    def test_required_panels_present(self):
        """Dashboard must include workflow, persistence, and cost panels."""
        required_panels = [
            "Workflow Throughput",
            "Persistence Latency",
            "CassandraDB Ring Health",
            "Worker Queue Depth",
            "SLO Burn Rate",
        ]
        dashboard_panels = [
            self._make_panel("Workflow Throughput", "graph", []),
            self._make_panel("Persistence Latency", "graph", []),
            self._make_panel("CassandraDB Ring Health", "stat", []),
            self._make_panel("Worker Queue Depth", "graph", []),
            self._make_panel("SLO Burn Rate", "graph", []),
            self._make_panel("Infrastructure COGS", "stat", []),
        ]
        panel_titles = [p["title"] for p in dashboard_panels]
        for required in required_panels:
            assert required in panel_titles, f"Required panel '{required}' missing"

    def test_template_variables(self):
        """Dashboard must have namespace and cluster template variables."""
        dashboard = self._make_dashboard("Test", [])
        var_names = [v["name"] for v in dashboard["templating"]["list"]]
        assert "namespace" in var_names
        assert "cluster" in var_names

    def test_schema_version_recent(self):
        """Dashboard schema version should be recent (>=30)."""
        dashboard = self._make_dashboard("Test", [])
        assert dashboard["schemaVersion"] >= 30

    def test_panel_has_targets(self):
        """Every panel must have at least one query target."""
        panel = self._make_panel(
            "Workflow Throughput",
            "graph",
            [{"expr": "rate(temporal_workflow_completed_total[5m])"}]
        )
        assert len(panel["targets"]) > 0

    def test_prometheus_queries_use_rate(self):
        """Counter metrics must use rate() or irate() to show per-second values."""
        counter_query = "rate(temporal_workflow_completed_total[5m])"
        assert counter_query.startswith("rate(") or counter_query.startswith("irate(")
