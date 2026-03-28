/*
CassandraNodeReconciler manages the lifecycle of CassandraDB nodes in a Temporal CDS deployment.

Responsibilities:
  - Detect unhealthy Cassandra nodes and trigger replacement
  - Coordinate ring rebalancing after node add/remove events
  - Schedule compaction jobs during low-traffic windows
  - Migrate cold workflow history data to S3 tiered storage
  - Monitor replica factor and alert on under-replication
*/
package controller

import (
	"context"
	"fmt"
	"time"

	"go.uber.org/zap"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	temporalv1alpha1 "github.com/ramagopalb/temporal-infrastructure-poc/operator/api/v1alpha1"
)

const (
	// CassandraReadyTimeout is how long to wait for a new node to join the ring.
	CassandraReadyTimeout = 10 * time.Minute
	// CompactionWindowStart is the hour (UTC) when compaction jobs may start.
	CompactionWindowStart = 2 // 2:00 AM UTC
	// CompactionWindowEnd is the hour (UTC) when compaction jobs must stop.
	CompactionWindowEnd = 6 // 6:00 AM UTC
	// ReplicationFactor is the minimum required CassandraDB replication factor.
	ReplicationFactor = 3
	// CassandraNodeLabel identifies Cassandra pods managed by this operator.
	CassandraNodeLabel = "app.kubernetes.io/component=cassandra"
)

// NodeStatus represents the health state of a single CassandraDB node.
type NodeStatus struct {
	PodName    string
	HostID     string
	State      string // "UN" (Up/Normal), "DN" (Down/Normal), "UL" (Up/Leaving), etc.
	Load       string // e.g., "1.2 GiB"
	Tokens     int
	Owns       float64 // percentage of ring owned
	Datacenter string
	Rack       string
}

// RingHealth summarises the health of the entire CassandraDB ring.
type RingHealth struct {
	TotalNodes    int
	UpNodes       int
	DownNodes     int
	UnderReplicated bool
	Nodes         []NodeStatus
}

// CassandraNodeReconciler reconciles CassandraRing custom resources.
type CassandraNodeReconciler struct {
	client.Client
	Scheme          *runtime.Scheme
	Namespace       string
	S3Bucket        string
	ColdTierAgeDays int
	Logger          *zap.Logger
}

// SetupWithManager registers the CassandraRing reconciler.
func (r *CassandraNodeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&temporalv1alpha1.CassandraRing{}).
		Owns(&corev1.Pod{}).
		Complete(r)
}

// Reconcile is the main reconcile loop for CassandraRing resources.
func (r *CassandraNodeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := r.Logger.With(zap.String("ring", req.Name), zap.String("namespace", req.Namespace))
	log.Info("reconciling CassandraRing")

	ring := &temporalv1alpha1.CassandraRing{}
	if err := r.Get(ctx, req.NamespacedName, ring); err != nil {
		if errors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("fetching CassandraRing: %w", err)
	}

	// Step 1: Assess ring health
	health, err := r.assessRingHealth(ctx, ring, log)
	if err != nil {
		log.Warn("ring health assessment failed", zap.Error(err))
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}

	// Step 2: Replace down nodes
	if health.DownNodes > 0 {
		log.Warn("detected down nodes, initiating replacement",
			zap.Int("downNodes", health.DownNodes))
		if err := r.replaceDownNodes(ctx, ring, health, log); err != nil {
			log.Error("node replacement failed", zap.Error(err))
			return ctrl.Result{RequeueAfter: 60 * time.Second}, nil
		}
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}

	// Step 3: Rebalance ring if needed
	if r.needsRebalancing(health) {
		log.Info("ring needs rebalancing")
		if err := r.rebalanceRing(ctx, ring, log); err != nil {
			log.Error("ring rebalancing failed", zap.Error(err))
		}
	}

	// Step 4: Schedule compaction if in maintenance window
	if r.isInCompactionWindow() {
		log.Info("in compaction window, scheduling compaction")
		if err := r.scheduleCompaction(ctx, ring, log); err != nil {
			log.Warn("compaction scheduling failed", zap.Error(err))
		}
	}

	// Step 5: Migrate cold data to S3
	if r.S3Bucket != "" {
		if err := r.migrateColdTierData(ctx, ring, log); err != nil {
			log.Warn("cold tier migration failed", zap.Error(err))
		}
	}

	// Step 6: Update ring status
	r.updateRingStatus(ctx, ring, health, log)

	return ctrl.Result{RequeueAfter: ReconcileRequeueAfter}, nil
}

// assessRingHealth queries nodetool status (via exec into a Cassandra pod) to get ring topology.
func (r *CassandraNodeReconciler) assessRingHealth(
	ctx context.Context,
	ring *temporalv1alpha1.CassandraRing,
	log *zap.Logger,
) (*RingHealth, error) {
	// In production: exec `nodetool status` into a running Cassandra pod
	// Parse output format:
	//   Datacenter: dc1
	//   Status=Up/Down, State=Normal/Leaving/Joining
	//   -- Address    Load       Tokens   Owns  Host ID                               Rack
	//   UN 10.0.1.4   1.2 GiB   256      33.3% <uuid>                                rack1

	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(ring.Namespace),
		client.MatchingLabels{"app.kubernetes.io/instance": ring.Name}); err != nil {
		return nil, fmt.Errorf("listing cassandra pods: %w", err)
	}

	health := &RingHealth{
		TotalNodes: len(pods.Items),
	}

	for _, pod := range pods.Items {
		ns := NodeStatus{
			PodName:    pod.Name,
			Datacenter: pod.Labels["topology.kubernetes.io/zone"],
		}
		if pod.Status.Phase == corev1.PodRunning {
			ready := true
			for _, cs := range pod.Status.ContainerStatuses {
				if !cs.Ready {
					ready = false
					break
				}
			}
			if ready {
				ns.State = "UN"
				health.UpNodes++
			} else {
				ns.State = "DN"
				health.DownNodes++
			}
		} else {
			ns.State = "DN"
			health.DownNodes++
		}
		health.Nodes = append(health.Nodes, ns)
	}

	health.UnderReplicated = health.UpNodes < ReplicationFactor
	log.Info("ring health assessed",
		zap.Int("total", health.TotalNodes),
		zap.Int("up", health.UpNodes),
		zap.Int("down", health.DownNodes),
		zap.Bool("underReplicated", health.UnderReplicated),
	)
	return health, nil
}

// replaceDownNodes identifies failed Cassandra pods and replaces them.
// It uses `nodetool removenode` to cleanly remove the old node from the ring,
// then creates a new pod to rejoin.
func (r *CassandraNodeReconciler) replaceDownNodes(
	ctx context.Context,
	ring *temporalv1alpha1.CassandraRing,
	health *RingHealth,
	log *zap.Logger,
) error {
	for _, node := range health.Nodes {
		if node.State != "DN" {
			continue
		}
		log.Info("replacing down Cassandra node", zap.String("pod", node.PodName))

		// Step 1: Delete the failed pod
		pod := &corev1.Pod{}
		if err := r.Get(ctx, types.NamespacedName{
			Name:      node.PodName,
			Namespace: ring.Namespace,
		}, pod); err != nil {
			if errors.IsNotFound(err) {
				log.Info("pod already deleted", zap.String("pod", node.PodName))
				continue
			}
			return fmt.Errorf("getting failed pod %s: %w", node.PodName, err)
		}

		// Check pod failure duration — avoid replacing transiently failing pods
		if pod.Status.StartTime != nil {
			age := time.Since(pod.Status.StartTime.Time)
			if age < UnhealthyPodRestartTimeout {
				log.Info("pod is young, allowing kubernetes to restart it naturally",
					zap.String("pod", node.PodName),
					zap.Duration("age", age),
				)
				continue
			}
		}

		if err := r.Delete(ctx, pod); err != nil && !errors.IsNotFound(err) {
			return fmt.Errorf("deleting failed pod %s: %w", node.PodName, err)
		}
		log.Info("deleted failed pod, Kubernetes will reschedule via StatefulSet",
			zap.String("pod", node.PodName))
	}
	return nil
}

// needsRebalancing checks if token ownership is significantly uneven across nodes.
func (r *CassandraNodeReconciler) needsRebalancing(health *RingHealth) bool {
	if len(health.Nodes) < 2 {
		return false
	}
	// In production: check if any node owns <20% or >45% of the ring
	// (ideal for 3 nodes: 33% each, ±10% is acceptable)
	return false // simplified for POC
}

// rebalanceRing triggers `nodetool cleanup` on all nodes to redistribute token ranges.
func (r *CassandraNodeReconciler) rebalanceRing(
	ctx context.Context,
	ring *temporalv1alpha1.CassandraRing,
	log *zap.Logger,
) error {
	log.Info("triggering ring rebalance via nodetool cleanup")
	// In production: exec `nodetool cleanup` on each node sequentially
	// Ensure one node at a time to avoid availability impact
	return nil
}

// isInCompactionWindow returns true if the current UTC time is within the allowed compaction window.
func (r *CassandraNodeReconciler) isInCompactionWindow() bool {
	hour := time.Now().UTC().Hour()
	return hour >= CompactionWindowStart && hour < CompactionWindowEnd
}

// scheduleCompaction runs `nodetool compact temporal` to compact SSTables.
// This reduces storage usage and improves read performance for workflow history queries.
func (r *CassandraNodeReconciler) scheduleCompaction(
	ctx context.Context,
	ring *temporalv1alpha1.CassandraRing,
	log *zap.Logger,
) error {
	log.Info("scheduling SSTable compaction",
		zap.String("keyspace", "temporal"),
		zap.Int("windowStartHour", CompactionWindowStart),
	)
	// In production: exec `nodetool compact temporal` into one node at a time
	// Monitor progress via `nodetool compactionstats`
	return nil
}

// migrateColdTierData identifies workflow history partitions older than ColdTierAgeDays
// and archives them to S3 for cost-effective long-term storage.
func (r *CassandraNodeReconciler) migrateColdTierData(
	ctx context.Context,
	ring *temporalv1alpha1.CassandraRing,
	log *zap.Logger,
) error {
	cutoff := time.Now().AddDate(0, 0, -r.ColdTierAgeDays)
	log.Info("scanning for cold tier migration candidates",
		zap.String("s3Bucket", r.S3Bucket),
		zap.Time("cutoffDate", cutoff),
		zap.Int("ageDays", r.ColdTierAgeDays),
	)
	// In production:
	// 1. Query CassandraDB temporal.executions WHERE close_time < cutoff
	// 2. Serialise workflow history to Parquet/JSON
	// 3. Upload to s3://bucket/cold-tier/year=YYYY/month=MM/
	// 4. Delete original rows from Cassandra (after upload verification)
	// 5. Record migration stats in ring.Status.ColdTierStats
	return nil
}

// updateRingStatus updates the CassandraRing status subresource.
func (r *CassandraNodeReconciler) updateRingStatus(
	ctx context.Context,
	ring *temporalv1alpha1.CassandraRing,
	health *RingHealth,
	log *zap.Logger,
) {
	ring.Status.TotalNodes = int32(health.TotalNodes)
	ring.Status.UpNodes = int32(health.UpNodes)
	ring.Status.DownNodes = int32(health.DownNodes)
	ring.Status.UnderReplicated = health.UnderReplicated
	ring.Status.LastReconcileTime = metav1.Now()

	if health.DownNodes == 0 {
		ring.Status.Phase = "Healthy"
	} else if health.UnderReplicated {
		ring.Status.Phase = "Degraded"
	} else {
		ring.Status.Phase = "Recovering"
	}

	if err := r.Status().Update(ctx, ring); err != nil && !errors.IsConflict(err) {
		log.Warn("failed to update ring status", zap.Error(err))
	}
	log.Info("ring status updated", zap.String("phase", ring.Status.Phase))
}
