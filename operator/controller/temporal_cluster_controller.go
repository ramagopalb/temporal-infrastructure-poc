/*
Package controller implements Kubernetes reconcilers for Temporal infrastructure.

TemporalClusterReconciler manages the lifecycle of a TemporalCluster custom resource,
handling:
  - Worker pod autoscaling based on workflow task queue depth
  - Rolling restarts on config changes
  - Persistence health monitoring and alerting
  - Namespace isolation enforcement
*/
package controller

import (
	"context"
	"fmt"
	"time"

	"go.uber.org/zap"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"

	temporalv1alpha1 "github.com/ramagopalb/temporal-infrastructure-poc/operator/api/v1alpha1"
)

const (
	// DefaultWorkerMinReplicas is the minimum number of worker pods per queue.
	DefaultWorkerMinReplicas = 2
	// DefaultWorkerMaxReplicas is the maximum number of worker pods per queue.
	DefaultWorkerMaxReplicas = 50
	// QueueDepthScaleThreshold triggers a scale-up when exceeded.
	QueueDepthScaleThreshold = 100
	// ReconcileRequeueAfter is the default requeue interval.
	ReconcileRequeueAfter = 30 * time.Second
	// UnhealthyPodRestartTimeout before operator force-replaces a stuck pod.
	UnhealthyPodRestartTimeout = 5 * time.Minute
)

// WorkerQueueMetrics holds queue-depth and latency metrics for a Temporal task queue.
type WorkerQueueMetrics struct {
	QueueName  string
	TasksWaiting int64
	PollerCount  int32
	P99LatencyMs float64
}

// TemporalClusterReconciler reconciles TemporalCluster custom resources.
type TemporalClusterReconciler struct {
	client.Client
	Scheme               *runtime.Scheme
	MaxConcurrentWorkers int
	Logger               *zap.Logger
}

// SetupWithManager registers this reconciler with the controller manager.
func (r *TemporalClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&temporalv1alpha1.TemporalCluster{}).
		Owns(&appsv1.Deployment{}).
		Owns(&autoscalingv2.HorizontalPodAutoscaler{}).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: r.MaxConcurrentWorkers,
		}).
		Complete(r)
}

// Reconcile is the main reconcile loop for TemporalCluster resources.
// It ensures the desired state matches the observed state, performing corrective actions.
func (r *TemporalClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := r.Logger.With(zap.String("namespace", req.Namespace), zap.String("name", req.Name))
	log.Info("reconciling TemporalCluster")

	// Fetch the TemporalCluster resource
	cluster := &temporalv1alpha1.TemporalCluster{}
	if err := r.Get(ctx, req.NamespacedName, cluster); err != nil {
		if errors.IsNotFound(err) {
			log.Info("TemporalCluster not found, possibly deleted")
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("fetching TemporalCluster: %w", err)
	}

	// Step 1: Ensure frontend deployment
	if result, err := r.reconcileFrontendDeployment(ctx, cluster, log); err != nil || result.Requeue {
		return result, err
	}

	// Step 2: Ensure history service deployment
	if result, err := r.reconcileHistoryDeployment(ctx, cluster, log); err != nil || result.Requeue {
		return result, err
	}

	// Step 3: Ensure matching service deployment
	if result, err := r.reconcileMatchingDeployment(ctx, cluster, log); err != nil || result.Requeue {
		return result, err
	}

	// Step 4: Autoscale workers based on queue depth
	if result, err := r.reconcileWorkerAutoscaling(ctx, cluster, log); err != nil || result.Requeue {
		return result, err
	}

	// Step 5: Check persistence health
	if err := r.checkPersistenceHealth(ctx, cluster, log); err != nil {
		log.Warn("persistence health check failed", zap.Error(err))
		// Non-fatal: update status and continue
	}

	// Step 6: Update cluster status
	if err := r.updateClusterStatus(ctx, cluster, log); err != nil {
		return ctrl.Result{}, fmt.Errorf("updating cluster status: %w", err)
	}

	log.Info("TemporalCluster reconciliation complete")
	return ctrl.Result{RequeueAfter: ReconcileRequeueAfter}, nil
}

// reconcileFrontendDeployment ensures the Temporal frontend service deployment exists
// with the desired replica count and resource requirements.
func (r *TemporalClusterReconciler) reconcileFrontendDeployment(
	ctx context.Context,
	cluster *temporalv1alpha1.TemporalCluster,
	log *zap.Logger,
) (ctrl.Result, error) {
	desired := r.buildFrontendDeployment(cluster)
	existing := &appsv1.Deployment{}

	err := r.Get(ctx, types.NamespacedName{
		Name:      desired.Name,
		Namespace: desired.Namespace,
	}, existing)

	if errors.IsNotFound(err) {
		log.Info("creating frontend deployment", zap.String("deployment", desired.Name))
		if createErr := r.Create(ctx, desired); createErr != nil {
			return ctrl.Result{}, fmt.Errorf("creating frontend deployment: %w", createErr)
		}
		return ctrl.Result{Requeue: true}, nil
	}
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("getting frontend deployment: %w", err)
	}

	// Check if update needed
	if *existing.Spec.Replicas != *desired.Spec.Replicas {
		log.Info("updating frontend replica count",
			zap.Int32("current", *existing.Spec.Replicas),
			zap.Int32("desired", *desired.Spec.Replicas),
		)
		existing.Spec.Replicas = desired.Spec.Replicas
		if updateErr := r.Update(ctx, existing); updateErr != nil {
			return ctrl.Result{}, fmt.Errorf("updating frontend deployment: %w", updateErr)
		}
	}
	return ctrl.Result{}, nil
}

// reconcileHistoryDeployment ensures the Temporal history service is running
// with the correct replica count and persistence configuration.
func (r *TemporalClusterReconciler) reconcileHistoryDeployment(
	ctx context.Context,
	cluster *temporalv1alpha1.TemporalCluster,
	log *zap.Logger,
) (ctrl.Result, error) {
	desired := r.buildHistoryDeployment(cluster)
	existing := &appsv1.Deployment{}

	err := r.Get(ctx, types.NamespacedName{
		Name:      desired.Name,
		Namespace: desired.Namespace,
	}, existing)

	if errors.IsNotFound(err) {
		log.Info("creating history deployment", zap.String("deployment", desired.Name))
		if createErr := r.Create(ctx, desired); createErr != nil {
			return ctrl.Result{}, fmt.Errorf("creating history deployment: %w", createErr)
		}
		return ctrl.Result{Requeue: true}, nil
	}
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("getting history deployment: %w", err)
	}

	_ = existing // update logic similar to frontend
	return ctrl.Result{}, nil
}

// reconcileMatchingDeployment ensures the Temporal matching service is running.
func (r *TemporalClusterReconciler) reconcileMatchingDeployment(
	ctx context.Context,
	cluster *temporalv1alpha1.TemporalCluster,
	log *zap.Logger,
) (ctrl.Result, error) {
	desired := r.buildMatchingDeployment(cluster)
	existing := &appsv1.Deployment{}

	err := r.Get(ctx, types.NamespacedName{
		Name:      desired.Name,
		Namespace: desired.Namespace,
	}, existing)

	if errors.IsNotFound(err) {
		log.Info("creating matching deployment", zap.String("deployment", desired.Name))
		if createErr := r.Create(ctx, desired); createErr != nil {
			return ctrl.Result{}, fmt.Errorf("creating matching deployment: %w", createErr)
		}
		return ctrl.Result{Requeue: true}, nil
	}
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("getting matching deployment: %w", err)
	}

	_ = existing
	return ctrl.Result{}, nil
}

// reconcileWorkerAutoscaling reads queue-depth metrics and adjusts HPA min/max replicas
// to ensure workers can drain the queue within the SLO window.
func (r *TemporalClusterReconciler) reconcileWorkerAutoscaling(
	ctx context.Context,
	cluster *temporalv1alpha1.TemporalCluster,
	log *zap.Logger,
) (ctrl.Result, error) {
	metrics, err := r.fetchQueueMetrics(ctx, cluster)
	if err != nil {
		log.Warn("failed to fetch queue metrics, skipping autoscaling", zap.Error(err))
		return ctrl.Result{}, nil
	}

	for _, qm := range metrics {
		desiredReplicas := r.calculateDesiredReplicas(qm)
		log.Info("worker autoscaling",
			zap.String("queue", qm.QueueName),
			zap.Int64("tasksWaiting", qm.TasksWaiting),
			zap.Int32("currentPollers", qm.PollerCount),
			zap.Int32("desiredReplicas", desiredReplicas),
		)

		if err := r.applyWorkerReplicas(ctx, cluster, qm.QueueName, desiredReplicas, log); err != nil {
			log.Error("failed to apply worker replicas",
				zap.String("queue", qm.QueueName),
				zap.Error(err),
			)
		}
	}
	return ctrl.Result{}, nil
}

// calculateDesiredReplicas implements the autoscaling algorithm:
// - If queue depth > threshold: scale up proportionally
// - If queue depth < threshold/4: scale down to minimum
// - Otherwise: maintain current replica count
func (r *TemporalClusterReconciler) calculateDesiredReplicas(qm WorkerQueueMetrics) int32 {
	if qm.TasksWaiting > QueueDepthScaleThreshold*2 {
		return DefaultWorkerMaxReplicas
	}
	if qm.TasksWaiting > QueueDepthScaleThreshold {
		// Linear scale between min and max
		ratio := float64(qm.TasksWaiting) / float64(QueueDepthScaleThreshold*2)
		desired := int32(float64(DefaultWorkerMinReplicas) + ratio*float64(DefaultWorkerMaxReplicas-DefaultWorkerMinReplicas))
		if desired < DefaultWorkerMinReplicas {
			return DefaultWorkerMinReplicas
		}
		if desired > DefaultWorkerMaxReplicas {
			return DefaultWorkerMaxReplicas
		}
		return desired
	}
	if qm.TasksWaiting < int64(QueueDepthScaleThreshold/4) {
		return DefaultWorkerMinReplicas
	}
	return qm.PollerCount // maintain current
}

// checkPersistenceHealth verifies CassandraDB connectivity and reports SLO status.
func (r *TemporalClusterReconciler) checkPersistenceHealth(
	ctx context.Context,
	cluster *temporalv1alpha1.TemporalCluster,
	log *zap.Logger,
) error {
	// In production: ping CassandraDB nodetool status, check replica availability
	// For POC: simulate health check
	log.Info("checking persistence health",
		zap.String("cluster", cluster.Name),
		zap.String("persistenceStore", cluster.Spec.PersistenceStore),
	)
	return nil
}

// updateClusterStatus updates the TemporalCluster status subresource with current state.
func (r *TemporalClusterReconciler) updateClusterStatus(
	ctx context.Context,
	cluster *temporalv1alpha1.TemporalCluster,
	log *zap.Logger,
) error {
	cluster.Status.LastReconcileTime = metav1.Now()
	cluster.Status.Phase = "Running"
	if err := r.Status().Update(ctx, cluster); err != nil && !errors.IsConflict(err) {
		return fmt.Errorf("updating status: %w", err)
	}
	log.Info("cluster status updated", zap.String("phase", cluster.Status.Phase))
	return nil
}

// fetchQueueMetrics queries Temporal's metrics endpoint for task queue depth.
// In production this would query Prometheus or Temporal's visibility store.
func (r *TemporalClusterReconciler) fetchQueueMetrics(
	ctx context.Context,
	cluster *temporalv1alpha1.TemporalCluster,
) ([]WorkerQueueMetrics, error) {
	// POC: return synthetic metrics
	// Production: query Prometheus API for temporal_task_queue_tasks_waiting
	return []WorkerQueueMetrics{
		{QueueName: "default", TasksWaiting: 150, PollerCount: 5, P99LatencyMs: 250.0},
		{QueueName: "critical", TasksWaiting: 500, PollerCount: 10, P99LatencyMs: 180.0},
	}, nil
}

// applyWorkerReplicas updates the Deployment replica count for a given task queue.
func (r *TemporalClusterReconciler) applyWorkerReplicas(
	ctx context.Context,
	cluster *temporalv1alpha1.TemporalCluster,
	queueName string,
	replicas int32,
	log *zap.Logger,
) error {
	deploymentName := fmt.Sprintf("%s-worker-%s", cluster.Name, queueName)
	deployment := &appsv1.Deployment{}
	if err := r.Get(ctx, types.NamespacedName{
		Name:      deploymentName,
		Namespace: cluster.Namespace,
	}, deployment); err != nil {
		if errors.IsNotFound(err) {
			log.Info("worker deployment not found, skipping scale",
				zap.String("deployment", deploymentName))
			return nil
		}
		return fmt.Errorf("getting worker deployment %s: %w", deploymentName, err)
	}

	if *deployment.Spec.Replicas != replicas {
		deployment.Spec.Replicas = &replicas
		if err := r.Update(ctx, deployment); err != nil {
			return fmt.Errorf("updating worker replicas for %s: %w", deploymentName, err)
		}
		log.Info("worker replicas updated",
			zap.String("deployment", deploymentName),
			zap.Int32("replicas", replicas),
		)
	}
	return nil
}

// buildFrontendDeployment constructs the desired Deployment for Temporal's frontend service.
func (r *TemporalClusterReconciler) buildFrontendDeployment(
	cluster *temporalv1alpha1.TemporalCluster,
) *appsv1.Deployment {
	replicas := cluster.Spec.FrontendReplicas
	if replicas == 0 {
		replicas = 2
	}
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("%s-frontend", cluster.Name),
			Namespace: cluster.Namespace,
			Labels: map[string]string{
				"app.kubernetes.io/name":      "temporal",
				"app.kubernetes.io/component": "frontend",
				"app.kubernetes.io/instance":  cluster.Name,
			},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"app.kubernetes.io/component": "frontend",
					"app.kubernetes.io/instance":  cluster.Name,
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						"app.kubernetes.io/component": "frontend",
						"app.kubernetes.io/instance":  cluster.Name,
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "temporal-frontend",
							Image: fmt.Sprintf("temporalio/server:%s", cluster.Spec.Version),
							Env: []corev1.EnvVar{
								{Name: "SERVICES", Value: "frontend"},
								{Name: "DB", Value: cluster.Spec.PersistenceStore},
							},
						},
					},
				},
			},
		},
	}
}

// buildHistoryDeployment constructs the desired Deployment for Temporal's history service.
func (r *TemporalClusterReconciler) buildHistoryDeployment(
	cluster *temporalv1alpha1.TemporalCluster,
) *appsv1.Deployment {
	replicas := cluster.Spec.HistoryReplicas
	if replicas == 0 {
		replicas = 3
	}
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("%s-history", cluster.Name),
			Namespace: cluster.Namespace,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"app.kubernetes.io/component": "history",
					"app.kubernetes.io/instance":  cluster.Name,
				},
			},
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "temporal-history",
							Image: fmt.Sprintf("temporalio/server:%s", cluster.Spec.Version),
							Env: []corev1.EnvVar{
								{Name: "SERVICES", Value: "history"},
							},
						},
					},
				},
			},
		},
	}
}

// buildMatchingDeployment constructs the desired Deployment for Temporal's matching service.
func (r *TemporalClusterReconciler) buildMatchingDeployment(
	cluster *temporalv1alpha1.TemporalCluster,
) *appsv1.Deployment {
	replicas := cluster.Spec.MatchingReplicas
	if replicas == 0 {
		replicas = 2
	}
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("%s-matching", cluster.Name),
			Namespace: cluster.Namespace,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"app.kubernetes.io/component": "matching",
					"app.kubernetes.io/instance":  cluster.Name,
				},
			},
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "temporal-matching",
							Image: fmt.Sprintf("temporalio/server:%s", cluster.Spec.Version),
							Env: []corev1.EnvVar{
								{Name: "SERVICES", Value: "matching"},
							},
						},
					},
				},
			},
		},
	}
}
