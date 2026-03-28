/*
Package v1alpha1 defines the custom resource types for Temporal infrastructure management.

Custom Resources:
  - TemporalCluster: manages a complete Temporal server deployment
  - CassandraRing: manages a CassandraDB ring for use as Temporal's persistence store
*/
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// GroupVersion is the group and version for Temporal infrastructure CRDs.
var GroupVersion = schema.GroupVersion{
	Group:   "temporal.io",
	Version: "v1alpha1",
}

// AddToScheme adds the types in this group to the given scheme.
func AddToScheme(scheme *runtime.Scheme) error {
	scheme.AddKnownTypes(GroupVersion,
		&TemporalCluster{},
		&TemporalClusterList{},
		&CassandraRing{},
		&CassandraRingList{},
	)
	metav1.AddToGroupVersion(scheme, GroupVersion)
	return nil
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Version",type=string,JSONPath=`.spec.version`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// TemporalCluster is the Schema for the temporalclusters API.
// It represents a complete Temporal server deployment managed by this operator.
type TemporalCluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   TemporalClusterSpec   `json:"spec,omitempty"`
	Status TemporalClusterStatus `json:"status,omitempty"`
}

// TemporalClusterSpec defines the desired state of a Temporal cluster.
type TemporalClusterSpec struct {
	// Version is the Temporal server Docker image tag to deploy.
	// +kubebuilder:default="1.24.0"
	Version string `json:"version"`

	// PersistenceStore specifies the backend database type.
	// +kubebuilder:validation:Enum=cassandra;postgres;mysql
	// +kubebuilder:default="cassandra"
	PersistenceStore string `json:"persistenceStore"`

	// CassandraRef references the CassandraRing CR to use as the persistence backend.
	// Required when PersistenceStore is "cassandra".
	// +optional
	CassandraRef *ResourceRef `json:"cassandraRef,omitempty"`

	// PostgresRef references a PostgreSQL connection secret for the visibility store.
	// +optional
	PostgresRef *ResourceRef `json:"postgresRef,omitempty"`

	// FrontendReplicas is the desired number of Temporal frontend service pods.
	// +kubebuilder:default=2
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10
	FrontendReplicas int32 `json:"frontendReplicas,omitempty"`

	// HistoryReplicas is the desired number of Temporal history service pods.
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=20
	HistoryReplicas int32 `json:"historyReplicas,omitempty"`

	// MatchingReplicas is the desired number of Temporal matching service pods.
	// +kubebuilder:default=2
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10
	MatchingReplicas int32 `json:"matchingReplicas,omitempty"`

	// WorkerQueues defines task queues and their worker autoscaling policies.
	// +optional
	WorkerQueues []WorkerQueueSpec `json:"workerQueues,omitempty"`

	// Namespaces is the list of Temporal namespaces to create and manage.
	// +optional
	Namespaces []NamespaceSpec `json:"namespaces,omitempty"`

	// Observability configures Prometheus metrics and tracing.
	// +optional
	Observability *ObservabilitySpec `json:"observability,omitempty"`
}

// WorkerQueueSpec defines autoscaling policy for a Temporal task queue.
type WorkerQueueSpec struct {
	// Name is the Temporal task queue name.
	Name string `json:"name"`

	// MinReplicas is the minimum number of worker pods for this queue.
	// +kubebuilder:default=2
	MinReplicas int32 `json:"minReplicas,omitempty"`

	// MaxReplicas is the maximum number of worker pods for this queue.
	// +kubebuilder:default=20
	MaxReplicas int32 `json:"maxReplicas,omitempty"`

	// ScaleUpThreshold triggers scale-up when task queue depth exceeds this value.
	// +kubebuilder:default=100
	ScaleUpThreshold int64 `json:"scaleUpThreshold,omitempty"`

	// P99LatencySLOMs is the target P99 workflow task latency in milliseconds.
	// +kubebuilder:default=500
	P99LatencySLOMs int64 `json:"p99LatencySLOMs,omitempty"`
}

// NamespaceSpec defines a Temporal namespace with isolation settings.
type NamespaceSpec struct {
	// Name is the Temporal namespace name.
	Name string `json:"name"`

	// RetentionDays is the workflow history retention period.
	// +kubebuilder:default=30
	RetentionDays int32 `json:"retentionDays,omitempty"`

	// ResourceQuota limits CPU and memory for workflows in this namespace.
	// +optional
	ResourceQuota *NamespaceQuota `json:"resourceQuota,omitempty"`
}

// NamespaceQuota defines resource limits for a Temporal namespace.
type NamespaceQuota struct {
	// MaxWorkflowsPerSecond limits the rate of new workflow executions.
	// +kubebuilder:default=1000
	MaxWorkflowsPerSecond int64 `json:"maxWorkflowsPerSecond,omitempty"`

	// MaxActivitiesPerSecond limits the rate of activity executions.
	// +kubebuilder:default=5000
	MaxActivitiesPerSecond int64 `json:"maxActivitiesPerSecond,omitempty"`
}

// ObservabilitySpec configures monitoring for the Temporal cluster.
type ObservabilitySpec struct {
	// PrometheusEnabled enables Prometheus metrics scraping.
	// +kubebuilder:default=true
	PrometheusEnabled bool `json:"prometheusEnabled,omitempty"`

	// TracingEnabled enables OpenTelemetry distributed tracing.
	// +kubebuilder:default=true
	TracingEnabled bool `json:"tracingEnabled,omitempty"`

	// OTELCollectorEndpoint is the OTLP endpoint for trace export.
	// +optional
	OTELCollectorEndpoint string `json:"otelCollectorEndpoint,omitempty"`
}

// ResourceRef is a reference to another Kubernetes resource.
type ResourceRef struct {
	// Name is the resource name.
	Name string `json:"name"`
	// Namespace is the resource namespace. Defaults to the same namespace.
	// +optional
	Namespace string `json:"namespace,omitempty"`
}

// TemporalClusterStatus defines the observed state of a TemporalCluster.
type TemporalClusterStatus struct {
	// Phase is the current lifecycle phase of the cluster.
	// +kubebuilder:validation:Enum=Pending;Initializing;Running;Degraded;Upgrading;Failed
	Phase string `json:"phase,omitempty"`

	// ReadyReplicas is the number of ready pods across all Temporal services.
	ReadyReplicas int32 `json:"readyReplicas,omitempty"`

	// Conditions records the conditions that determine cluster health.
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// LastReconcileTime is when the operator last reconciled this resource.
	LastReconcileTime metav1.Time `json:"lastReconcileTime,omitempty"`

	// PersistenceHealthy is true when the persistence backend is accessible.
	PersistenceHealthy bool `json:"persistenceHealthy,omitempty"`
}

// +kubebuilder:object:root=true

// TemporalClusterList contains a list of TemporalCluster resources.
type TemporalClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []TemporalCluster `json:"items"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Nodes",type=integer,JSONPath=`.status.totalNodes`
// +kubebuilder:printcolumn:name="Up",type=integer,JSONPath=`.status.upNodes`
// +kubebuilder:printcolumn:name="Down",type=integer,JSONPath=`.status.downNodes`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// CassandraRing is the Schema for the cassandrarings API.
// It represents a CassandraDB ring used as Temporal's persistence backend.
type CassandraRing struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   CassandraRingSpec   `json:"spec,omitempty"`
	Status CassandraRingStatus `json:"status,omitempty"`
}

// CassandraRingSpec defines the desired state of a CassandraDB ring.
type CassandraRingSpec struct {
	// NodesPerAZ is the desired number of Cassandra nodes per availability zone.
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10
	NodesPerAZ int32 `json:"nodesPerAZ"`

	// AvailabilityZones lists the AZs across which to spread the ring.
	// +kubebuilder:validation:MinItems=1
	AvailabilityZones []string `json:"availabilityZones"`

	// ReplicationFactor is the Cassandra replication factor for the temporal keyspace.
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=1
	ReplicationFactor int32 `json:"replicationFactor"`

	// ConsistencyLevel is the default read/write consistency level.
	// +kubebuilder:validation:Enum=ONE;QUORUM;LOCAL_QUORUM;ALL
	// +kubebuilder:default="LOCAL_QUORUM"
	ConsistencyLevel string `json:"consistencyLevel"`

	// StorageClass is the Kubernetes StorageClass for Cassandra data volumes.
	// +kubebuilder:default="gp3"
	StorageClass string `json:"storageClass"`

	// StorageSizeGi is the size of each Cassandra data volume in GiB.
	// +kubebuilder:default=500
	StorageSizeGi int32 `json:"storageSizeGi"`

	// ColdTier configures automated migration of old data to object storage.
	// +optional
	ColdTier *ColdTierSpec `json:"coldTier,omitempty"`

	// Compaction configures the automated SSTable compaction schedule.
	// +optional
	Compaction *CompactionSpec `json:"compaction,omitempty"`

	// Image is the Cassandra Docker image to use.
	// +kubebuilder:default="cassandra:4.1"
	Image string `json:"image,omitempty"`
}

// ColdTierSpec configures S3-backed cold storage for old workflow history.
type ColdTierSpec struct {
	// Enabled activates cold tier migration.
	Enabled bool `json:"enabled"`

	// S3Bucket is the target S3 bucket for cold workflow history archives.
	S3Bucket string `json:"s3Bucket"`

	// AgeDays is the age threshold in days. Data older than this is migrated.
	// +kubebuilder:default=30
	AgeDays int32 `json:"ageDays"`

	// RetentionDays is how long to keep data in S3 before deletion.
	// +kubebuilder:default=365
	RetentionDays int32 `json:"retentionDays"`
}

// CompactionSpec configures the SSTable compaction schedule.
type CompactionSpec struct {
	// WindowStartHour is the UTC hour when compaction may begin (0-23).
	// +kubebuilder:default=2
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=23
	WindowStartHour int32 `json:"windowStartHour"`

	// WindowEndHour is the UTC hour when compaction must stop (0-23).
	// +kubebuilder:default=6
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=23
	WindowEndHour int32 `json:"windowEndHour"`

	// Strategy is the Cassandra compaction strategy.
	// +kubebuilder:validation:Enum=STCS;LCS;TWCS
	// +kubebuilder:default="TWCS"
	Strategy string `json:"strategy"`
}

// CassandraRingStatus defines the observed state of a CassandraRing.
type CassandraRingStatus struct {
	// Phase is the current lifecycle phase of the ring.
	// +kubebuilder:validation:Enum=Initializing;Healthy;Degraded;Recovering;Failed
	Phase string `json:"phase,omitempty"`

	// TotalNodes is the total number of Cassandra nodes in the ring.
	TotalNodes int32 `json:"totalNodes,omitempty"`

	// UpNodes is the number of nodes in Up/Normal state.
	UpNodes int32 `json:"upNodes,omitempty"`

	// DownNodes is the number of nodes in Down state.
	DownNodes int32 `json:"downNodes,omitempty"`

	// UnderReplicated is true when fewer nodes are up than the replication factor.
	UnderReplicated bool `json:"underReplicated,omitempty"`

	// LastCompactionTime is when the last compaction job completed.
	// +optional
	LastCompactionTime *metav1.Time `json:"lastCompactionTime,omitempty"`

	// ColdTierStats reports the last cold tier migration results.
	// +optional
	ColdTierStats *ColdTierStats `json:"coldTierStats,omitempty"`

	// LastReconcileTime is when the operator last reconciled this resource.
	LastReconcileTime metav1.Time `json:"lastReconcileTime,omitempty"`
}

// ColdTierStats holds statistics from the most recent cold tier migration run.
type ColdTierStats struct {
	// LastRunTime is when the migration last ran.
	LastRunTime metav1.Time `json:"lastRunTime"`

	// RowsMigrated is the number of workflow history rows moved to S3.
	RowsMigrated int64 `json:"rowsMigrated"`

	// BytesMigrated is the total bytes migrated to S3.
	BytesMigrated int64 `json:"bytesMigrated"`

	// S3Prefix is the S3 key prefix used in the last migration.
	S3Prefix string `json:"s3Prefix"`
}

// +kubebuilder:object:root=true

// CassandraRingList contains a list of CassandraRing resources.
type CassandraRingList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []CassandraRing `json:"items"`
}
