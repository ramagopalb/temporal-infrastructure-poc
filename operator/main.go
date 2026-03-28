/*
Package main implements a Kubernetes operator for managing Temporal cluster infrastructure.

The operator watches two custom resources:
  - TemporalCluster: manages Temporal server deployment and worker autoscaling
  - CassandraRing: manages CassandraDB ring topology, node replacement, and compaction scheduling

This operator is designed for the Temporal Cloud Data Store (CDS) team use case —
increasing reliability, scalability, and reducing COGS for Cloud Temporal deployments.
*/
package main

import (
	"context"
	"flag"
	"os"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"

	temporalv1alpha1 "github.com/ramagopalb/temporal-infrastructure-poc/operator/api/v1alpha1"
	"github.com/ramagopalb/temporal-infrastructure-poc/operator/controller"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(temporalv1alpha1.AddToScheme(scheme))
}

// Config holds operator configuration from flags/env vars.
type Config struct {
	MetricsAddr          string
	ProbeAddr            string
	EnableLeaderElection bool
	SyncPeriod           time.Duration
	MaxConcurrentWorkers int
	CassandraNamespace   string
	S3ColdTierBucket     string
	ColdTierAgeDays      int
}

func parseConfig() Config {
	cfg := Config{}
	flag.StringVar(&cfg.MetricsAddr, "metrics-bind-address", ":8080",
		"The address the metric endpoint binds to.")
	flag.StringVar(&cfg.ProbeAddr, "health-probe-bind-address", ":8081",
		"The address the probe endpoint binds to.")
	flag.BoolVar(&cfg.EnableLeaderElection, "leader-elect", true,
		"Enable leader election for controller manager.")
	flag.DurationVar(&cfg.SyncPeriod, "sync-period", 30*time.Second,
		"How frequently to reconcile resources even if no events are received.")
	flag.IntVar(&cfg.MaxConcurrentWorkers, "max-concurrent-reconciles", 5,
		"Maximum number of concurrent reconcile loops per controller.")
	flag.StringVar(&cfg.CassandraNamespace, "cassandra-namespace", "temporal",
		"Kubernetes namespace where CassandraDB pods run.")
	flag.StringVar(&cfg.S3ColdTierBucket, "s3-cold-tier-bucket", "",
		"S3 bucket name for CassandraDB cold tier storage.")
	flag.IntVar(&cfg.ColdTierAgeDays, "cold-tier-age-days", 30,
		"Age in days after which workflow history is migrated to cold tier.")
	flag.Parse()
	return cfg
}

func buildLogger() *zap.Logger {
	encoderCfg := zap.NewProductionEncoderConfig()
	encoderCfg.EncodeTime = zapcore.ISO8601TimeEncoder
	config := zap.Config{
		Level:            zap.NewAtomicLevelAt(zap.InfoLevel),
		Development:      false,
		Encoding:         "json",
		EncoderConfig:    encoderCfg,
		OutputPaths:      []string{"stdout"},
		ErrorOutputPaths: []string{"stderr"},
	}
	logger, err := config.Build()
	if err != nil {
		panic("failed to build logger: " + err.Error())
	}
	return logger
}

func main() {
	cfg := parseConfig()
	logger := buildLogger()
	defer func() { _ = logger.Sync() }()

	ctrl.SetLogger(zapLogger{logger: logger})

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		MetricsBindAddress:     cfg.MetricsAddr,
		Port:                   9443,
		HealthProbeBindAddress: cfg.ProbeAddr,
		LeaderElection:         cfg.EnableLeaderElection,
		LeaderElectionID:       "temporal-infrastructure-operator.temporal.io",
		SyncPeriod:             &cfg.SyncPeriod,
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	// Register TemporalCluster controller
	temporalCtrl := &controller.TemporalClusterReconciler{
		Client:               mgr.GetClient(),
		Scheme:               mgr.GetScheme(),
		MaxConcurrentWorkers: cfg.MaxConcurrentWorkers,
		Logger:               logger.Named("TemporalCluster"),
	}
	if err = temporalCtrl.SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "TemporalCluster")
		os.Exit(1)
	}

	// Register CassandraRing controller
	cassandraCtrl := &controller.CassandraNodeReconciler{
		Client:           mgr.GetClient(),
		Scheme:           mgr.GetScheme(),
		Namespace:        cfg.CassandraNamespace,
		S3Bucket:         cfg.S3ColdTierBucket,
		ColdTierAgeDays:  cfg.ColdTierAgeDays,
		Logger:           logger.Named("CassandraRing"),
	}
	if err = cassandraCtrl.SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "CassandraRing")
		os.Exit(1)
	}

	// Health checks
	if err = mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err = mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("starting temporal-infrastructure-operator",
		"metricsAddr", cfg.MetricsAddr,
		"leaderElection", cfg.EnableLeaderElection,
		"syncPeriod", cfg.SyncPeriod,
		"coldTierAgeDays", cfg.ColdTierAgeDays,
	)

	if err = mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}

// zapLogger adapts zap.Logger to controller-runtime's logr.Logger interface.
type zapLogger struct {
	logger *zap.Logger
}

func (z zapLogger) Info(msg string, keysAndValues ...interface{}) {
	z.logger.Sugar().Infow(msg, keysAndValues...)
}

func (z zapLogger) Error(err error, msg string, keysAndValues ...interface{}) {
	z.logger.Sugar().Errorw(msg, append(keysAndValues, "error", err)...)
}

func (z zapLogger) Enabled() bool { return true }

func (z zapLogger) V(level int) logSink { return logSink{logger: z.logger, level: level} }

func (z zapLogger) WithValues(keysAndValues ...interface{}) logSink {
	return logSink{logger: z.logger.Sugar().With(keysAndValues...).Desugar()}
}

func (z zapLogger) WithName(name string) logSink {
	return logSink{logger: z.logger.Named(name)}
}

// logSink satisfies logr.LogSink
type logSink struct {
	logger *zap.Logger
	level  int
}

func (l logSink) Init(_ interface{})                                      {}
func (l logSink) Enabled(_ int) bool                                      { return true }
func (l logSink) Info(_ int, msg string, kv ...interface{})               { l.logger.Sugar().Infow(msg, kv...) }
func (l logSink) Error(err error, msg string, kv ...interface{})          { l.logger.Sugar().Errorw(msg, append(kv, "error", err)...) }
func (l logSink) WithValues(kv ...interface{}) logSink                    { return logSink{logger: l.logger.Sugar().With(kv...).Desugar()} }
func (l logSink) WithName(name string) logSink                            { return logSink{logger: l.logger.Named(name)} }

// ensure corev1 is referenced (used by controllers)
var _ = corev1.Pod{}
var _ = context.Background()
