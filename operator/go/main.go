// The WorkerPool operator: runs a pool of JetStream workers per WorkerPool and scales it
// on the consumer backlog.
package main

import (
	"flag"
	"os"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	v1 "sad.upv.es/termproject/operator/api/v1alpha1"
	"sad.upv.es/termproject/operator/internal/controller"
)

func main() {
	var natsURL, metricsAddr, probeAddr string
	var leaderElect bool
	flag.StringVar(&natsURL, "nats-url", "nats://nats.nats:4222", "NATS server for the operator and its workers")
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "metrics endpoint; 0 disables it (see the :8080 pitfall)")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "liveness/readiness endpoint")
	flag.BoolVar(&leaderElect, "leader-elect", false, "only one replica reconciles at a time")
	opts := zap.Options{}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
	setupLog := ctrl.Log.WithName("setup")

	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = v1.AddToScheme(scheme)

	// Connect lazily: if NATS is down at start-up, the client keeps retrying in the background
	// and the reconciler reports Degraded meanwhile, instead of the operator crash-looping.
	nc, err := nats.Connect(natsURL, nats.Name("workerpool-operator"),
		nats.RetryOnFailedConnect(true), nats.MaxReconnects(-1), nats.ReconnectWait(time.Second))
	if err != nil {
		setupLog.Error(err, "nats connect")
		os.Exit(1)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		setupLog.Error(err, "jetstream")
		os.Exit(1)
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         leaderElect,
		LeaderElectionID:       "workerpool.project.sad.upv.es",
	})
	if err != nil {
		setupLog.Error(err, "manager")
		os.Exit(1)
	}
	r := &controller.WorkerPoolReconciler{
		Client:   mgr.GetClient(),
		JS:       js,
		NATSURL:  natsURL,
		Recorder: mgr.GetEventRecorder("workerpool-operator"),
	}
	if err := r.SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "controller")
		os.Exit(1)
	}
	_ = mgr.AddHealthzCheck("healthz", healthz.Ping)
	_ = mgr.AddReadyzCheck("readyz", healthz.Ping)

	setupLog.Info("starting", "nats", natsURL, "leaderElect", leaderElect)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "manager exited")
		os.Exit(1)
	}
}
