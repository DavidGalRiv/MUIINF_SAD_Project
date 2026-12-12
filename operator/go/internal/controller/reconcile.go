package controller

import (
	"context"

	"github.com/nats-io/nats.go/jetstream"
	ctrl "sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/recorder"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "sad.upv.es/termproject/operator/api/v1alpha1"
)

// TODO(RBAC): one +kubebuilder:rbac marker per resource the operator touches, with only the
// verbs it really uses. `make generate` turns them into config/rbac/role.yaml.

type WorkerPoolReconciler struct {
	client.Client
	JS       jetstream.JetStream // connected in main.go; keeps reconnecting by itself
	NATSURL  string              // what the workers must be told to connect to
	Recorder recorder.EventRecorder
}

func (r *WorkerPoolReconciler) SetupWithManager(mgr manager.Manager) error {
	return ctrl.ControllerManagedBy(mgr).
		For(&v1.WorkerPool{}).
		// TODO(drift): which other kind must wake this controller up when it changes?
		Complete(r)
}

// Reconcile is called with the name of ONE WorkerPool whenever something about it may have
// changed — or because you asked to be called again (RequeueAfter). It must make the world
// match spec from scratch every time: you are not told WHAT changed, and you must not need
// to know.
func (r *WorkerPoolReconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	var wp v1.WorkerPool
	if err := r.Get(ctx, req.NamespacedName, &wp); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	log.FromContext(ctx).Info("reconcile", "pool", req.NamespacedName)

	// TODO(finalizer): the JetStream consumer lives outside Kubernetes, so the garbage
	// collector cannot delete it. What must happen before the pool is allowed to disappear,
	// and what if NATS is down at that moment?

	// TODO(consumer): make the durable consumer exist (name and settings: api/CONTRACT.md)
	// and read its backlog. Distinguish "NATS unreachable" from "NATS said no".

	// TODO(scaling): decide the pool size. Write the decision as a function of (spec,
	// previous status, backlog, now) only — then it survives restarts and is easy to test.

	// TODO(deployment): make the <pool>-workers Deployment match the decision, owned by the
	// pool. controllerutil.CreateOrUpdate helps; mind fields the API server defaults.

	// TODO(status): conditions, observedGeneration — and write status only when it changed.

	return reconcile.Result{}, nil // TODO(polling): the backlog changes without any event
}
