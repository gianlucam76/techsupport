/*
Copyright 2024. projectsveltos.io. All rights reserved.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"crypto/sha256"
	"fmt"
	"reflect"
	"time"

	"github.com/gdexlab/go-render/render"
	"github.com/go-logr/logr"
	"github.com/pkg/errors"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/cluster-api/util/patch"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	logs "github.com/projectsveltos/libsveltos/lib/logsettings"
	"github.com/projectsveltos/techsupport/internal/collector"
)

const (
	// requeueAfter is how long to wait before checking again to see if techsupport has been collected
	requeueAfter = 20 * time.Second
)

// TechsupportReconciler reconciles a Techsupport object
type TechsupportReconciler struct {
	client.Client
	Scheme               *runtime.Scheme
	ConcurrentReconciles int
}

//+kubebuilder:rbac:groups=lib.projectsveltos.io,resources=techsupports,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=lib.projectsveltos.io,resources=techsupports/status,verbs=get;update;patch
//+kubebuilder:rbac:groups=lib.projectsveltos.io,resources=techsupports/finalizers,verbs=update
//+kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
//+kubebuilder:rbac:groups="*",resources="*",verbs=get;list;watch

func (r *TechsupportReconciler) Reconcile(ctx context.Context, req ctrl.Request) (_ ctrl.Result, reterr error) {
	logger := log.FromContext(ctx)

	techsupport := &libsveltosv1beta1.Techsupport{}
	if err := r.Get(ctx, req.NamespacedName, techsupport); err != nil {
		if apierrors.IsNotFound(err) {
			return reconcile.Result{}, nil
		}
		logger.Error(err, "Failed to fetch Techsupport")
		return reconcile.Result{}, fmt.Errorf("failed to fetch Techsupport %s: %w", req.NamespacedName, err)
	}

	logger = logger.WithValues("techsupport", techsupport.Name)

	// Always close the scope when exiting this function so we can persist any ClusterProfile
	// changes.
	defer func() {
		if err := r.patchObject(ctx, techsupport); err != nil {
			reterr = err
		}
	}()

	if !techsupport.DeletionTimestamp.IsZero() {
		return reconcile.Result{}, nil
	}

	return r.reconcileTechsupportNormal(ctx, techsupport, logger), nil
}

func (r *TechsupportReconciler) reconcileTechsupportNormal(ctx context.Context,
	techsupport *libsveltosv1beta1.Techsupport, logger logr.Logger) reconcile.Result {

	logger.V(logs.LogInfo).Info("reconcileTechsupportNormal")

	// Get hash of current configuration (at this very precise moment)
	currentHash, err := r.getHash(ctx, techsupport)
	if err != nil {
		r.setFailureMessage(techsupport, err)
		return reconcile.Result{Requeue: true, RequeueAfter: requeueAfter}
	}
	hash := techsupport.Status.Hash

	isConfigSame := reflect.DeepEqual(hash, currentHash)
	if isConfigSame {
		return r.processResult(ctx, techsupport, logger)
	}

	// if here, collect again since configuration has changed.
	logger.V(logs.LogDebug).Info("configuration has changed")
	collectorClient := collector.GetClient()
	err = collectorClient.Collect(ctx, techsupport.Name)
	if err != nil {
		return reconcile.Result{Requeue: true, RequeueAfter: requeueAfter}
	}
	techsupport.Status.Hash = currentHash

	logger.V(logs.LogInfo).Info("reconcile techsupport succeeded")
	// Requeue so to check result
	return reconcile.Result{Requeue: true, RequeueAfter: requeueAfter}
}

// SetupWithManager sets up the controller with the Manager.
func (r *TechsupportReconciler) SetupWithManager(mgr ctrl.Manager) error {
	_, err := ctrl.NewControllerManagedBy(mgr).
		For(&libsveltosv1beta1.Techsupport{}).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: r.ConcurrentReconciles,
		}).
		Build(r)
	if err != nil {
		return errors.Wrap(err, "error creating controller")
	}

	return nil
}

func (r *TechsupportReconciler) patchObject(ctx context.Context, techsupport *libsveltosv1beta1.Techsupport) error {
	helper, err := patch.NewHelper(techsupport, r.Client)
	if err != nil {
		return errors.Wrap(err, "failed to init patch helper")
	}

	return helper.Patch(ctx, techsupport)
}

func (r *TechsupportReconciler) processResult(ctx context.Context, techsupport *libsveltosv1beta1.Techsupport,
	logger logr.Logger) reconcile.Result {

	collectorClient := collector.GetClient()

	result := collectorClient.GetResult(techsupport.Name)
	if result.Err != nil {
		logger.V(logs.LogInfo).Info("techsupport collection error: %v", result.Err)
		r.setFailureMessage(techsupport, result.Err)
	}

	switch result.ResultStatus {
	case collector.Collected:
		logger.V(logs.LogInfo).Info("techsupport collected")
		now := metav1.NewTime(time.Now())
		techsupport.DeletionTimestamp = &now
		if controllerutil.ContainsFinalizer(techsupport, libsveltosv1beta1.TechsupportFinalizer) {
			controllerutil.RemoveFinalizer(techsupport, libsveltosv1beta1.TechsupportFinalizer)
		}
	case collector.InProgress:
		logger.V(logs.LogInfo).Info("techsupport is in-progress")
		return reconcile.Result{Requeue: true, RequeueAfter: requeueAfter}
	case collector.Failed:
		logger.V(logs.LogInfo).Info("techsupport failed. Requeue for collection")
		_ = collectorClient.Collect(ctx, techsupport.Name)
		return reconcile.Result{Requeue: true, RequeueAfter: requeueAfter}
	case collector.Unavailable:
		logger.V(logs.LogInfo).Info("techsupport result unavailable. Requeue for collection")
		_ = collectorClient.Collect(ctx, techsupport.Name)
		return reconcile.Result{Requeue: true, RequeueAfter: requeueAfter}
	}

	return reconcile.Result{}
}

func (r *TechsupportReconciler) getHash(ctx context.Context, techsupport *libsveltosv1beta1.Techsupport,
) ([]byte, error) {

	h := sha256.New()
	var config string
	config += render.AsCode(techsupport.Spec)

	collectorClient := collector.GetClient()
	for i := range techsupport.Spec.Notifications {
		notification := &techsupport.Spec.Notifications[i]
		secret, err := collectorClient.GetSecret(ctx, notification)
		if err != nil {
			return nil, err
		}
		config += render.AsCode(secret.Data)
	}

	h.Write([]byte(config))
	return h.Sum(nil), nil
}

func (r *TechsupportReconciler) setFailureMessage(techsupport *libsveltosv1beta1.Techsupport, err error) {
	errorMsg := err.Error()
	techsupport.Status.FailureMessage = &errorMsg
}
