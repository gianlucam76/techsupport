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

	helper, err := patch.NewHelper(techsupport, r.Client)
	if err != nil {
		return reconcile.Result{}, errors.Wrap(err, "failed to init patch helper")
	}

	// Always close the scope when exiting this function so we can persist any ClusterProfile
	// changes.
	defer func() {
		if err := helper.Patch(ctx, techsupport); err != nil {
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
		logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to evaluate hash: %v", err))
		techsupport.Status.Hash = nil
		r.setFailureMessage(techsupport, err)
		return reconcile.Result{Requeue: true, RequeueAfter: requeueAfter}
	}
	hash := techsupport.Status.Hash

	isConfigSame := reflect.DeepEqual(hash, currentHash)
	if isConfigSame {
		logger.V(logs.LogDebug).Info("configuration has not changed")
		r.processResult(techsupport, logger)
	} else {
		logger.V(logs.LogDebug).Info("configuration has changed")
	}

	// if LastRunTime is set, look at LastRunStatus and take action based on that.
	// - if LastRunStatus is not set or is CollectionStatusFailed => requeue collection and reconciliation
	// - if LastRunStatus is CollectionStatusCollected => no-op
	// - if LastRunStatus is CollectionStatusInProgress => wait for result => requeue reconciliation
	collectorClient := collector.GetClient()
	if techsupport.Status.LastRunTime != nil {
		if techsupport.Status.LastRunStatus == nil ||
			*techsupport.Status.LastRunStatus == libsveltosv1beta1.CollectionStatusFailed {

			_ = collectorClient.Collect(ctx, techsupport.Name)
			return reconcile.Result{Requeue: true, RequeueAfter: requeueAfter}
		} else if *techsupport.Status.LastRunStatus == libsveltosv1beta1.CollectionStatusInProgress {
			return reconcile.Result{Requeue: true, RequeueAfter: requeueAfter}
		}
	}

	// Consider whether techsupport should be scheduled now (OnDemand is true or now is past NextScheduledTime)
	now := time.Now()
	nextRun, err := r.schedule(ctx, techsupport, logger)
	if err != nil {
		logger.V(logs.LogInfo).Info("failed to get next run. Err: %v", err)
		return reconcile.Result{Requeue: true, RequeueAfter: requeueAfter}
	}

	// we just triggered collection. Always reset onDemand to false
	techsupport.Spec.OnDemand = false
	techsupport.Status.Hash = currentHash

	logger.V(logs.LogInfo).Info("reconcile techsupport succeeded")
	if nextRun != nil {
		return ctrl.Result{RequeueAfter: nextRun.Sub(now)}
	}

	return reconcile.Result{}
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

// processResult get result from collector and update lastRunStatus and FailureMessage
func (r *TechsupportReconciler) processResult(techsupport *libsveltosv1beta1.Techsupport,
	logger logr.Logger) {

	collectorClient := collector.GetClient()

	result := collectorClient.GetResult(techsupport.Name)
	if result.Err != nil {
		logger.V(logs.LogInfo).Info("techsupport collection error: %v", result.Err)
		r.setFailureMessage(techsupport, result.Err)
	}

	switch result.ResultStatus {
	case collector.Collected:
		logger.V(logs.LogInfo).Info("techsupport collected")
		status := libsveltosv1beta1.CollectionStatusCollected
		techsupport.Status.FailureMessage = nil
		techsupport.Status.LastRunStatus = &status
	case collector.InProgress:
		logger.V(logs.LogInfo).Info("techsupport is in-progress")
		status := libsveltosv1beta1.CollectionStatusInProgress
		techsupport.Status.LastRunStatus = &status
	case collector.Failed:
		logger.V(logs.LogInfo).Info("techsupport failed.")
		status := libsveltosv1beta1.CollectionStatusFailed
		techsupport.Status.LastRunStatus = &status
		if result.Err != nil {
			failureMsg := result.Err.Error()
			techsupport.Status.FailureMessage = &failureMsg
		}
	case collector.Unavailable:
		logger.V(logs.LogInfo).Info("techsupport result unavailable.")
		techsupport.Status.FailureMessage = nil
		techsupport.Status.LastRunStatus = nil
	}
}

func (r *TechsupportReconciler) getHash(ctx context.Context, techsupport *libsveltosv1beta1.Techsupport,
) ([]byte, error) {

	h := sha256.New()
	var config string
	config += render.AsCode(techsupport.Spec)

	collectorClient := collector.GetClient()
	for i := range techsupport.Spec.DeliveryMethods {
		notification := &techsupport.Spec.DeliveryMethods[i]
		secret, err := collectorClient.GetSecret(ctx, notification)
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return nil, err
			} else {
				continue
			}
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

func (r *TechsupportReconciler) schedule(ctx context.Context, techsupport *libsveltosv1beta1.Techsupport,
	logger logr.Logger) (*metav1.Time, error) {

	newLastRunTime := techsupport.Status.LastRunTime

	// If techsupport SchedulingConfig is set, find next time techsupport should be collected
	now := time.Now()
	nextRun, err := getNextScheduleTime(techsupport, now)
	if err != nil {
		logger.V(logs.LogInfo).Info("failed to get next run. Err: %v", err)
		return nil, err
	}

	var newNextScheduleTime *metav1.Time
	if techsupport.Status.NextScheduleTime == nil {
		logger.V(logs.LogInfo).Info("set NextScheduleTime")
		newNextScheduleTime = nextRun
	} else {
		if shouldSchedule(techsupport, logger) {
			logger.V(logs.LogInfo).Info("queuing collection job")
			collectorClient := collector.GetClient()
			err = collectorClient.Collect(ctx, techsupport.Name)
			if err != nil {
				return nil, err
			}
			newLastRunTime = &metav1.Time{Time: now}
		}

		newNextScheduleTime = nextRun
	}

	techsupport.Status.LastRunTime = newLastRunTime
	techsupport.Status.NextScheduleTime = newNextScheduleTime

	return nextRun, nil
}
