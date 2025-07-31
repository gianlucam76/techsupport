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

package collector

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	"github.com/projectsveltos/libsveltos/lib/clusterproxy"
	logs "github.com/projectsveltos/libsveltos/lib/logsettings"
)

func (c *Collector) processRequests(ctx context.Context, i int, logger logr.Logger) {
	id := i
	var techsupport *string

	logger.V(logs.LogDebug).Info(fmt.Sprintf("started worker %d", id))

	for {
		if techsupport != nil {
			l := logger.WithValues("techsupport", *techsupport)
			// Get error only from getIsCleanupFromKey as same key is always used
			l.V(logs.LogDebug).Info(fmt.Sprintf("worker: %d processing techSupport instance %s", id, *techsupport))
			start := time.Now()
			err := c.collectTechsupport(ctx, *techsupport, logger)
			c.storeResult(*techsupport, err, logger)
			elapsed := time.Since(start)
			l.V(logs.LogDebug).Info(fmt.Sprintf("time taken: %s", elapsed))
		}
		techsupport = nil
		select {
		case <-time.After(1 * time.Second):
			c.mu.Lock()
			if len(c.jobQueue) > 0 {
				// take a techsupport instance from queue and remove it from queue
				techsupport = &c.jobQueue[0]
				c.jobQueue = c.jobQueue[1:]
				l := logger.WithValues("techsupport", *techsupport)
				l.V(logs.LogDebug).Info("take from jobQueue")
				// Add to inProgress
				l.V(logs.LogDebug).Info("add to inProgress")
				c.inProgress = append(c.inProgress, *techsupport)
				// If present remove from dirty
				for i := range c.dirty {
					if c.dirty[i] == *techsupport {
						l.V(logs.LogDebug).Info("remove from dirty")
						c.dirty = removeFromSlice(c.dirty, i)
						break
					}
				}
			}
			c.mu.Unlock()
		case <-ctx.Done():
			logger.V(logs.LogDebug).Info("context canceled")
			return
		}
	}
}

func removeFromSlice(s []string, i int) []string {
	s[i] = s[len(s)-1]
	return s[:len(s)-1]
}

func (c *Collector) storeResult(techsupportName string, err error, logger logr.Logger) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Remove from inProgress
	for i := range c.inProgress {
		if c.inProgress[i] != techsupportName {
			continue
		}
		logger.V(logs.LogVerbose).Info("remove from inProgress")
		c.inProgress = removeFromSlice(c.inProgress, i)
		break
	}

	if err != nil {
		logger.V(logs.LogDebug).Info(fmt.Sprintf("added to result with err %s", err.Error()))
	} else {
		logger.V(logs.LogDebug).Info("added to result")
	}
	c.results[techsupportName] = err

	// if key is in dirty, remove from there and push to jobQueue
	for i := range c.dirty {
		if c.dirty[i] != techsupportName {
			continue
		}
		logger.V(logs.LogVerbose).Info("add to jobQueue")
		c.jobQueue = append(c.jobQueue, techsupportName)
		logger.V(logs.LogVerbose).Info("remove from dirty")
		c.dirty = removeFromSlice(c.dirty, i)
		logger.V(logs.LogVerbose).Info("remove result")
		delete(c.results, techsupportName)
		break
	}
}

func (c *Collector) collectTechsupport(ctx context.Context, techsupportName string,
	logger logr.Logger) error {

	logger = logger.WithValues("techsupport", techsupportName)

	techsupport := &libsveltosv1beta1.Techsupport{}
	err := c.Get(ctx, types.NamespacedName{Name: techsupportName}, techsupport)
	if err != nil {
		if apierrors.IsNotFound(err) {
			logger.V(logs.LogInfo).Info("techsupport instance does not exist anymore")
			return nil
		}
		return err
	}

	if !techsupport.DeletionTimestamp.IsZero() {
		logger.V(logs.LogInfo).Info("techsupport instance is deleted")
		return nil
	}

	// Create a temporary directory under /tmp
	techsupportDir := filepath.Join("tmp", techsupportName)
	err = os.Mkdir(techsupportDir, permission0755)
	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to create techsupport dir: %v", err))
		return err
	}
	defer os.RemoveAll(techsupportDir)

	errorFilePath := filepath.Join(techsupportDir, "errors.txt")
	errorFile, err := os.Create(errorFilePath)
	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to create error file: %v", err))
		return err
	}

	err = c.collectTechsupportFromMmgtCluster(ctx, techsupport, techsupportDir, errorFile, logger)
	if err != nil {
		return err
	}

	err = c.collectTechsupportFromManagedClusters(ctx, techsupport, techsupportDir, errorFile, logger)
	if err != nil {
		return err
	}

	errorFile.Close()

	// check errorFile size. Treat this removal as best effort. Ignore errors.
	fileInfo, err := os.Stat(errorFilePath)
	if err == nil {
		if fileInfo.Size() == 0 {
			_ = os.Remove(errorFilePath)
		}
	}

	err = c.sendTechsupport(ctx, techsupport, techsupportDir, logger)
	if err != nil {
		return err
	}

	return nil
}

func (c *Collector) collectTechsupportFromMmgtCluster(ctx context.Context, techsupport *libsveltosv1beta1.Techsupport,
	techsupportDir string, errorFile *os.File, logger logr.Logger) error {

	managementClusterDir := filepath.Join(techsupportDir, "management-cluster")
	err := os.Mkdir(managementClusterDir, permission0755)
	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("error creating management-cluster directory: %v", err))
		return err
	}

	err = c.collectResourcesFromMgmtCluster(ctx, techsupport, managementClusterDir, errorFile, logger)
	if err != nil {
		return err
	}
	err = c.collectLogsFromMgmtCluster(ctx, techsupport, managementClusterDir, errorFile, logger)
	if err != nil {
		return err
	}
	err = c.collectEventsFromMgmtCluster(ctx, techsupport, managementClusterDir, errorFile, logger)
	if err != nil {
		return err
	}
	err = c.getKubernetesVersion(ctx, c.Config, managementClusterDir, errorFile, logger)
	if err != nil {
		return err
	}

	return nil
}

func (c *Collector) collectResourcesFromMgmtCluster(ctx context.Context, techsupport *libsveltosv1beta1.Techsupport,
	managementClusterDir string, errorFile *os.File, logger logr.Logger) error {

	resourceDir := path.Join(managementClusterDir, "resources")
	err := os.Mkdir(resourceDir, permission0755)
	if err != nil {
		return err
	}

	for i := range techsupport.Spec.FromManagement.Resources {
		resources := &techsupport.Spec.FromManagement.Resources[i]
		err := c.dumpResources(ctx, resources, c.Config, resourceDir, errorFile, logger)
		if err != nil {
			logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to collect resources %v: %v", *resources, err))
			return err
		}
	}

	// Dump management cluster object
	const mgmtClusterNamespace = "mgmt"
	const mgmtClusterName = "mgmt"

	mgmtClusterObject, err := clusterproxy.GetCluster(ctx, c.Client, mgmtClusterNamespace, mgmtClusterName,
		libsveltosv1beta1.ClusterTypeSveltos)
	if err != nil {
		msg := fmt.Sprintf("failed to get cluster object for %s:%s/%s",
			libsveltosv1beta1.SveltosClusterKind, mgmtClusterNamespace, mgmtClusterName)
		logger.V(logs.LogInfo).Info(fmt.Sprintf("%s: %v", msg, err))
		c.writeError(errorFile, msg, err, logger)
		return nil
	}

	unstructuredContent, err := runtime.DefaultUnstructuredConverter.ToUnstructured(mgmtClusterObject)
	if err != nil {
		return err
	}

	u := unstructured.Unstructured{}
	u.SetUnstructuredContent(unstructuredContent)

	// Dump cluster object (ClusterAPI cluster or SveltosCluster)
	err = c.dumpObject(&u, resourceDir, mgmtClusterObject.GetName(), logger)
	if err != nil {
		return err
	}

	return nil
}

func (c *Collector) collectLogsFromMgmtCluster(ctx context.Context, techsupport *libsveltosv1beta1.Techsupport,
	managementClusterDir string, errorFile *os.File, logger logr.Logger) error {

	logDir := path.Join(managementClusterDir, "logs")
	err := os.Mkdir(logDir, permission0755)
	if err != nil {
		return err
	}

	for i := range techsupport.Spec.FromManagement.Logs {
		log := &techsupport.Spec.FromManagement.Logs[i]
		err := c.collectLogs(ctx, log, c.Client, c.clientset, logDir, errorFile, logger)
		if err != nil {
			logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to collect logs %v: %v", *log, err))
			return err
		}
	}

	return nil
}

func (c *Collector) collectEventsFromMgmtCluster(ctx context.Context, techsupport *libsveltosv1beta1.Techsupport,
	managementClusterDir string, errorFile *os.File, logger logr.Logger) error {

	eventDir := filepath.Join(managementClusterDir, "events")
	err := os.Mkdir(eventDir, permission0755)
	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("error creating events directory: %v", err))
		return err
	}

	for i := range techsupport.Spec.FromManagement.Events {
		e := &techsupport.Spec.FromManagement.Events[i]
		err := c.collectEvents(ctx, e, c.Config, eventDir, errorFile, logger)
		if err != nil {
			logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to collect event %v: %v", *e, err))
			return err
		}
	}

	return nil
}

func (c *Collector) collectTechsupportFromManagedClusters(ctx context.Context, techsupport *libsveltosv1beta1.Techsupport,
	techsupportDir string, errorFile *os.File, logger logr.Logger) error {

	managedClustersDir := filepath.Join(techsupportDir, "managed-clusters")
	err := os.Mkdir(managedClustersDir, permission0755)
	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("error creating management-cluster directory: %v", err))
		return err
	}

	matchingClusters, err := c.getMatchingClusters(ctx, &techsupport.Spec.FromManaged.ClusterSelector.LabelSelector,
		techsupport.Spec.FromManaged.ClusterRefs, logger)
	if err != nil {
		msg := "failed to get matching managed clusters"
		logger.V(logs.LogInfo).Info(fmt.Sprintf("%s: %v", msg, err))
		c.writeError(errorFile, msg, err, logger)
		return nil
	}

	for i := range matchingClusters {
		cluster := &matchingClusters[i]

		if cluster.Kind == libsveltosv1beta1.SveltosClusterKind {
			isPullMode, err := clusterproxy.IsClusterInPullMode(ctx, c.Client, cluster.Namespace,
				cluster.Name, libsveltosv1beta1.ClusterTypeSveltos, logger)
			if err != nil {
				msg := fmt.Sprintf("failed to verify if Cluster is in pull mode: %v", err)
				logger.V(logs.LogDebug).Info(msg)
				return err
			}

			if isPullMode {
				logger.V(logs.LogDebug).Info("cluster is in pull mode. Skip techsupport collection from it")
				continue
			}
		}

		err = c.collectTechsupportFromManagedCluster(ctx, techsupport, cluster, managedClustersDir, errorFile, logger)
		if err != nil {
			logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to get collect techsupport from managed clusters: %v", err))
			return err
		}
	}

	return nil
}

func (c *Collector) collectTechsupportFromManagedCluster(ctx context.Context, techsupport *libsveltosv1beta1.Techsupport,
	cluster *corev1.ObjectReference, managedClustersDir string, errorFile *os.File, logger logr.Logger) error {

	managedClusterDir := filepath.Join(managedClustersDir, cluster.Kind, cluster.Namespace, cluster.Name)
	err := os.MkdirAll(managedClusterDir, permission0755)
	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("error creating management-cluster directory: %v", err))
		return err
	}

	clusterType := clusterproxy.GetClusterType(cluster)

	remoteConfig, err := clusterproxy.GetKubernetesRestConfig(ctx, c.Client, cluster.Namespace, cluster.Name, "", "",
		clusterType, logger)
	if err != nil {
		msg := fmt.Sprintf("failed to get cluster rest.Config for %s:%s/%s",
			cluster.Kind, cluster.Namespace, cluster.Name)
		logger.V(logs.LogInfo).Info(fmt.Sprintf("%s: %v", msg, err))
		c.writeError(errorFile, msg, err, logger)
		return nil
	}

	remoteClient, err := clusterproxy.GetKubernetesClient(ctx, c.Client, cluster.Namespace, cluster.Name,
		"", "", clusterType, logger)
	if err != nil {
		msg := fmt.Sprintf("failed to get cluster client for %s:%s/%s",
			cluster.Kind, cluster.Namespace, cluster.Name)
		logger.V(logs.LogInfo).Info(fmt.Sprintf("%s: %v", msg, err))
		c.writeError(errorFile, msg, err, logger)
		return nil
	}

	remoteClientset, err := kubernetes.NewForConfig(remoteConfig)
	if err != nil {
		msg := fmt.Sprintf("failed to get cluster clientset for %s:%s/%s",
			cluster.Kind, cluster.Namespace, cluster.Name)
		logger.V(logs.LogInfo).Info(fmt.Sprintf("%s: %v", msg, err))
		c.writeError(errorFile, msg, err, logger)
		return nil
	}

	clusterObject, err := clusterproxy.GetCluster(ctx, c.Client, cluster.Namespace, cluster.Name, clusterType)
	if err != nil {
		msg := fmt.Sprintf("failed to get cluster object for %s:%s/%s",
			cluster.Kind, cluster.Namespace, cluster.Name)
		logger.V(logs.LogInfo).Info(fmt.Sprintf("%s: %v", msg, err))
		c.writeError(errorFile, msg, err, logger)
	}

	err = c.collectResourcesFromManagedCluster(ctx, techsupport, remoteConfig, clusterObject, managedClusterDir,
		errorFile, logger)
	if err != nil {
		return err
	}
	err = c.collectLogsFromManagedCluster(ctx, techsupport, remoteClient, remoteClientset, managedClusterDir,
		errorFile, logger)
	if err != nil {
		return err
	}
	err = c.collectEventsFromManagedCluster(ctx, techsupport, remoteConfig, managedClusterDir, errorFile, logger)
	if err != nil {
		return err
	}
	err = c.getKubernetesVersion(ctx, remoteConfig, managedClusterDir, errorFile, logger)
	if err != nil {
		return err
	}

	return nil
}

func (c *Collector) collectResourcesFromManagedCluster(ctx context.Context, techsupport *libsveltosv1beta1.Techsupport,
	remoteConfig *rest.Config, clusterObject client.Object, managedClusterDir string, errorFile *os.File,
	logger logr.Logger) error {

	resourceDir := path.Join(managedClusterDir, "resources")
	err := os.Mkdir(resourceDir, permission0755)
	if err != nil {
		return err
	}

	for i := range techsupport.Spec.FromManaged.Resources {
		resources := &techsupport.Spec.FromManaged.Resources[i]
		err := c.dumpResources(ctx, resources, remoteConfig, resourceDir, errorFile, logger)
		if err != nil {
			logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to collect resources %v: %v", *resources, err))
			return err
		}
	}

	if clusterObject != nil {
		unstructuredContent, err := runtime.DefaultUnstructuredConverter.ToUnstructured(clusterObject)
		if err != nil {
			return err
		}

		u := unstructured.Unstructured{}
		u.SetUnstructuredContent(unstructuredContent)

		// Dump cluster object (ClusterAPI cluster or SveltosCluster)
		err = c.dumpObject(&u, resourceDir, clusterObject.GetName(), logger)
		if err != nil {
			return err
		}
	}

	return nil
}

func (c *Collector) collectLogsFromManagedCluster(ctx context.Context, techsupport *libsveltosv1beta1.Techsupport,
	remoteClient client.Client, remoteClientset *kubernetes.Clientset, managedClusterDir string, errorFile *os.File,
	logger logr.Logger) error {

	logDir := path.Join(managedClusterDir, "logs")
	err := os.Mkdir(logDir, permission0755)
	if err != nil {
		return err
	}

	for i := range techsupport.Spec.FromManaged.Logs {
		log := &techsupport.Spec.FromManaged.Logs[i]
		err := c.collectLogs(ctx, log, remoteClient, remoteClientset, logDir, errorFile, logger)
		if err != nil {
			logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to collect logs %v: %v", *log, err))
			return err
		}
	}

	return nil
}

func (c *Collector) collectEventsFromManagedCluster(ctx context.Context, techsupport *libsveltosv1beta1.Techsupport,
	remoteConfig *rest.Config, managedClusterDir string, errorFile *os.File, logger logr.Logger) error {

	eventDir := filepath.Join(managedClusterDir, "events")
	err := os.Mkdir(eventDir, permission0755)
	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("error creating events directory: %v", err))
		return err
	}

	for i := range techsupport.Spec.FromManagement.Events {
		e := &techsupport.Spec.FromManagement.Events[i]
		err := c.collectEvents(ctx, e, remoteConfig, eventDir, errorFile, logger)
		if err != nil {
			logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to collect event %v: %v", *e, err))
			return err
		}
	}

	return nil
}

func (c *Collector) getMatchingClusters(ctx context.Context, clusterSelector *metav1.LabelSelector,
	clusterRefs []corev1.ObjectReference, logger logr.Logger) ([]corev1.ObjectReference, error) {

	var matchingCluster []corev1.ObjectReference
	if clusterSelector != nil {
		var err error
		matchingCluster, err = clusterproxy.GetMatchingClusters(ctx, c, clusterSelector, "",
			c.capiOnboardAnnotation, logger)
		if err != nil {
			return nil, err
		}
	}

	matchingCluster = append(matchingCluster, clusterRefs...)

	return matchingCluster, nil
}

func (c *Collector) writeError(errorFile *os.File, msg string, err error, logger logr.Logger) {
	if err == nil {
		return
	}

	logger.V(logs.LogInfo).Info(fmt.Sprintf("reporting error: %v", err))

	_, internalErr := fmt.Fprintf(errorFile, "%s\n%v\n\n", msg, err)
	if internalErr != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("failed writing error to file: %v", internalErr))
	}
}
