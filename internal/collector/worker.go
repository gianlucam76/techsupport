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
	"path/filepath"
	"time"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"

	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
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

	techsupport := &libsveltosv1beta1.Techsupport{}
	err := c.Get(ctx, types.NamespacedName{Name: techsupportName}, techsupport)
	if err != nil {
		if apierrors.IsNotFound(err) {
			logger.V(logs.LogInfo).Info("techsupport instance does not exist anymore")
			return nil
		}
		return err
	}

	// Create a temporary directory under /tmp
	tempDir, err := os.MkdirTemp("/tmp", techsupportName)
	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to create temporary dir: %v", err))
		return err
	}
	defer os.RemoveAll(tempDir) // Clean up after the program exits

	err = c.collectTechsupportFromMmgtCluster(ctx, techsupport, tempDir, logger)
	if err != nil {
		return err
	}

	return nil
}

func (c *Collector) collectTechsupportFromMmgtCluster(ctx context.Context, techsupport *libsveltosv1beta1.Techsupport,
	tmpDir string, logger logr.Logger) error {

	managementClusterDir := filepath.Join(tmpDir, "management-cluster")
	err := os.Mkdir(managementClusterDir, permission0755)
	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("error creating management-cluster directory: %v", err))
		return err
	}

	err = c.collectResourcesFromMgmtCluster(ctx, techsupport, managementClusterDir, logger)
	if err != nil {
		return err
	}
	err = c.collectLogsFromMgmtCluster(ctx, techsupport, managementClusterDir, logger)
	if err != nil {
		return err
	}

	err = c.sendNotifications(ctx, techsupport, managementClusterDir, logger)
	if err != nil {
		return err
	}

	return nil
}

func (c *Collector) collectResourcesFromMgmtCluster(ctx context.Context, techsupport *libsveltosv1beta1.Techsupport,
	dir string, logger logr.Logger) error {

	for i := range techsupport.Spec.FromManagement.Resources {
		resources := &techsupport.Spec.FromManagement.Resources[i]
		err := c.dumpResources(ctx, resources, dir, logger)
		if err != nil {
			logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to collect resources %v: %v", *resources, err))
			return err
		}
	}

	return nil
}

func (c *Collector) collectLogsFromMgmtCluster(ctx context.Context, techsupport *libsveltosv1beta1.Techsupport,
	dir string, logger logr.Logger) error {

	for i := range techsupport.Spec.FromManagement.Logs {
		log := &techsupport.Spec.FromManagement.Logs[i]
		err := c.collectLogs(ctx, log, dir, logger)
		if err != nil {
			logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to collect logs %v: %v", *log, err))
			return err
		}
	}

	return nil
}
