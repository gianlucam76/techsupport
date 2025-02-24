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
	"sync"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	logs "github.com/projectsveltos/libsveltos/lib/logsettings"
)

var (
	getClientLock     = &sync.Mutex{}
	collectorInstance *Collector
)

// Collector represents a client implementing the CollectorInterface
type Collector struct {
	log logr.Logger
	client.Client
	*rest.Config
	clientset *kubernetes.Clientset
	scheme    *runtime.Scheme

	capiOnboardAnnotation string

	mu *sync.Mutex

	// A request represents a request to collect resources/logs (for instance
	// a snapshot request or a techsupport request).

	// dirty contains all Techsupport instances which are currently waiting to be served.
	dirty []string

	// inProgress contains all Techsupport instances that are currently being served.
	inProgress []string

	// jobQueue contains all Techsupport instances that needs to be served.
	jobQueue []string

	// results contains results for processed requests
	results map[string]error
}

// InitializeClient initializes a client implementing the CollectorInterface
func InitializeClient(ctx context.Context, l logr.Logger, config *rest.Config, c client.Client,
	cs *kubernetes.Clientset, scheme *runtime.Scheme, numOfWorker int, capiOnboardAnnotation string) {

	if collectorInstance == nil {
		getClientLock.Lock()
		defer getClientLock.Unlock()
		if collectorInstance == nil {
			l.V(logs.LogInfo).Info(fmt.Sprintf("Creating instance now. Number of workers: %d", numOfWorker))
			collectorInstance = &Collector{log: l, Client: c, Config: config, clientset: cs, scheme: scheme,
				capiOnboardAnnotation: capiOnboardAnnotation}
			collectorInstance.startWorkloadWorkers(ctx, numOfWorker, l)
		}
	}
}

// GetClient return a collector client, implementing the CollectorInterface
func GetClient() *Collector {
	getClientLock.Lock()
	defer getClientLock.Unlock()
	return collectorInstance
}

func (c *Collector) Collect(ctx context.Context, techSupportName string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	l := c.log.WithValues("techsupport", techSupportName)

	// Search if request is in dirty. Drop it if already there
	for i := range c.dirty {
		if c.dirty[i] == techSupportName {
			l.V(logs.LogDebug).Info("request is already present in dirty")
			return nil
		}
	}

	// Since we got a new request, if a result was saved, clear it.
	l.V(logs.LogDebug).Info("removing result from previous request if any")
	delete(c.results, techSupportName)

	c.log.V(logs.LogDebug).Info("request added to dirty")
	c.dirty = append(c.dirty, techSupportName)

	// Push to queue if not already in progress
	for i := range c.inProgress {
		if c.inProgress[i] == techSupportName {
			c.log.V(logs.LogDebug).Info("request is already in inProgress")
			return nil
		}
	}

	c.log.V(logs.LogDebug).Info("request added to jobQueue")
	c.jobQueue = append(c.jobQueue, techSupportName)

	return nil
}

func (c *Collector) GetResult(techSupportName string) Result {
	if c.isPending(techSupportName) {
		return Result{ResultStatus: InProgress}
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	value, ok := c.results[techSupportName]
	if !ok {
		return Result{ResultStatus: Unavailable}
	}
	if value != nil {
		return Result{ResultStatus: Failed, Err: value}
	}

	return Result{ResultStatus: Collected}
}

// isPending returns true if techsupport is either in-progress or queued
func (c *Collector) isPending(techSupportName string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	for i := range c.inProgress {
		if c.inProgress[i] == techSupportName {
			return true
		}
	}

	for i := range c.jobQueue {
		if c.jobQueue[i] == techSupportName {
			return true
		}
	}

	for i := range c.dirty {
		if c.dirty[i] == techSupportName {
			return true
		}
	}

	return false
}

// startWorkloadWorkers initializes all internal structures and starts
// pool of workers
// - numWorker is number of requested workers
// - c is the kubernetes client to access control cluster
func (c *Collector) startWorkloadWorkers(ctx context.Context, numOfWorker int, logger logr.Logger) {
	c.mu = &sync.Mutex{}
	c.dirty = make([]string, 0)
	c.inProgress = make([]string, 0)
	c.jobQueue = make([]string, 0)
	c.results = make(map[string]error)

	for i := 0; i < numOfWorker; i++ {
		go c.processRequests(ctx, i, logger.WithValues("worker", fmt.Sprintf("%d", i)))
	}
}
