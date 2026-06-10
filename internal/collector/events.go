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

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"

	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
)

func (c *Collector) collectEvents(ctx context.Context, e *libsveltosv1beta1.Event, clusterConfig *rest.Config,
	eventDir string, errorFile *os.File, logger logr.Logger) error {

	gvk := schema.GroupVersionKind{
		Group:   "",
		Version: apiVersionV1,
		Kind:    "Event",
	}

	dc := discovery.NewDiscoveryClientForConfigOrDie(clusterConfig)
	groupResources, err := restmapper.GetAPIGroupResources(dc)
	if err != nil {
		return err
	}
	mapper := restmapper.NewDiscoveryRESTMapper(groupResources)

	d := dynamic.NewForConfigOrDie(clusterConfig)

	mapping, err := mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	if err != nil {
		if meta.IsNoMatchError(err) {
			return nil
		}
		return err
	}

	resourceId := schema.GroupVersionResource{
		Group:    gvk.Group,
		Version:  gvk.Version,
		Resource: mapping.Resource.Resource,
	}

	options := metav1.ListOptions{}

	if e.Namespace != "" {
		if options.FieldSelector != "" {
			options.FieldSelector += ","
		}
		options.FieldSelector += fmt.Sprintf("metadata.namespace=%s", e.Namespace)
	}

	if e.Type != "" {
		if options.FieldSelector != "" {
			options.FieldSelector += ","
		}
		options.FieldSelector += fmt.Sprintf("type=%s", e.Type)
	}

	list, err := d.Resource(resourceId).List(ctx, options)
	if err != nil {
		c.writeError(errorFile, "failed listing events", err, logger)
		return nil
	}

	logger.Info(fmt.Sprintf("found %d events", len(list.Items)))

	for i := range list.Items {
		var e corev1.Event
		err = runtime.DefaultUnstructuredConverter.
			FromUnstructured(list.Items[i].UnstructuredContent(), &e)
		if err != nil {
			return err
		}

		err = c.dumpObject(&e, eventDir, getFilename(&e), logger)
		if err != nil {
			return err
		}
	}

	return nil
}

func getFilename(e *corev1.Event) string {
	formattedTimestamp := e.LastTimestamp.Format("2006-01-02-15-04-05")

	return fmt.Sprintf("%s-%s", formattedTimestamp, e.Name)
}
