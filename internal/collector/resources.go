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
	"encoding/json"
	"fmt"
	"os"
	"path"
	"path/filepath"

	"github.com/go-logr/logr"
	lua "github.com/yuin/gopher-lua"
	"gopkg.in/yaml.v2"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"sigs.k8s.io/controller-runtime/pkg/client"

	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	sveltoscel "github.com/projectsveltos/libsveltos/lib/cel"
	logs "github.com/projectsveltos/libsveltos/lib/logsettings"
	sveltoslua "github.com/projectsveltos/libsveltos/lib/lua"
)

func (c *Collector) dumpResources(ctx context.Context, resourceSelector *libsveltosv1beta1.ResourceSelector,
	config *rest.Config, tempDir string, errorFile *os.File, logger logr.Logger) error {

	logger = logger.WithValues("gvk", fmt.Sprintf("%s:%s:%s",
		resourceSelector.Group, resourceSelector.Version, resourceSelector.Kind))
	logger.Info("collecting resources")

	gvk := schema.GroupVersionKind{
		Group:   resourceSelector.Group,
		Version: resourceSelector.Version,
		Kind:    resourceSelector.Kind,
	}

	dc := discovery.NewDiscoveryClientForConfigOrDie(config)
	groupResources, err := restmapper.GetAPIGroupResources(dc)
	if err != nil {
		return err
	}
	mapper := restmapper.NewDiscoveryRESTMapper(groupResources)

	d := dynamic.NewForConfigOrDie(config)

	mapping, err := mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	if err != nil {
		if apimeta.IsNoMatchError(err) {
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

	if len(resourceSelector.LabelFilters) > 0 {
		options.LabelSelector = c.addLabelFilters(resourceSelector.LabelFilters)
	}

	if resourceSelector.Namespace != "" {
		if options.FieldSelector != "" {
			options.FieldSelector += ","
		}
		options.FieldSelector += fmt.Sprintf("metadata.namespace=%s", resourceSelector.Namespace)
	}

	list, err := d.Resource(resourceId).List(ctx, options)
	if err != nil {
		msg := fmt.Sprintf("failed listing resources group: %s version: %s kind: %s",
			resourceSelector.Group, resourceSelector.Version, resourceSelector.Kind)
		c.writeError(errorFile, msg, err, logger)
		return nil
	}

	logger.Info(fmt.Sprintf("collected %d resources", len(list.Items)))
	for i := range list.Items {
		u := &list.Items[i]
		isMatch, err := c.isMatch(u, resourceSelector, logger)
		if err != nil {
			return err
		}
		if !isMatch {
			continue
		}
		err = c.dumpObject(&list.Items[i], tempDir, list.Items[i].GetName(), logger)
		if err != nil {
			return err
		}
	}

	return nil
}

func (c *Collector) isMatch(u *unstructured.Unstructured, resourceSelector *libsveltosv1beta1.ResourceSelector,
	logger logr.Logger) (bool, error) {

	gvk := u.GroupVersionKind()

	var isMatch bool

	isMatch, err := sveltoscel.EvaluateRules(gvk, u, resourceSelector.EvaluateCEL, logger)
	if err != nil {
		return false, err
	}

	if isMatch {
		return true, nil
	}

	if resourceSelector.EvaluateCEL != nil && resourceSelector.Evaluate == "" {
		// Before CEL, Sveltos behavior was for a resource to be a match if Evaluate was empty
		// If CEL rules are present and Lua is not defined, treat as non-match (new behavior)
		return false, nil
	}

	return c.isMatchForLua(u, resourceSelector.Evaluate, logger)
}

func (c *Collector) addLabelFilters(labelFilters []libsveltosv1beta1.LabelFilter) string {
	labelFilter := ""
	if len(labelFilters) > 0 {
		for i := range labelFilters {
			if labelFilter != "" {
				labelFilter += ","
			}
			f := labelFilters[i]
			switch f.Operation {
			case libsveltosv1beta1.OperationEqual:
				labelFilter += fmt.Sprintf("%s=%s", f.Key, f.Value)
			case libsveltosv1beta1.OperationDifferent:
				labelFilter += fmt.Sprintf("%s!=%s", f.Key, f.Value)
			case libsveltosv1beta1.OperationHas:
				// Key exists, value is not checked
				labelFilter += f.Key
			case libsveltosv1beta1.OperationDoesNotHave:
				// Key does not exist
				labelFilter += fmt.Sprintf("!%s", f.Key)
			}
		}
	}

	return labelFilter
}

// dumpObject is a helper function to generically dump resource definition
// given the resource reference and file path for dumping location.
func (c *Collector) dumpObject(resource client.Object, tempDir, filename string,
	logger logr.Logger) error {

	// Do not store resource version
	resource.SetResourceVersion("")
	err := c.addTypeInformationToObject(resource)
	if err != nil {
		return err
	}

	logger = logger.WithValues("kind", resource.GetObjectKind().GroupVersionKind().Kind)
	logger = logger.WithValues("resource", fmt.Sprintf("%s %s",
		resource.GetNamespace(), resource.GetName()))

	if !resource.GetDeletionTimestamp().IsZero() {
		logger.Info("resource is marked for deletion. Do not collect it.")
	}

	resourceYAML, err := yaml.Marshal(resource)
	if err != nil {
		return err
	}

	metaObj, err := apimeta.Accessor(resource)
	if err != nil {
		return err
	}

	kind := resource.GetObjectKind().GroupVersionKind().Kind
	namespace := metaObj.GetNamespace()

	resourceFilePath := path.Join(tempDir, kind, namespace, filename+".yaml")
	if namespace == "" {
		resourceFilePath = path.Join(tempDir, kind, filename+".yaml")
	}
	err = os.MkdirAll(filepath.Dir(resourceFilePath), permission0755)
	if err != nil {
		return err
	}

	f, err := os.OpenFile(resourceFilePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, permission0644)
	if err != nil {
		return err
	}
	defer f.Close()

	logger.Info(fmt.Sprintf("storing resource in %s", resourceFilePath))
	return os.WriteFile(f.Name(), resourceYAML, permission0600)
}

func (c *Collector) addTypeInformationToObject(obj client.Object) error {
	gvks, _, err := c.scheme.ObjectKinds(obj)
	if err != nil {
		return err
	}

	for _, gvk := range gvks {
		if gvk.Kind == "" {
			continue
		}
		if gvk.Version == "" || gvk.Version == runtime.APIVersionInternal {
			continue
		}
		obj.GetObjectKind().SetGroupVersionKind(gvk)
		break
	}

	return nil
}

func (c *Collector) isMatchForLua(resource *unstructured.Unstructured, script string, logger logr.Logger) (bool, error) {
	if script == "" {
		return true, nil
	}

	l := lua.NewState()
	defer l.Close()

	obj := sveltoslua.MapToTable(resource.UnstructuredContent())

	if err := l.DoString(script); err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("doString failed: %v", err))
		return false, err
	}

	l.SetGlobal("obj", obj)

	if err := l.CallByParam(lua.P{
		Fn:      l.GetGlobal("evaluate"), // name of Lua function
		NRet:    1,                       // number of returned values
		Protect: true,                    // return err or panic
	}, obj); err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to evaluate health for resource: %v", err))
		return false, err
	}

	lv := l.Get(-1)
	tbl, ok := lv.(*lua.LTable)
	if !ok {
		logger.V(logs.LogInfo).Info(sveltoslua.LuaTableError)
		return false, fmt.Errorf("%s", sveltoslua.LuaTableError)
	}

	goResult := sveltoslua.ToGoValue(tbl)
	resultJson, err := json.Marshal(goResult)
	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to marshal result: %v", err))
		return false, err
	}

	var result matchStatus
	err = json.Unmarshal(resultJson, &result)
	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to marshal result: %v", err))
		return false, err
	}

	if result.Message != "" {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("message: %s", result.Message))
	}

	logger.V(logs.LogDebug).Info(fmt.Sprintf("is a match: %t", result.Matching))

	return result.Matching, nil
}

type matchStatus struct {
	Matching bool   `json:"matching"`
	Message  string `json:"message"`
}
