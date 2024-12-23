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

package fv_test

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/types"
)

var _ = Describe("Deployment Ready", func() {
	const (
		namePrefix = "health-"
	)

	It("Verify techsupport deployment is ready", Label("FV"), func() {
		namespace := "projectsveltos"
		name := "techsupport-controller"
		depl := &appsv1.Deployment{}

		Consistently(func() bool {
			Expect(k8sClient.Get(context.TODO(), types.NamespacedName{Namespace: namespace, Name: name}, depl)).To(Succeed())
			return depl.Status.AvailableReplicas == *depl.Spec.Replicas
		}, timeout, pollingInterval).Should(BeTrue())
	})
})
