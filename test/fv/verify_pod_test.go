/*
Copyright 2026. Sveltos SRL. All rights reserved.

This file is part of Sveltos Enterprise. See the LICENSE file at the root
of this repository.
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
	It("Verify techsupport deployment is ready", Label("FV"), func() {

		name := "techsupport-controller"
		depl := &appsv1.Deployment{}

		Consistently(func() bool {
			Expect(k8sClient.Get(context.TODO(), types.NamespacedName{Namespace: projectsveltosNamespace, Name: name},
				depl)).To(Succeed())
			return depl.Status.AvailableReplicas == *depl.Spec.Replicas
		}, timeout, pollingInterval).Should(BeTrue())
	})
})
