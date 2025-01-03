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
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
)

var _ = Describe("Collect Techsupport", func() {
	It("Verify techsupport is collected", Label("FV"), func() {
		sinceSeconds := int64(600)
		secretName := randomString()
		techsupportName := randomString()
		techsupport := &libsveltosv1beta1.Techsupport{
			ObjectMeta: metav1.ObjectMeta{
				Name: techsupportName,
			},
			Spec: libsveltosv1beta1.TechsupportSpec{
				OnDemand: true,
				Notifications: []libsveltosv1beta1.Notification{
					{
						// Secret does not exist
						Name: randomString(),
						Type: libsveltosv1beta1.NotificationTypeDiscord,
						NotificationRef: &corev1.ObjectReference{
							Namespace:  randomString(),
							Name:       secretName,
							Kind:       string(libsveltosv1beta1.SecretReferencedResourceKind),
							APIVersion: "v1",
						},
					},
				},
				FromManagement: libsveltosv1beta1.FromManagement{
					Resources: []libsveltosv1beta1.ResourceSelector{
						{
							Kind:      "Secret",
							Version:   "v1",
							Group:     "",
							Namespace: projectsveltosNamespace,
						},
						{
							Kind:      "ConfigMap",
							Version:   "v1",
							Group:     "",
							Namespace: projectsveltosNamespace,
						},
					},
					Logs: []libsveltosv1beta1.Log{
						{
							Namespace:    "kube-system",
							SinceSeconds: &sinceSeconds,
						},
					},
					Events: []libsveltosv1beta1.Event{
						{
							Namespace: projectsveltosNamespace,
						},
					},
				},
				FromManaged: libsveltosv1beta1.FromManaged{
					ClusterSelector: libsveltosv1beta1.Selector{
						LabelSelector: metav1.LabelSelector{
							MatchLabels: map[string]string{
								key: value,
							},
						},
					},
					Resources: []libsveltosv1beta1.ResourceSelector{
						{
							Kind:      "Secret",
							Version:   "v1",
							Group:     "",
							Namespace: projectsveltosNamespace,
						},
						{
							Kind:      "Deployment",
							Version:   "v1",
							Group:     "",
							Namespace: projectsveltosNamespace,
						},
					},
					Logs: []libsveltosv1beta1.Log{
						{
							Namespace:    projectsveltosNamespace,
							SinceSeconds: &sinceSeconds,
						},
					},
					Events: []libsveltosv1beta1.Event{
						{
							Namespace: projectsveltosNamespace,
						},
					},
				},
			},
		}

		Expect(k8sClient.Create(context.TODO(), techsupport)).To(Succeed())

		// Techsuppoort is first collected then notification is sent
		// Secret containing the notification credentials does not exist.
		// Since the Secret does not exist, expect techsupport to be collected and error
		// to report missing Secret
		Eventually(func() bool {
			currentTechsupport := &libsveltosv1beta1.Techsupport{}
			err := k8sClient.Get(context.TODO(), types.NamespacedName{Name: techsupportName}, currentTechsupport)
			if err != nil {
				return false
			}
			if currentTechsupport.Status.FailureMessage == nil {
				return false
			}
			if *currentTechsupport.Status.FailureMessage == fmt.Sprintf("Secret %q not found", secretName) {
				return true
			}
			return false
		}, timeout, pollingInterval).Should(BeTrue())

		Expect(k8sClient.Delete(context.TODO(), techsupport)).To(Succeed())
	})
})
