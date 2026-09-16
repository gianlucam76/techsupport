/*
Copyright 2026. Sveltos SRL. All rights reserved.

This file is part of Sveltos Enterprise. See the LICENSE file at the root
of this repository.
*/

package collector_test

import (
	"os"
	"path/filepath"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2/textlogger"
	"sigs.k8s.io/cluster-api/util"
	"sigs.k8s.io/controller-runtime/pkg/client"

	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	"github.com/projectsveltos/techsupport/internal/collector"
)

var _ = Describe("dumpResources", func() {
	It("excludes a deleting resource unless ResourceSelector.IncludeDeletingResources is set", func() {
		namespace := util.RandomString(10)
		ns := &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: namespace,
			},
		}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())

		serviceAccount := &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:  namespace,
				Name:       util.RandomString(10),
				Finalizers: []string{"projectsveltos.io/test-finalizer"},
			},
		}
		Expect(k8sClient.Create(ctx, serviceAccount)).To(Succeed())

		// The finalizer keeps the ServiceAccount around with a deletionTimestamp set,
		// instead of removing it, mimicking a resource that is still being deleted.
		Expect(k8sClient.Delete(ctx, serviceAccount)).To(Succeed())

		logger := textlogger.NewLogger(textlogger.NewConfig(textlogger.Verbosity(1)))
		c := collector.NewTestCollector(scheme)

		rs := &libsveltosv1beta1.ResourceSelector{
			Group:     "",
			Version:   "v1",
			Kind:      "ServiceAccount",
			Namespace: namespace,
		}

		expectedFile := filepath.Join("ServiceAccount", namespace, serviceAccount.Name+".yaml")

		excludedDir := GinkgoT().TempDir()
		errorFile, err := os.CreateTemp(excludedDir, "error")
		Expect(err).ToNot(HaveOccurred())
		defer errorFile.Close()

		Expect(collector.DumpResources(c, ctx, rs, cfg, excludedDir, errorFile, logger)).To(Succeed())
		Expect(filepath.Join(excludedDir, expectedFile)).ToNot(BeAnExistingFile())

		rs.IncludeDeletingResources = true

		includedDir := GinkgoT().TempDir()
		errorFile2, err := os.CreateTemp(includedDir, "error")
		Expect(err).ToNot(HaveOccurred())
		defer errorFile2.Close()

		Expect(collector.DumpResources(c, ctx, rs, cfg, includedDir, errorFile2, logger)).To(Succeed())
		Expect(filepath.Join(includedDir, expectedFile)).To(BeAnExistingFile())

		// Clean up: remove the finalizer so envtest can actually delete the object.
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(serviceAccount), serviceAccount)).To(Succeed())
		serviceAccount.Finalizers = nil
		Expect(k8sClient.Update(ctx, serviceAccount)).To(Succeed())
	})
})
