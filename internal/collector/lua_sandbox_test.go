/*
Copyright 2026. Sveltos SRL. All rights reserved.

This file is part of Sveltos Enterprise. See the LICENSE file at the root
of this repository.
*/

package collector_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/klog/v2/textlogger"
	"sigs.k8s.io/cluster-api/util"

	"github.com/projectsveltos/techsupport/internal/collector"
)

const (
	// Scripts come from Sveltos resources (ResourceSelector.Evaluate), so they must not be
	// able to read files or the environment of the pod.
	readFileScript = `
function evaluate()
  local f = io.open("/etc/hosts", "r")
  return {matching = true}
end`

	readEnvScript = `
function evaluate()
  local home = os.getenv("HOME")
  return {matching = true}
end`

	// os.time is one of the os functions that stay available
	timeScript = `
function evaluate()
  local now = os.time()
  return {matching = now > 0}
end`
)

var _ = Describe("Lua scripts run in a sandbox", func() {
	var resource *unstructured.Unstructured

	BeforeEach(func() {
		resource = &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": corev1.SchemeGroupVersion.String(),
			"kind":       "ConfigMap",
			"metadata": map[string]interface{}{
				"name":      util.RandomString(10),
				"namespace": util.RandomString(10),
			},
		}}
	})

	It("ResourceSelector Evaluate script can not call io.open", func() {
		logger := textlogger.NewLogger(textlogger.NewConfig())
		c := collector.NewTestCollector(scheme)

		_, err := collector.IsMatchForLua(c, resource, readFileScript, logger)
		Expect(err).To(HaveOccurred())
	})

	It("ResourceSelector Evaluate script can not call os.getenv", func() {
		logger := textlogger.NewLogger(textlogger.NewConfig())
		c := collector.NewTestCollector(scheme)

		_, err := collector.IsMatchForLua(c, resource, readEnvScript, logger)
		Expect(err).To(HaveOccurred())
	})

	It("ResourceSelector Evaluate script can still use the time functions of os", func() {
		logger := textlogger.NewLogger(textlogger.NewConfig())
		c := collector.NewTestCollector(scheme)

		matching, err := collector.IsMatchForLua(c, resource, timeScript, logger)
		Expect(err).ToNot(HaveOccurred())
		Expect(matching).To(BeTrue())
	})
})
