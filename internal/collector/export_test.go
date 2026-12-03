/*
Copyright 2026. Sveltos SRL. All rights reserved.

This file is part of Sveltos Enterprise. See the LICENSE file at the root
of this repository.
*/

package collector

import (
	"k8s.io/apimachinery/pkg/runtime"
)

// NewTestCollector builds a Collector suitable for unit tests: only the fields
// dumpResources/dumpObject depend on (the scheme, used to set GVK on dumped objects) are set.
func NewTestCollector(s *runtime.Scheme) *Collector {
	return &Collector{scheme: s}
}

var (
	DumpResources = (*Collector).dumpResources
	IsMatchForLua = (*Collector).isMatchForLua

	GetHostKeyCallback = getHostKeyCallback
)
