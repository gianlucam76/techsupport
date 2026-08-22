//go:build tools
// +build tools

/*
Copyright 2026. Sveltos SRL. All rights reserved.

This file is part of Sveltos Enterprise. See the LICENSE file at the root
of this repository.
*/

// This package imports things required by build scripts, to force `go mod` to see them as
// dependencies
package tools

import (
	_ "github.com/a8m/envsubst"
	_ "github.com/onsi/ginkgo/v2/ginkgo"
	_ "golang.org/x/oauth2/google"
	_ "golang.org/x/tools/cmd/goimports"
	_ "k8s.io/client-go/plugin/pkg/client/auth/azure"
	_ "sigs.k8s.io/controller-tools/cmd/controller-gen"
	_ "sigs.k8s.io/kind"
)
