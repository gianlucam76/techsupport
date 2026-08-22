/*
Copyright 2026. Sveltos SRL. All rights reserved.

This file is part of Sveltos Enterprise. See the LICENSE file at the root
of this repository.
*/

package collector

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/go-logr/logr"
	"k8s.io/client-go/rest"

	"github.com/projectsveltos/libsveltos/lib/k8s_utils"
	logs "github.com/projectsveltos/libsveltos/lib/logsettings"
)

func (c *Collector) getKubernetesVersion(ctx context.Context, config *rest.Config, dir string,
	errorFile *os.File, logger logr.Logger) error {

	version, err := k8s_utils.GetKubernetesVersion(ctx, config, logger)
	if err != nil {
		msg := "failed to get Kubernetes version"
		logger.V(logs.LogInfo).Info(fmt.Sprintf("%s: %v", msg, err))
		c.writeError(errorFile, msg, err, logger)
	}

	versionFilePath := filepath.Join(dir, "version.txt")
	versionFile, err := os.Create(versionFilePath)
	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to create version file: %v", err))
		return err
	}

	_, internalErr := fmt.Fprintf(versionFile, "version: %s", version)
	if internalErr != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("failed writing error to file: %v", internalErr))
		return err
	}

	return nil
}
