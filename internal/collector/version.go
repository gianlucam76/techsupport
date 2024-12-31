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
