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
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	logs "github.com/projectsveltos/libsveltos/lib/logsettings"
)

func (c *Collector) sendTechsupport(ctx context.Context, techsupport *libsveltosv1beta1.Techsupport,
	folder string, logger logr.Logger) error {

	logger.V(logs.LogInfo).Info(fmt.Sprintf("compress folder %s", folder))
	compressedFile, err := c.tarDir(folder, logger)
	if err != nil {
		return err
	}

	// A delivery method failing (e.g. a bad Slack token) must not prevent the others from
	// being attempted. Every failure is collected and joined into a single error instead of
	// returning on the first one.
	var deliveryErrors []error
	for i := range techsupport.Spec.DeliveryMethods {
		deliveryMethod := &techsupport.Spec.DeliveryMethods[i]
		if err := c.deliverTechsupport(ctx, techsupport.Name, deliveryMethod, compressedFile, logger); err != nil {
			deliveryErrors = append(deliveryErrors,
				fmt.Errorf("%s %q failed: %w", deliveryMethod.Type, deliveryMethod.Name, err))
		}
	}

	return errors.Join(deliveryErrors...)
}

func (c *Collector) tarDir(folder string, logger logr.Logger) (*os.File, error) {
	logger = logger.WithValues("folder", folder)
	logger.V(logs.LogDebug).Info("compress directory")
	var buf bytes.Buffer
	if err := c.compress(folder, &buf); err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("compress failed with error :%v", err))
		return nil, err
	}

	base := filepath.Base(folder)
	output := filepath.Join(folder, base+tarExtension)
	logger.V(logs.LogDebug).Info(fmt.Sprintf("compressed file: %s", output))

	err := os.MkdirAll(filepath.Dir(output), permission0755)
	if err != nil {
		return nil, err
	}

	fileToWrite, err := os.OpenFile(output, os.O_CREATE|os.O_RDWR, os.FileMode(permission0600))
	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("compress failed with error :%v", err))
		return nil, err
	}
	if _, err := io.Copy(fileToWrite, &buf); err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("compress failed with error :%v", err))
		return nil, err
	}
	return fileToWrite, nil
}

// compress takes a source and walks 'source' writing each file to buf.
func (c *Collector) compress(src string, buf io.Writer) error {
	// ensure the src actually exists before trying to tar it
	if _, err := os.Stat(src); err != nil {
		return fmt.Errorf("unable to tar files - %w", err)
	}

	// Open root-scoped handle to prevent symlink TOCTOU traversal
	root, err := os.OpenRoot(src)
	if err != nil {
		return fmt.Errorf("unable to open root directory - %w", err)
	}
	defer root.Close()

	// tar > gzip > buf
	zr := gzip.NewWriter(buf)
	tw := tar.NewWriter(zr)

	// walk through every file in the folder
	err = filepath.Walk(src, func(file string, fi os.FileInfo, err error) error {
		// generate tar header
		header, inErr := tar.FileInfoHeader(fi, file)
		if inErr != nil {
			return inErr
		}

		// Get the relative path within the source directory (excluding /tmp/techsupport)
		relPath, relErr := filepath.Rel(src, file)
		if relErr != nil {
			return relErr
		}

		// Set the header name to the relative path
		header.Name = filepath.ToSlash(relPath)

		// write header
		if inErr := tw.WriteHeader(header); inErr != nil {
			return inErr
		}
		// if not a dir, write file content
		if !fi.IsDir() {
			data, inErr := root.Open(relPath)
			if inErr != nil {
				return inErr
			}
			defer data.Close()
			if _, inErr := io.Copy(tw, data); inErr != nil {
				return inErr
			}
		}
		return nil
	})
	if err != nil {
		return err
	}

	// produce tar
	if err := tw.Close(); err != nil {
		return err
	}
	// produce gzip
	if err := zr.Close(); err != nil {
		return err
	}

	return nil
}

// deliverTechsupport delivers collected data
func (c *Collector) deliverTechsupport(ctx context.Context, techsupportName string,
	deliveryMethod *libsveltosv1beta1.DeliveryMethod, compressedFile *os.File, logger logr.Logger) error {

	logger = logger.WithValues("deliveryMethod", fmt.Sprintf("%s:%s", deliveryMethod.Type, deliveryMethod.Name))
	logger.V(logs.LogDebug).Info("deliver techsupport")

	var err error

	switch deliveryMethod.Type {
	case libsveltosv1beta1.DeliveryTypeSlack:
		err = c.deliverToSlack(ctx, techsupportName, deliveryMethod, compressedFile, logger)
	case libsveltosv1beta1.DeliveryTypeWebex:
		err = c.deliverToWebex(ctx, techsupportName, deliveryMethod, compressedFile, logger)
	case libsveltosv1beta1.DeliveryTypeDiscord:
		err = c.deliverToDiscord(ctx, techsupportName, deliveryMethod, compressedFile, logger)
	case libsveltosv1beta1.DeliveryTypeTelegram:
		err = c.deliverToTelegram(ctx, techsupportName, deliveryMethod, compressedFile, logger)
	case libsveltosv1beta1.DeliveryTypeSFTP:
		err = c.deliverToSFTP(ctx, techsupportName, deliveryMethod, compressedFile, logger)
	case libsveltosv1beta1.DeliveryTypeSMTP:
		err = c.deliverToSMTP(ctx, techsupportName, deliveryMethod, compressedFile, logger)
	default:
		logger.V(logs.LogInfo).Info("no handler registered for delivery option")
		panic(1)
	}

	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to deliver techsupport: %v", err))
		return err
	}

	logger.V(logs.LogDebug).Info("techsupport delivered")
	return nil
}

func (c *Collector) GetSecret(ctx context.Context, dm *libsveltosv1beta1.DeliveryMethod) (*corev1.Secret, error) {
	if dm.SecretRef == nil {
		return nil, fmt.Errorf("notification must reference secret containing slack token/channel id")
	}

	secret := &corev1.Secret{}
	err := c.Get(ctx, types.NamespacedName{
		Namespace: dm.SecretRef.Namespace,
		Name:      dm.SecretRef.Name,
	}, secret)
	if err != nil {
		return nil, err
	}

	if secret.Type != libsveltosv1beta1.ClusterProfileSecretType {
		return nil, fmt.Errorf("referenced secret must be of type %q", libsveltosv1beta1.ClusterProfileSecretType)
	}

	if secret.Data == nil {
		return nil, fmt.Errorf("notification must reference secret containing slack token/channel id")
	}

	return secret, nil
}
