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
	"time"

	"github.com/go-logr/logr"
	"github.com/slack-go/slack"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	logs "github.com/projectsveltos/libsveltos/lib/logsettings"
)

type slackInfo struct {
	token     string
	channelID string
}

func (c *Collector) sendNotifications(ctx context.Context, techsupport *libsveltosv1beta1.Techsupport,
	folder string, logger logr.Logger) error {

	logger.V(logs.LogInfo).Info(fmt.Sprintf("compress folder %s", folder))
	compressedFile, err := c.tarDir(folder, logger)
	if err != nil {
		return err
	}

	for i := range techsupport.Spec.Notifications {
		notication := &techsupport.Spec.Notifications[i]
		err = c.sendNotification(ctx, techsupport.Name, notication, compressedFile, logger)
		if err != nil {
			return err
		}
	}

	return nil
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

	// tar > gzip > buf
	zr := gzip.NewWriter(buf)
	tw := tar.NewWriter(zr)

	// walk through every file in the folder
	err := filepath.Walk(src, func(file string, fi os.FileInfo, err error) error {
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
			data, inErr := os.Open(file)
			if inErr != nil {
				return inErr
			}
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

// sendNotification delivers notification
func (c *Collector) sendNotification(ctx context.Context, techsupportName string,
	notification *libsveltosv1beta1.Notification, compressedFile *os.File, logger logr.Logger) error {

	logger = logger.WithValues("notification", fmt.Sprintf("%s:%s", notification.Type, notification.Name))
	logger.V(logs.LogDebug).Info("deliver notification")

	var err error
	switch notification.Type {
	case libsveltosv1beta1.NotificationTypeKubernetesEvent:
		// Not supported
	case libsveltosv1beta1.NotificationTypeSlack:
		err = c.sendSlackNotification(ctx, techsupportName, notification, compressedFile, logger)
	case libsveltosv1beta1.NotificationTypeWebex:
		// TODO: MGIANLUC
	case libsveltosv1beta1.NotificationTypeDiscord:
		// TODO: MGIANLUC
	case libsveltosv1beta1.NotificationTypeTeams:
		// TODO: MGIANLUC
	case libsveltosv1beta1.NotificationTypeSMTP:
		// TODO: MGIANLUC
		err = errors.New("not supported yet")
	default:
		logger.V(logs.LogInfo).Info("no handler registered for notification")
		panic(1)
	}

	if err != nil {
		logger.V(logs.LogInfo).Info("failed to send notification")
		return err
	}
	logger.V(logs.LogDebug).Info("notification delivered")
	return nil
}

func (c *Collector) sendSlackNotification(ctx context.Context, techsupportName string,
	notication *libsveltosv1beta1.Notification, compressedFile *os.File, logger logr.Logger) error {

	info, err := c.getSlackInfo(ctx, notication)
	if err != nil {
		return err
	}

	l := logger.WithValues("channel", info.channelID)
	l.V(logs.LogInfo).Info("send slack message")

	message := fmt.Sprintf("techsupport instance name: %s collected at %s", techsupportName, time.Now())

	api := slack.New(info.token)
	if api == nil {
		l.V(logs.LogInfo).Info("failed to get slack client")
		return err
	}

	fileStat, err := compressedFile.Stat()
	if err != nil {
		l.V(logs.LogInfo).Info("failed to get file size")
		return err
	}

	l.V(logs.LogDebug).Info(fmt.Sprintf("sending message to channel %s", info.channelID))
	params := slack.UploadFileV2Parameters{
		InitialComment: message,
		Channel:        info.channelID,
		File:           compressedFile.Name(),
		Filename:       "sveltos-" + techsupportName + tarExtension,
		FileSize:       int(fileStat.Size()),
	}

	_, err = api.UploadFileV2Context(ctx, params)
	if err != nil {
		l.V(logs.LogInfo).Info(fmt.Sprintf("failed to send attachment. Error: %v", err))
		return err
	}

	return nil
}

func (c *Collector) getSlackInfo(ctx context.Context, notification *libsveltosv1beta1.Notification) (*slackInfo, error) {
	secret, err := c.GetSecret(ctx, notification)
	if err != nil {
		return nil, err
	}

	authToken, ok := secret.Data[libsveltosv1beta1.SlackToken]
	if !ok {
		return nil, fmt.Errorf("secret does not contain slack token")
	}

	channelID, ok := secret.Data[libsveltosv1beta1.SlackChannelID]
	if !ok {
		return nil, fmt.Errorf("secret does not contain slack channelID")
	}

	return &slackInfo{token: string(authToken), channelID: string(channelID)}, nil
}

func (c *Collector) GetSecret(ctx context.Context, n *libsveltosv1beta1.Notification) (*corev1.Secret, error) {
	if n.NotificationRef == nil {
		return nil, fmt.Errorf("notification must reference secret containing slack token/channel id")
	}

	if n.NotificationRef.Kind != "Secret" {
		return nil, fmt.Errorf("notification must reference secret containing slack token/channel id")
	}

	if n.NotificationRef.APIVersion != "v1" {
		return nil, fmt.Errorf("notification must reference secret containing slack token/channel id")
	}

	secret := &corev1.Secret{}
	err := c.Get(ctx, types.NamespacedName{
		Namespace: n.NotificationRef.Namespace,
		Name:      n.NotificationRef.Name,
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
