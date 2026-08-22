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
	"time"

	"github.com/go-logr/logr"
	"github.com/slack-go/slack"

	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	logs "github.com/projectsveltos/libsveltos/lib/logsettings"
)

type slackInfo struct {
	token     string
	channelID string
}

func (c *Collector) deliverToSlack(ctx context.Context, techsupportName string,
	deliveryMethod *libsveltosv1beta1.DeliveryMethod, compressedFile *os.File, logger logr.Logger) error {

	info, err := c.getSlackInfo(ctx, deliveryMethod)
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
	params := slack.UploadFileParameters{
		InitialComment: message,
		Channel:        info.channelID,
		File:           compressedFile.Name(),
		Filename:       "sveltos-" + techsupportName + tarExtension,
		FileSize:       int(fileStat.Size()),
	}

	_, err = api.UploadFileContext(ctx, params)
	if err != nil {
		l.V(logs.LogInfo).Info(fmt.Sprintf("failed to send attachment. Error: %v", err))
		return err
	}

	return nil
}

func (c *Collector) getSlackInfo(ctx context.Context, deliveryMethod *libsveltosv1beta1.DeliveryMethod,
) (*slackInfo, error) {

	secret, err := c.GetSecret(ctx, deliveryMethod)
	if err != nil {
		return nil, err
	}

	if secret.Data == nil {
		return nil, fmt.Errorf("secret data section is empty")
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
