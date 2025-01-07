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
	"bytes"
	"context"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"time"

	teams "github.com/atc0005/go-teams-notify/v2"
	"github.com/atc0005/go-teams-notify/v2/adaptivecard"
	"github.com/go-logr/logr"

	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	logs "github.com/projectsveltos/libsveltos/lib/logsettings"
)

type teamsInfo struct {
	webhookUrl string
}

// TODO: It appears there is no support to send attachment to teams. If this holds, remove this
func (c *Collector) SendTeamsNotification(ctx context.Context, techsupportName string,
	notification *libsveltosv1beta1.Notification, compressedFile *os.File, logger logr.Logger) error {

	info, err := c.getTeamsInfo(ctx, notification)
	if err != nil {
		return err
	}

	l := logger.WithValues("webhookUrl", info.webhookUrl)
	l.V(logs.LogInfo).Info("send teams message")

	teamsClient := teams.NewTeamsClient()

	// Validate Teams Webhook expected format
	if teamsClient.ValidateWebhook(info.webhookUrl) != nil {
		l.V(logs.LogInfo).Info(fmt.Sprintf("failed to validate Teams webhook URL: %v", err))
		return err
	}

	message := fmt.Sprintf("techsupport instance name: %s collected at %s", techsupportName, time.Now())

	// Create adaptive card with the clusterName as the title of the message
	teamsMessage, err := adaptivecard.NewSimpleMessage(message, "Sveltos Techsupport", true)
	if err != nil {
		l.V(logs.LogInfo).Info(fmt.Sprintf("failed to create Teams message: %v", err))
		return err
	}

	// Send the meesage with the user provided webhook URL
	if teamsClient.Send(info.webhookUrl, teamsMessage) != nil {
		l.V(logs.LogInfo).Info(fmt.Sprintf("failed to send Teams message: %v", err))
		return err
	}

	err = c.sendFileToTeams(ctx, info.webhookUrl, compressedFile.Name())
	if err != nil {
		l.V(logs.LogInfo).Info(fmt.Sprintf("failed to send Teams file: %v", err))
		return err
	}

	return err
}

func (c *Collector) getTeamsInfo(ctx context.Context, notification *libsveltosv1beta1.Notification) (*teamsInfo, error) {
	secret, err := c.GetSecret(ctx, notification)
	if err != nil {
		return nil, err
	}

	webhookUrl, ok := secret.Data[libsveltosv1beta1.TeamsWebhookURL]
	if !ok {
		return nil, fmt.Errorf("secret does not contain webhook URL")
	}

	return &teamsInfo{webhookUrl: string(webhookUrl)}, nil
}

func (c *Collector) sendFileToTeams(ctx context.Context, webhookURL, filePath string) error {
	file, err := os.Open(filePath)
	if err != nil {
		return fmt.Errorf("failed to open file: %w", err)
	}
	defer file.Close()

	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)

	part, err := writer.CreateFormFile("file", filePath)
	if err != nil {
		return fmt.Errorf("failed to create form file: %w", err)
	}

	_, err = io.Copy(part, file)
	if err != nil {
		return fmt.Errorf("failed to copy file content: %w", err)
	}

	err = writer.Close()
	if err != nil {
		return fmt.Errorf("failed to close writer: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", webhookURL, body)
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", writer.FormDataContentType())

	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body) // Read response body for error details
		return fmt.Errorf("failed to send file to Teams, status code: %d, response: %s", resp.StatusCode, string(respBody))
	}

	return nil
}
