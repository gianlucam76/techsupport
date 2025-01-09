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
	"io"
	"os"
	"time"

	"github.com/bwmarrin/discordgo"
	"github.com/go-logr/logr"

	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	logs "github.com/projectsveltos/libsveltos/lib/logsettings"
)

type discordInfo struct {
	token    string
	serverID string
}

func (c *Collector) deliverToDiscord(ctx context.Context, techsupportName string,
	deliveryMethod *libsveltosv1beta1.DeliveryMethod, compressedFile *os.File, logger logr.Logger) error {

	info, err := c.getDiscordInfo(ctx, deliveryMethod)
	if err != nil {
		return err
	}

	l := logger.WithValues("room", info.serverID)
	l.V(logs.LogInfo).Info("send discord message")

	// Create a new Discord session using the provided token
	dg, err := discordgo.New("Bot " + info.token)
	if err != nil {
		l.V(logs.LogInfo).Info("failed to get discord session")
		return err
	}

	// Open the temporary file for reading
	withFileReader := func() (io.Reader, error) {
		var fileContentReader *os.File
		fileContentReader, err = os.Open(compressedFile.Name())
		if err != nil {
			return nil, fmt.Errorf("error opening file: %w", err)
		}

		return fileContentReader, nil
	}

	// Create the attachment object
	fileReader, err := withFileReader()
	if err != nil {
		return err
	}

	message := fmt.Sprintf("techsupport instance name: %s collected at %s", techsupportName, time.Now())

	// Create a new message with both a text content and the file attachment
	_, err = dg.ChannelMessageSendComplex(info.serverID, &discordgo.MessageSend{
		Content: message,
		Files: []*discordgo.File{
			{
				Name:   compressedFile.Name(),
				Reader: fileReader,
			},
		},
	})

	return err
}

func (c *Collector) getDiscordInfo(ctx context.Context, deliveryMethod *libsveltosv1beta1.DeliveryMethod,
) (*discordInfo, error) {

	secret, err := c.GetSecret(ctx, deliveryMethod)
	if err != nil {
		return nil, err
	}

	if secret.Data == nil {
		return nil, fmt.Errorf("secret data section is empty")
	}

	authToken, ok := secret.Data[libsveltosv1beta1.DiscordToken]
	if !ok {
		return nil, fmt.Errorf("secret does not contain discord token")
	}

	serverID, ok := secret.Data[libsveltosv1beta1.DiscordChannelID]
	if !ok {
		return nil, fmt.Errorf("secret does not contain discord channel id")
	}

	return &discordInfo{token: string(authToken), serverID: string(serverID)}, nil
}
