/*
Copyright 2026. Sveltos SRL. All rights reserved.

This file is part of Sveltos Enterprise. See the LICENSE file at the root
of this repository.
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
