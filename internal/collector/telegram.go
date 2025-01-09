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
	"strconv"

	"github.com/go-logr/logr"
	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"

	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	logs "github.com/projectsveltos/libsveltos/lib/logsettings"
)

type telegramInfo struct {
	token  string
	chatID int64
}

func (c *Collector) deliverToTelegram(ctx context.Context, _ string,
	deliveryMethod *libsveltosv1beta1.DeliveryMethod, compressedFile *os.File, logger logr.Logger) error {

	info, err := c.getTelegramInfo(ctx, deliveryMethod)
	if err != nil {
		return err
	}

	l := logger.WithValues("chatID", info.chatID)
	l.V(logs.LogInfo).Info("send telegram message")

	bot, err := tgbotapi.NewBotAPI(info.token)
	if err != nil {
		l.V(logs.LogInfo).Info(fmt.Sprintf("failed to get telegram bot: %v", err))
		return err
	}

	l.V(logs.LogDebug).Info("sending message to channel")

	msg := tgbotapi.NewDocument(info.chatID, tgbotapi.FilePath(compressedFile.Name()))
	_, err = bot.Send(msg)
	return err
}

func (c *Collector) getTelegramInfo(ctx context.Context, deliveryMethod *libsveltosv1beta1.DeliveryMethod,
) (*telegramInfo, error) {

	secret, err := c.GetSecret(ctx, deliveryMethod)
	if err != nil {
		return nil, err
	}

	if secret.Data == nil {
		return nil, fmt.Errorf("secret data section is empty")
	}

	authToken, ok := secret.Data[libsveltosv1beta1.TelegramToken]
	if !ok {
		return nil, fmt.Errorf("secret does not contain telegram token")
	}

	chatIDData, ok := secret.Data[libsveltosv1beta1.TelegramChatID]
	if !ok {
		return nil, fmt.Errorf("secret does not contain telegram chatID")
	}

	str := string(chatIDData)
	chatID, err := strconv.ParseInt(str, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("failed to get chatID")
	}

	return &telegramInfo{token: string(authToken), chatID: chatID}, nil
}
