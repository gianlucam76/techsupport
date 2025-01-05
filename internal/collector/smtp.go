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
	"time"

	"github.com/go-logr/logr"

	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	logs "github.com/projectsveltos/libsveltos/lib/logsettings"
	sveltosnotifications "github.com/projectsveltos/libsveltos/lib/notifications"
)

func (c *Collector) sendSMTPNotification(ctx context.Context, techsupportName string,
	notification *libsveltosv1beta1.Notification, compressedFile *os.File, logger logr.Logger) error {

	mailer, err := sveltosnotifications.NewMailer(ctx, c.Client, notification)
	if err != nil {
		return err
	}

	l := logger.WithValues("notification", notification.Name)
	l.V(logs.LogInfo).Info("send smtp message")

	message := fmt.Sprintf("techsupport instance name: %s collected at %s", techsupportName, time.Now())

	return mailer.SendMail("Sveltos TechSupport", message, false, compressedFile)
}
