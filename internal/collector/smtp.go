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
	corev1 "k8s.io/api/core/v1"

	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	logs "github.com/projectsveltos/libsveltos/lib/logsettings"
	sveltosnotifications "github.com/projectsveltos/libsveltos/lib/notifications"
)

func (c *Collector) deliverToSMTP(ctx context.Context, techsupportName string,
	deliveryMethod *libsveltosv1beta1.DeliveryMethod, compressedFile *os.File, logger logr.Logger) error {

	if deliveryMethod.SecretRef == nil {
		return fmt.Errorf("secretRef is not set")
	}

	mailer, err := sveltosnotifications.NewMailer(ctx, c.Client, &corev1.ObjectReference{
		Kind:       "Secret",
		APIVersion: apiVersionV1,
		Namespace:  deliveryMethod.SecretRef.Namespace,
		Name:       deliveryMethod.SecretRef.Name,
	})
	if err != nil {
		return err
	}

	l := logger.WithValues("notification", deliveryMethod.Name)
	l.V(logs.LogInfo).Info("send smtp message")

	message := fmt.Sprintf("techsupport instance name: %s collected at %s", techsupportName, time.Now())

	return mailer.SendMail("Sveltos TechSupport", message, false, compressedFile)
}
