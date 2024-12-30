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

package controller

import (
	"fmt"
	"time"

	"github.com/go-logr/logr"
	"github.com/robfig/cron"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	logs "github.com/projectsveltos/libsveltos/lib/logsettings"
)

// getNextScheduleTime gets the time of next schedule after last scheduled
func getNextScheduleTime(techsupport *libsveltosv1beta1.Techsupport, now time.Time) (*metav1.Time, error) {
	if techsupport.Spec.OnDemand {
		return &metav1.Time{Time: time.Now()}, nil
	}

	if techsupport.Spec.SchedulingConfig == nil {
		return nil, nil
	}

	sched, err := cron.ParseStandard(techsupport.Spec.SchedulingConfig.Schedule)
	if err != nil {
		return nil, fmt.Errorf("unparseable schedule %q: %w", techsupport.Spec.SchedulingConfig.Schedule, err)
	}

	var earliestTime time.Time
	if techsupport.Status.LastRunTime != nil {
		earliestTime = techsupport.Status.LastRunTime.Time
	} else {
		// If none found, then this is a recently created snapshot
		earliestTime = techsupport.CreationTimestamp.Time
	}
	if techsupport.Spec.SchedulingConfig.StartingDeadlineSeconds != nil {
		schedulingDeadline := now.Add(-time.Second *
			time.Duration(*techsupport.Spec.SchedulingConfig.StartingDeadlineSeconds))

		if schedulingDeadline.After(earliestTime) {
			earliestTime = schedulingDeadline
		}
	}

	starts := 0
	for t := sched.Next(earliestTime); t.Before(now); t = sched.Next(t) {
		const maxNumberOfFailures = 100
		starts++
		if starts > maxNumberOfFailures {
			return nil,
				fmt.Errorf("too many missed start times (> %d). Set or decrease .spec.startingDeadlineSeconds or check clock skew",
					maxNumberOfFailures)
		}
	}

	next := sched.Next(now)
	return &metav1.Time{Time: next}, nil
}

func shouldSchedule(techsupport *libsveltosv1beta1.Techsupport, logger logr.Logger) bool {
	if techsupport.Spec.OnDemand {
		return true
	}

	now := time.Now()
	logger.V(logs.LogInfo).Info(fmt.Sprintf("currently next schedule is %s",
		techsupport.Status.NextScheduleTime.Time))

	if now.Before(techsupport.Status.NextScheduleTime.Time) {
		logger.V(logs.LogInfo).Info("do not schedule yet")
		return false
	}

	// if last processed request was within 30 seconds, ignore it.
	// Avoid reprocessing spuriors back-to-back reconciliations
	if techsupport.Status.LastRunTime != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("last snapshot was requested at %s", techsupport.Status.LastRunTime))
		const ignoreTimeInSecond = 30
		diff := now.Sub(techsupport.Status.LastRunTime.Time)
		logger.V(logs.LogInfo).Info(fmt.Sprintf("Elapsed time since last snapshot in minutes %f",
			diff.Minutes()))
		return diff.Seconds() >= ignoreTimeInSecond
	}

	return true
}
