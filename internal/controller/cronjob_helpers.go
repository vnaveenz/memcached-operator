/*
Copyright 2026.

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

	"github.com/robfig/cron/v3"
	kbatch "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	batchv1 "tutorial.kubebuilder.io/project/api/v1"
)

// getScheduledTimeForJob returns the scheduled time from the job's annotations.
func getScheduledTimeForJob(job *kbatch.Job) (*time.Time, error) {
	timeRaw := job.Annotations[scheduledTimeAnnotation]
	if timeRaw == "" {
		return nil, nil
	}

	parsedTime, err := time.Parse(time.RFC3339, timeRaw)
	if err != nil {
		return nil, fmt.Errorf("unable to parse scheduled time %q: %w", timeRaw, err)
	}
	return &parsedTime, nil
}

// getNextSchedule returns the last missed run time and the next scheduled run time.
func getNextSchedule(cronJob *batchv1.CronJob, now time.Time) (time.Time, time.Time, error) {
	var earliestTime *metav1.Time

	if cronJob.Status.LastScheduleTime != nil {
		earliestTime = cronJob.Status.LastScheduleTime
	} else {
		earliestTime = &cronJob.CreationTimestamp
	}

	if cronJob.Spec.StartingDeadlineSeconds != nil {
		schedulingDeadline := now.Add(-time.Second * time.Duration(*cronJob.Spec.StartingDeadlineSeconds))

		if schedulingDeadline.After(earliestTime.Time) {
			earliestTime = &metav1.Time{Time: schedulingDeadline}
		}
	}

	if earliestTime.Time.After(now) {
		return time.Time{}, time.Time{}, nil
	}

	schedule, err := cron.ParseStandard(cronJob.Spec.Schedule)
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("unable to parse schedule %q: %w", cronJob.Spec.Schedule, err)
	}

	var lastMissed time.Time
	t := schedule.Next(earliestTime.Time)
	for !t.After(now) {
		lastMissed = t
		t = schedule.Next(t)
	}

	nextRun := t

	return lastMissed, nextRun, nil
}
