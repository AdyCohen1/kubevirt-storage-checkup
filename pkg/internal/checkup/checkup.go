/*
 * This file is part of the kiagnose project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * Copyright 2023 Red Hat, Inc.
 *
 */

package checkup

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/kiagnose/kubevirt-storage-checkup/pkg/internal/checkup/k8s"
	"github.com/kiagnose/kubevirt-storage-checkup/pkg/internal/checkup/kubevirt"
	"github.com/kiagnose/kubevirt-storage-checkup/pkg/internal/checkup/shared"
	"github.com/kiagnose/kubevirt-storage-checkup/pkg/internal/config"
	"github.com/kiagnose/kubevirt-storage-checkup/pkg/internal/status"
)

type Client interface {
	k8s.Client
	kubevirt.Client
}

// Checkup runs the k8s checks, then the KubeVirt checks, on every requested StorageClass.
type Checkup struct {
	k8sCheckup      *k8s.Checkup
	kubevirtCheckup *kubevirt.Checkup
	results         status.Results
}

// New creates the checkup coordinator.
func New(client Client, namespace string, checkupConfig config.Config) *Checkup {
	return &Checkup{
		k8sCheckup:      k8s.New(client, checkupConfig),
		kubevirtCheckup: kubevirt.New(client, namespace, checkupConfig),
	}
}

func (c *Checkup) Setup(ctx context.Context) error {
	if err := c.k8sCheckup.Setup(ctx); err != nil {
		return err
	}

	return c.kubevirtCheckup.Setup(ctx)
}

// Run validates the cluster once, then each StorageClass; a failing StorageClass does not stop the
// others. Only cluster-wide API errors and context cancellation stop the run.
func (c *Checkup) Run(ctx context.Context) error {
	c.results = status.Results{Cluster: status.NewClusterResults(), Targets: []status.TargetResults{}}
	defer c.updateTargetStatuses()

	var failures failureList

	discovery, errStr, err := c.k8sCheckup.DiscoverCluster(ctx, &c.results.Cluster)
	failures.addMessages("", errStr)
	if err != nil {
		failures.addError("", err)
		c.results.Cluster.Error = err.Error()
		return failures.join()
	}

	targets, aborted := c.checkTargets(ctx, discovery, &failures)
	if aborted {
		c.results.Cluster.Error = ctx.Err().Error()
		return failures.join()
	}

	available, errStr, err := c.kubevirtCheckup.RunCluster(ctx, discovery, &c.results.Cluster)
	failures.addMessages("", errStr)
	if err != nil {
		failures.addError("", err)
		c.results.Cluster.Error = err.Error()
		return failures.join()
	}
	if !available {
		return failures.join()
	}

	c.runTargets(ctx, discovery, targets, &failures)
	return failures.join()
}

// checkTargets runs the k8s checks on every target; a nil entry is not usable. The bool reports a
// canceled context.
func (c *Checkup) checkTargets(ctx context.Context, discovery *shared.Discovery, failures *failureList) ([]*shared.Target, bool) {
	c.results.Targets = make([]status.TargetResults, len(discovery.TargetNames))
	targets := make([]*shared.Target, len(discovery.TargetNames))
	// Name all targets first, so unreached ones are still reported.
	for i, name := range discovery.TargetNames {
		c.results.Targets[i] = status.NewTargetResults(name, name == discovery.DefaultStorageClass)
	}

	for i, name := range discovery.TargetNames {
		if stopped(ctx, failures) {
			return targets, true
		}

		results := &c.results.Targets[i]
		prefix := failurePrefix(discovery, name)

		target, errStr, err := c.k8sCheckup.CheckTarget(ctx, discovery, name, results)
		failures.addMessages(prefix, errStr)
		if err != nil {
			results.K8s.Error = err.Error()
			failures.addError(prefix, err)
			if ctx.Err() != nil {
				return targets, true
			}
		}
		targets[i] = target
	}

	return targets, false
}

func (c *Checkup) runTargets(ctx context.Context, discovery *shared.Discovery, targets []*shared.Target, failures *failureList) {
	for i, target := range targets {
		if stopped(ctx, failures) {
			c.results.Cluster.Error = ctx.Err().Error()
			return
		}
		if target == nil {
			continue
		}

		results := &c.results.Targets[i]
		prefix := failurePrefix(discovery, target.Name())
		errStr, err := c.kubevirtCheckup.RunTarget(ctx, target, results)
		failures.addMessages(prefix, errStr)
		if err != nil {
			results.KubeVirt.Error = err.Error()
			failures.addError(prefix, err)
			if ctx.Err() != nil {
				c.results.Cluster.Error = ctx.Err().Error()
				return
			}
		}
	}
}

// stopped reports and records a done context. It is checked before each StorageClass, so the ones
// after a timeout are notRun, not failed by calls with the expired context.
func stopped(ctx context.Context, failures *failureList) bool {
	err := ctx.Err()
	if err == nil {
		return false
	}
	failures.addError("", err)
	return true
}

// updateTargetStatuses computes each target status from its checks. When an error stopped the run,
// unvalidated targets are notRun, not passed.
func (c *Checkup) updateTargetStatuses() {
	stopped := c.results.Cluster.Error != ""
	for i := range c.results.Targets {
		target := &c.results.Targets[i]
		target.UpdateStatus()
		if stopped && target.K8s.Status != status.CheckFailed && target.KubeVirt.Status == status.CheckNotRun {
			target.Status = status.CheckNotRun
		}
	}
}

func (c *Checkup) Teardown(ctx context.Context) error {
	kubevirtErr := c.kubevirtCheckup.Teardown(ctx)
	k8sErr := c.k8sCheckup.Teardown(ctx)

	return errors.Join(kubevirtErr, k8sErr)
}

func (c *Checkup) Results() status.Results {
	return c.results
}

func (c *Checkup) Config() config.Config {
	return c.kubevirtCheckup.Config()
}

// failurePrefix names the StorageClass in failure messages when more than one is validated.
func failurePrefix(discovery *shared.Discovery, storageClass string) string {
	if len(discovery.TargetNames) <= 1 {
		return ""
	}
	return fmt.Sprintf("[%s] ", storageClass)
}

// failureList collects check failures and errors in the order they happened.
type failureList []error

// addMessages records newline-separated failure messages, prefixing every line.
func (f *failureList) addMessages(prefix, messages string) {
	if messages == "" {
		return
	}
	lines := strings.Split(messages, "\n")
	for i := range lines {
		lines[i] = prefix + lines[i]
	}
	*f = append(*f, errors.New(strings.Join(lines, "\n")))
}

func (f *failureList) addError(prefix string, err error) {
	if prefix != "" {
		err = fmt.Errorf("%s%w", prefix, err)
	}
	*f = append(*f, err)
}

func (f failureList) join() error {
	return errors.Join(f...)
}
