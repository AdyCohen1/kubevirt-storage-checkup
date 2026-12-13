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
 * Copyright 2026 Red Hat, Inc.
 *
 */

package k8s

import (
	"context"
	"fmt"
	"log"
	"slices"
	"strings"

	storagev1 "k8s.io/api/storage/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/kiagnose/kubevirt-storage-checkup/pkg/internal/checkup/shared"
	"github.com/kiagnose/kubevirt-storage-checkup/pkg/internal/config"
	"github.com/kiagnose/kubevirt-storage-checkup/pkg/internal/status"
)

type Client interface {
	ListStorageClasses(ctx context.Context) (*storagev1.StorageClassList, error)
	GetCSIDriver(ctx context.Context, name string) (*storagev1.CSIDriver, error)
}

const (
	ErrEmptyProvisioner               = "StorageClass %q has an empty provisioner"
	ErrPersistentLifecycleUnsupported = "CSIDriver %q does not declare Persistent volume lifecycle support"
	MessageStorageClassFound          = "StorageClass %q found; provisioner %q"
	MessageCSIDriverFound             = "CSIDriver %q found; Persistent lifecycle declared or defaulted"
	MessageSkipInvalidStorageClass    = "Skipped - StorageClass discovery did not succeed"
	MessageSkipStaticProvisioner      = "Skipped - selected StorageClass uses static provisioning"
	MessageSkipLegacyProvisioner      = "Skipped - CSI discovery for legacy provisioner %q is unsupported; " +
		"CSI migration was not evaluated"
	MessageCSIDriverNotFound = "Warning - no CSIDriver object found for provisioner %q; " +
		"the provisioner may be non-CSI or its CSI metadata may be missing"
)

type Checkup struct {
	client        Client
	checkupConfig config.Config
}

func New(client Client, checkupConfig config.Config) *Checkup {
	return &Checkup{
		client:        client,
		checkupConfig: checkupConfig,
	}
}

func (c *Checkup) Setup(ctx context.Context) error {
	return ctx.Err()
}

// DiscoverCluster validates the default StorageClass and resolves the StorageClasses to validate.
// It returns the check failures, newline-separated; a nil Discovery means listing failed.
func (c *Checkup) DiscoverCluster(ctx context.Context, results *status.ClusterResults) (*shared.Discovery, string, error) {
	log.Print("DiscoverCluster")

	if err := ctx.Err(); err != nil {
		return nil, "", err
	}

	scs, err := c.client.ListStorageClasses(ctx)
	if err != nil {
		wrapped := fmt.Errorf("list StorageClasses: %w", err)
		results.DefaultStorageClass.Set(status.CheckFailed, wrapped.Error())
		return nil, "", wrapped
	}

	discovery := &shared.Discovery{StorageClasses: scs}
	configured := c.checkupConfig.TargetStorageClasses()
	errStr := ""

	defaultSC, multipleDefaults := shared.FindDefaultStorageClass(scs)
	if defaultSC != nil {
		discovery.DefaultStorageClass = defaultSC.Name
	}
	switch {
	case multipleDefaults:
		// Fails even with configured StorageClasses, but the first default is still used.
		reportFailure(&results.DefaultStorageClass, &errStr, shared.ErrMultipleDefaultStorageClasses)
	case defaultSC != nil:
		results.DefaultStorageClass.Set(status.CheckPassed, defaultSC.Name)
	case len(configured) == 0:
		reportFailure(&results.DefaultStorageClass, &errStr, shared.ErrNoDefaultStorageClass)
	default:
		// The configured StorageClasses are still validated.
		results.DefaultStorageClass.Set(status.CheckWarning, shared.ErrNoDefaultStorageClass)
	}

	discovery.TargetNames = configured
	if len(configured) == 0 && discovery.DefaultStorageClass != "" {
		discovery.TargetNames = []string{discovery.DefaultStorageClass}
	}
	log.Printf("StorageClasses to validate: %v", discovery.TargetNames)

	return discovery, errStr, nil
}

// CheckTarget validates a StorageClass and its CSIDriver. It returns the Target when usable, and the
// check failures, newline-separated.
func (c *Checkup) CheckTarget(ctx context.Context, discovery *shared.Discovery, name string,
	results *status.TargetResults) (*shared.Target, string, error) {
	log.Printf("CheckTarget %q", name)

	if err := ctx.Err(); err != nil {
		return nil, "", err
	}

	errStr := ""
	sc := c.checkStorageClass(discovery, name, results, &errStr)

	driver, usable, err := c.checkCSIDriver(ctx, sc, &results.K8s.Checks.CSIDriverDiscovery, &errStr)
	if err != nil || !usable {
		return nil, errStr, err
	}

	return &shared.Target{StorageClass: sc, CSIDriver: driver}, errStr, nil
}

func (c *Checkup) checkStorageClass(discovery *shared.Discovery, name string, results *status.TargetResults,
	errStr *string) *storagev1.StorageClass {
	log.Print("checkStorageClass")
	result := &results.K8s.Checks.StorageClassDiscovery

	sc, err := shared.FindStorageClass(discovery.StorageClasses, name)
	if err != nil {
		reportFailure(result, errStr, err.Error())
		return nil
	}

	results.Provisioner = sc.Provisioner

	if strings.TrimSpace(sc.Provisioner) == "" {
		reportFailure(result, errStr, fmt.Sprintf(ErrEmptyProvisioner, sc.Name))
		return nil
	}

	message := fmt.Sprintf(MessageStorageClassFound, sc.Name, sc.Provisioner)
	log.Print(message)
	result.Set(status.CheckPassed, message)

	return sc
}

// checkCSIDriver returns the CSIDriver, nil when missing or not applicable, and whether the
// StorageClass is usable.
func (c *Checkup) checkCSIDriver(ctx context.Context, sc *storagev1.StorageClass, result *status.CheckResult,
	errStr *string) (*storagev1.CSIDriver, bool, error) {
	log.Print("checkCSIDriver")

	if sc == nil {
		result.Set(status.CheckNotRun, MessageSkipInvalidStorageClass)
		return nil, false, nil
	}

	if sc.Provisioner == "kubernetes.io/no-provisioner" {
		result.Set(status.CheckSkipped, MessageSkipStaticProvisioner)
		return nil, true, nil
	}

	if strings.HasPrefix(sc.Provisioner, "kubernetes.io/") {
		result.Set(status.CheckSkipped, fmt.Sprintf(MessageSkipLegacyProvisioner, sc.Provisioner))
		return nil, true, nil
	}

	driver, err := c.client.GetCSIDriver(ctx, sc.Provisioner)

	if k8serrors.IsNotFound(err) {
		// Missing discovery metadata alone does not prove driver failure.
		message := fmt.Sprintf(MessageCSIDriverNotFound, sc.Provisioner)
		log.Print(message)
		result.Set(status.CheckWarning, message)
		return nil, true, nil
	}

	if err != nil {
		wrapped := fmt.Errorf("get CSIDriver %q: %w", sc.Provisioner, err)
		result.Set(status.CheckFailed, wrapped.Error())
		return nil, false, wrapped
	}

	modes := driver.Spec.VolumeLifecycleModes

	// An empty list defaults to Persistent.
	if len(modes) > 0 &&
		!slices.Contains(modes, storagev1.VolumeLifecyclePersistent) {
		reportFailure(result, errStr, fmt.Sprintf(ErrPersistentLifecycleUnsupported, driver.Name))
		return nil, false, nil
	}

	message := fmt.Sprintf(MessageCSIDriverFound, driver.Name)
	log.Print(message)
	result.Set(status.CheckPassed, message)

	return driver, true, nil
}

func reportFailure(result *status.CheckResult, errStr *string, message string) {
	log.Print(message)
	result.Set(status.CheckFailed, message)
	appendSep(errStr, message)
}

func (c *Checkup) Teardown(_ context.Context) error {
	return nil
}

func appendSep(result *string, message string) {
	if *result != "" {
		*result += "\n"
	}
	*result += message
}
