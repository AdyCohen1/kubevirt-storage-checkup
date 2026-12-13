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

package reporter

import (
	"encoding/json"
	"fmt"
	"maps"
	"reflect"

	"k8s.io/client-go/kubernetes"

	kreporter "github.com/kiagnose/kiagnose/kiagnose/reporter"

	"github.com/kiagnose/kubevirt-storage-checkup/pkg/internal/status"
)

const (
	// ReportKey holds the full JSON report. kiagnose stores it as status.result.report.
	ReportKey     = "report"
	ReportVersion = "v1"

	// Summary keys of the selected StorageClass, derived from the report.
	K8sStatusKey       = "k8s.status"
	KubeVirtStatusKey  = "kubevirt.status"
	KubeVirtMessageKey = "kubevirt.message"

	SelectedStorageClassKey                      = "selectedStorageClass"
	K8sProvisionerKey                            = "k8s.provisioner"
	K8sStorageClassDiscoveryKey                  = "k8s.storageClassDiscovery"
	K8sCSIDriverDiscoveryKey                     = "k8s.csiDriverDiscovery"
	OCPVersionKey                                = "ocpVersion"
	CNVVersionKey                                = "cnvVersion"
	DefaultStorageClassKey                       = "defaultStorageClass"
	PVCBoundKey                                  = "pvcBound"
	StorageProfilesWithEmptyClaimPropertySetsKey = "storageProfilesWithEmptyClaimPropertySets"
	StorageProfilesWithSpecClaimPropertySetsKey  = "storageProfilesWithSpecClaimPropertySets"
	StorageProfilesWithSmartCloneKey             = "storageProfilesWithSmartClone"
	StorageProfilesWithRWXKey                    = "storageProfilesWithRWX"
	StorageProfileMissingVolumeSnapshotClassKey  = "storageProfileMissingVolumeSnapshotClass"
	GoldenImagesNotUpToDateKey                   = "goldenImagesNotUpToDate"
	GoldenImagesNoDataSourceKey                  = "goldenImagesNoDataSource"
	VMsWithNonVirtRbdStorageClassKey             = "vmsWithNonVirtRbdStorageClass"
	VMsWithUnsetEfsStorageClassKey               = "vmsWithUnsetEfsStorageClass"
	VMBootFromGoldenImageKey                     = "vmBootFromGoldenImage"
	VMVolumeCloneKey                             = "vmVolumeClone"
	VMLiveMigrationKey                           = "vmLiveMigration"
	VMHotplugVolumeKey                           = "vmHotplugVolume"
	ConcurrentVMBootKey                          = "concurrentVMBoot"
	VMSnapshotKey                                = "vmSnapshot"
	VMRestoreKey                                 = "vmRestore"
)

const (
	MessageNotRunNoStorageClass  = "Not run - no storage class was validated"
	MessageNotRunK8sChecksFailed = "Not run - the Kubernetes/CSI checks of the storage class failed"
	MessageNotRunUnknownReason   = "Not run - see status.failureReason"
	notRunPrefix                 = "Not run - "
)

// Report is the JSON document stored under ReportKey.
type Report struct {
	Version string                 `json:"version"`
	Summary Summary                `json:"summary"`
	Cluster status.ClusterResults  `json:"cluster"`
	Targets []status.TargetResults `json:"targets"`
}

type Summary struct {
	Status              string       `json:"status"`
	FailedClusterChecks status.Names `json:"failedClusterChecks"`
	PassedTargets       status.Names `json:"passedTargets"`
	FailedTargets       status.Names `json:"failedTargets"`
	NotRunTargets       status.Names `json:"notRunTargets"`
}

type Reporter struct {
	kreporter.Reporter
}

func New(c kubernetes.Interface, configMapNamespace, configMapName string) *Reporter {
	r := kreporter.New(c, configMapNamespace, configMapName)
	return &Reporter{*r}
}

func (r *Reporter) Report(checkupStatus status.Status) error {
	if !r.Reporter.HasData() {
		return r.Reporter.Report(checkupStatus.Status)
	}

	checkupStatus.Succeeded = len(checkupStatus.FailureReason) == 0

	report := NewReport(checkupStatus.Results, checkupStatus.Succeeded)
	results := FormatResults(checkupStatus.Results)
	if len(results) > 0 {
		maps.Copy(results, report.SummaryKeys())
	}
	payload, err := json.Marshal(report)
	if err != nil {
		return fmt.Errorf("encode checkup report: %w", err)
	}
	results[ReportKey] = string(payload)
	checkupStatus.Status.Results = results

	return r.Reporter.Report(checkupStatus.Status)
}

// NewReport builds the JSON report from the checkup results.
func NewReport(results status.Results, succeeded bool) Report {
	report := Report{
		Version: ReportVersion,
		Cluster: results.Cluster,
		Targets: results.Targets,
		Summary: Summary{Status: status.CheckPassed},
	}
	if report.Targets == nil {
		report.Targets = []status.TargetResults{}
	}
	if !succeeded {
		report.Summary.Status = status.CheckFailed
	}

	cluster := results.Cluster
	clusterChecks := []struct {
		name   string
		status string
	}{
		{"defaultStorageClass", cluster.DefaultStorageClass.Status},
		{"kubevirt", cluster.KubeVirt.Status},
		{"storageProfilesWithEmptyClaimPropertySets", cluster.Checks.StorageProfilesWithEmptyClaimPropertySets.Status},
		{"goldenImagesNotUpToDate", cluster.Checks.GoldenImagesNotUpToDate.Status},
		{"goldenImagesNoDataSource", cluster.Checks.GoldenImagesNoDataSource.Status},
		{"vmsWithNonVirtRbdStorageClass", cluster.Checks.VMsWithNonVirtRbdStorageClass.Status},
		{"vmsWithUnsetEfsStorageClass", cluster.Checks.VMsWithUnsetEfsStorageClass.Status},
	}
	for _, check := range clusterChecks {
		if check.status == status.CheckFailed {
			report.Summary.FailedClusterChecks = append(report.Summary.FailedClusterChecks, check.name)
		}
	}

	for i := range report.Targets {
		target := &report.Targets[i]
		switch target.Status {
		case status.CheckFailed:
			report.Summary.FailedTargets = append(report.Summary.FailedTargets, target.StorageClass)
		case status.CheckNotRun:
			report.Summary.NotRunTargets = append(report.Summary.NotRunTargets, target.StorageClass)
		default:
			report.Summary.PassedTargets = append(report.Summary.PassedTargets, target.StorageClass)
		}
	}

	return report
}

// SummaryKeys returns the k8s.* and kubevirt.* keys of the first StorageClass. kubevirt.message is
// set only when the KubeVirt checks did not run, and says why.
func (r Report) SummaryKeys() map[string]string {
	if len(r.Targets) == 0 {
		return map[string]string{
			K8sStatusKey:       status.CheckNotRun,
			KubeVirtStatusKey:  status.CheckNotRun,
			KubeVirtMessageKey: MessageNotRunNoStorageClass,
		}
	}

	target := r.Targets[0]
	return map[string]string{
		K8sStatusKey:       target.K8s.Status,
		KubeVirtStatusKey:  target.KubeVirt.Status,
		KubeVirtMessageKey: r.kubeVirtNotRunReason(target),
	}
}

// kubeVirtNotRunReason returns why the target's KubeVirt checks did not run, or "" when they ran:
// its own k8s failure first, then the cluster results.
func (r Report) kubeVirtNotRunReason(target status.TargetResults) string {
	switch {
	case target.KubeVirt.Status != status.CheckNotRun:
		return ""
	case target.K8s.Error != "":
		return notRunPrefix + target.K8s.Error
	case target.K8s.Status == status.CheckFailed:
		return MessageNotRunK8sChecksFailed
	case r.Cluster.KubeVirt.Status == status.CheckNotRun && r.Cluster.KubeVirt.Message != "":
		return r.Cluster.KubeVirt.Message
	case r.Cluster.Error != "":
		return notRunPrefix + r.Cluster.Error
	default:
		return MessageNotRunUnknownReason
	}
}

// FormatResults returns the flat keys: the cluster results and the first StorageClass's results.
// Every key is written, empty when unset, as kiagnose never deletes a key from an earlier run.
func FormatResults(checkupResults status.Results) map[string]string {
	if reflect.DeepEqual(checkupResults, status.Results{}) {
		return map[string]string{}
	}

	cluster := checkupResults.Cluster
	var target status.TargetResults
	if len(checkupResults.Targets) > 0 {
		target = checkupResults.Targets[0]
	}
	checks := target.KubeVirt.Checks

	formattedResults := map[string]string{
		OCPVersionKey:          cluster.OCPVersion,
		CNVVersionKey:          cluster.CNVVersion,
		DefaultStorageClassKey: cluster.DefaultStorageClass.Message,
		PVCBoundKey:            checks.PVCBound.Text(),
		StorageProfilesWithEmptyClaimPropertySetsKey: cluster.Checks.StorageProfilesWithEmptyClaimPropertySets.Items.Text(),
		StorageProfilesWithSpecClaimPropertySetsKey:  cluster.StorageProfiles.WithSpecClaimPropertySets.Text(),
		StorageProfilesWithSmartCloneKey:             cluster.StorageProfiles.WithSmartClone.Text(),
		StorageProfilesWithRWXKey:                    cluster.StorageProfiles.WithRWX.Text(),
		StorageProfileMissingVolumeSnapshotClassKey:  cluster.StorageProfiles.MissingVolumeSnapshotClass.Text(),
		GoldenImagesNotUpToDateKey:                   cluster.Checks.GoldenImagesNotUpToDate.Items.Text(),
		GoldenImagesNoDataSourceKey:                  cluster.Checks.GoldenImagesNoDataSource.Items.Text(),
		VMsWithNonVirtRbdStorageClassKey:             cluster.Checks.VMsWithNonVirtRbdStorageClass.Items.Text(),
		VMsWithUnsetEfsStorageClassKey:               cluster.Checks.VMsWithUnsetEfsStorageClass.Items.Text(),
		VMBootFromGoldenImageKey:                     checks.VMBootFromGoldenImage.Text(),
		VMVolumeCloneKey:                             checks.VMVolumeClone.Text(),
		VMLiveMigrationKey:                           checks.VMLiveMigration.Text(),
		VMHotplugVolumeKey:                           checks.VMHotplugVolume.Text(),
		ConcurrentVMBootKey:                          checks.ConcurrentVMBoot.Text(),
		VMSnapshotKey:                                checks.VMSnapshot.Text(),
		VMRestoreKey:                                 checks.VMRestore.Text(),
		SelectedStorageClassKey:                      target.StorageClass,
		K8sProvisionerKey:                            target.Provisioner,
		K8sStorageClassDiscoveryKey:                  target.K8s.Checks.StorageClassDiscovery.Text(),
		K8sCSIDriverDiscoveryKey:                     target.K8s.Checks.CSIDriverDiscovery.Text(),
	}

	return formattedResults
}
