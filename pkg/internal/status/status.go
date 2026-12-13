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

package status

import (
	"encoding/json"
	"strings"

	kstatus "github.com/kiagnose/kiagnose/kiagnose/status"
)

// Check statuses.
const (
	// CheckNotRun means a prerequisite was missing, for example KubeVirt is not installed.
	CheckNotRun = "notRun"
	// CheckSkipped means the check does not apply, for example live migration on a single node.
	CheckSkipped = "skipped"
	CheckPassed  = "passed"
	// CheckWarning means a problem was found that does not fail the checkup.
	CheckWarning = "warning"
	// CheckFailed means a problem was found that fails the checkup.
	CheckFailed = "failed"
)

var severity = map[string]int{
	"":           0,
	CheckNotRun:  0,
	CheckSkipped: 1,
	CheckPassed:  2,
	CheckWarning: 3,
	CheckFailed:  4,
}

// MostSevere returns the most severe of the given statuses, or CheckNotRun when none is given.
func MostSevere(statuses ...string) string {
	result := CheckNotRun
	for _, s := range statuses {
		if severity[s] > severity[result] {
			result = s
		}
	}
	return result
}

// Names is a list of object names that is encoded as [] instead of null when empty.
type Names []string

func (n Names) MarshalJSON() ([]byte, error) {
	if n == nil {
		return []byte("[]"), nil
	}
	return json.Marshal([]string(n))
}

// Text joins the names the way the flat ConfigMap results do.
func (n Names) Text() string {
	return strings.Join(n, "\n")
}

// CheckResult is the outcome of a check: the first line in Message, the rest in Details.
type CheckResult struct {
	Status  string   `json:"status"`
	Message string   `json:"message,omitempty"`
	Details []string `json:"details,omitempty"`
}

// Add records a line and raises Status to checkStatus when checkStatus is more severe.
func (r *CheckResult) Add(checkStatus, line string) {
	if r.Message == "" {
		r.Message = line
	} else {
		r.Details = append(r.Details, line)
	}
	r.Status = MostSevere(r.Status, checkStatus)
}

// Set replaces the result with a single line.
func (r *CheckResult) Set(checkStatus, message string) {
	*r = CheckResult{Status: checkStatus, Message: message}
}

// Text joins all lines the way the flat ConfigMap results do.
func (r CheckResult) Text() string {
	if r.Message == "" {
		return ""
	}
	return strings.Join(append([]string{r.Message}, r.Details...), "\n")
}

// ListResult is a check that reports the objects it found.
type ListResult struct {
	Status  string `json:"status"`
	Message string `json:"message,omitempty"`
	Items   Names  `json:"items"`
}

// SetItems records the found objects: passed when none, else statusWhenFound and message.
func (r *ListResult) SetItems(items []string, statusWhenFound, message string) {
	r.Items = items
	if len(items) == 0 {
		r.Status, r.Message = CheckPassed, ""
		return
	}
	r.Status, r.Message = statusWhenFound, message
}

// ClusterResults are the results that do not belong to a single StorageClass.
type ClusterResults struct {
	OCPVersion          string              `json:"ocpVersion"`
	CNVVersion          string              `json:"cnvVersion"`
	KubeVirt            CheckResult         `json:"kubevirt"`
	DefaultStorageClass CheckResult         `json:"defaultStorageClass"`
	StorageProfiles     StorageProfileLists `json:"storageProfiles"`
	Checks              ClusterChecks       `json:"checks"`
	// Error is the API error or timeout that stopped the run; unvalidated StorageClasses are notRun.
	Error string `json:"error,omitempty"`
}

// StorageProfileLists group the cluster StorageProfiles by capability.
type StorageProfileLists struct {
	WithSmartClone             Names `json:"withSmartClone"`
	WithRWX                    Names `json:"withRWX"`
	WithSpecClaimPropertySets  Names `json:"withSpecClaimPropertySets"`
	MissingVolumeSnapshotClass Names `json:"missingVolumeSnapshotClass"`
}

type ClusterChecks struct {
	StorageProfilesWithEmptyClaimPropertySets ListResult `json:"storageProfilesWithEmptyClaimPropertySets"`
	GoldenImagesNotUpToDate                   ListResult `json:"goldenImagesNotUpToDate"`
	GoldenImagesNoDataSource                  ListResult `json:"goldenImagesNoDataSource"`
	VMsWithNonVirtRbdStorageClass             ListResult `json:"vmsWithNonVirtRbdStorageClass"`
	VMsWithUnsetEfsStorageClass               ListResult `json:"vmsWithUnsetEfsStorageClass"`
}

// NewClusterResults returns cluster results with every check marked as not run.
func NewClusterResults() ClusterResults {
	notRun := ListResult{Status: CheckNotRun}
	return ClusterResults{
		KubeVirt:            CheckResult{Status: CheckNotRun},
		DefaultStorageClass: CheckResult{Status: CheckNotRun},
		Checks: ClusterChecks{
			StorageProfilesWithEmptyClaimPropertySets: notRun,
			GoldenImagesNotUpToDate:                   notRun,
			GoldenImagesNoDataSource:                  notRun,
			VMsWithNonVirtRbdStorageClass:             notRun,
			VMsWithUnsetEfsStorageClass:               notRun,
		},
	}
}

// TargetResults are the results for one validated StorageClass.
type TargetResults struct {
	StorageClass   string                `json:"storageClass"`
	Provisioner    string                `json:"provisioner,omitempty"`
	Default        bool                  `json:"default"`
	ExecutionID    string                `json:"executionId,omitempty"`
	Status         string                `json:"status"`
	StorageProfile *StorageProfileResult `json:"storageProfile,omitempty"`
	GoldenImage    *GoldenImageResult    `json:"goldenImage,omitempty"`
	K8s            K8sResults            `json:"k8s"`
	KubeVirt       KubeVirtResults       `json:"kubevirt"`
}

// StorageProfileResult describes the CDI StorageProfile of the target StorageClass.
type StorageProfileResult struct {
	SmartClone                 bool `json:"smartClone"`
	RWX                        bool `json:"rwx"`
	EmptyClaimPropertySets     bool `json:"emptyClaimPropertySets"`
	SpecClaimPropertySets      bool `json:"specClaimPropertySets"`
	MissingVolumeSnapshotClass bool `json:"missingVolumeSnapshotClass"`
}

// GoldenImageResult identifies the golden image the target VMs were cloned from.
type GoldenImageResult struct {
	Kind         string `json:"kind"`
	Name         string `json:"name"`
	StorageClass string `json:"storageClass,omitempty"`
	// Copy is the DataVolume the VM disks are cloned from, when the golden image is on another StorageClass.
	Copy string `json:"copy,omitempty"`
}

type K8sResults struct {
	Status string    `json:"status"`
	Error  string    `json:"error,omitempty"`
	Checks K8sChecks `json:"checks"`
}

type K8sChecks struct {
	StorageClassDiscovery CheckResult `json:"storageClassDiscovery"`
	CSIDriverDiscovery    CheckResult `json:"csiDriverDiscovery"`
}

// KubeVirtResults are the KubeVirt checks of one StorageClass. When they did not run, the reason is
// in its k8s results, ClusterResults.KubeVirt or ClusterResults.Error.
type KubeVirtResults struct {
	Status string         `json:"status"`
	Error  string         `json:"error,omitempty"`
	Checks KubeVirtChecks `json:"checks"`
}

type KubeVirtChecks struct {
	PVCBound              CheckResult `json:"pvcBound"`
	VMBootFromGoldenImage CheckResult `json:"vmBootFromGoldenImage"`
	VMVolumeClone         CheckResult `json:"vmVolumeClone"`
	GoldenImageCopy       CheckResult `json:"goldenImageCopy"`
	VMHotplugVolume       CheckResult `json:"vmHotplugVolume"`
	VMLiveMigration       CheckResult `json:"vmLiveMigration"`
	VMSnapshot            CheckResult `json:"vmSnapshot"`
	VMRestore             CheckResult `json:"vmRestore"`
	ConcurrentVMBoot      CheckResult `json:"concurrentVMBoot"`
}

func (k KubeVirtChecks) all() []CheckResult {
	return []CheckResult{k.PVCBound, k.VMBootFromGoldenImage, k.VMVolumeClone, k.GoldenImageCopy, k.VMHotplugVolume,
		k.VMLiveMigration, k.VMSnapshot, k.VMRestore, k.ConcurrentVMBoot}
}

// NewTargetResults returns the results of a StorageClass with every check marked as not run.
func NewTargetResults(storageClass string, isDefault bool) TargetResults {
	notRun := CheckResult{Status: CheckNotRun}
	return TargetResults{
		StorageClass: storageClass,
		Default:      isDefault,
		Status:       CheckNotRun,
		K8s: K8sResults{
			Status: CheckNotRun,
			Checks: K8sChecks{StorageClassDiscovery: notRun, CSIDriverDiscovery: notRun},
		},
		KubeVirt: KubeVirtResults{
			Status: CheckNotRun,
			Checks: KubeVirtChecks{
				PVCBound: notRun, VMBootFromGoldenImage: notRun, VMVolumeClone: notRun, GoldenImageCopy: notRun,
				VMHotplugVolume: notRun,
				VMLiveMigration: notRun, VMSnapshot: notRun, VMRestore: notRun, ConcurrentVMBoot: notRun,
			},
		},
	}
}

// UpdateStatus recomputes the section and target statuses from the checks.
func (t *TargetResults) UpdateStatus() {
	t.K8s.Status = sectionStatus(t.K8s.Error, t.K8s.Checks.StorageClassDiscovery, t.K8s.Checks.CSIDriverDiscovery)
	t.KubeVirt.Status = sectionStatus(t.KubeVirt.Error, t.KubeVirt.Checks.all()...)
	t.Status = MostSevere(t.K8s.Status, t.KubeVirt.Status)
}

func sectionStatus(sectionErr string, checks ...CheckResult) string {
	if sectionErr != "" {
		return CheckFailed
	}
	statuses := make([]string, 0, len(checks))
	for _, check := range checks {
		statuses = append(statuses, check.Status)
	}
	return MostSevere(statuses...)
}

// Results are the checkup results: cluster-wide results and one entry per validated StorageClass.
type Results struct {
	Cluster ClusterResults  `json:"cluster"`
	Targets []TargetResults `json:"targets"`
}

type Status struct {
	kstatus.Status
	Results
}
