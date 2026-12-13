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

package checkup_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	snapshotv1 "github.com/kubernetes-csi/external-snapshotter/client/v4/apis/volumesnapshot/v1"
	configv1 "github.com/openshift/api/config/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kvcorev1 "kubevirt.io/api/core/v1"
	cdiv1 "kubevirt.io/containerized-data-importer-api/pkg/apis/core/v1beta1"

	"github.com/kiagnose/kubevirt-storage-checkup/pkg/internal/checkup"
	"github.com/kiagnose/kubevirt-storage-checkup/pkg/internal/checkup/kubevirt"
	"github.com/kiagnose/kubevirt-storage-checkup/pkg/internal/checkup/shared"
	"github.com/kiagnose/kubevirt-storage-checkup/pkg/internal/config"
	"github.com/kiagnose/kubevirt-storage-checkup/pkg/internal/reporter"
	"github.com/kiagnose/kubevirt-storage-checkup/pkg/internal/status"
)

const (
	coordinatorStorageClass = "test-sc"
	coordinatorCSIDriver    = "test.csi.example.com"
)

// coordinatorClientStub serves the k8s and cluster checks on an empty cluster, and a run up to the
// PVC check; other KubeVirt calls panic. Like a real client, its calls fail once ctx is done.
type coordinatorClientStub struct {
	checkup.Client
	storageErr, vmiErr, cdiErr error
	storageProfilesErr         error
	noCDI, noDefault           bool
	vmiCalled, cdiCalled       bool
	csiName, vmiNamespace      string
	extraStorageClass          string
	// cancelOnCall names the client method that calls cancel, like spec.timeout expiring there.
	cancelOnCall string
	// cancelAfterCall names the client method that calls cancel after succeeding.
	cancelAfterCall string
	cancel          context.CancelFunc
}

func (c *coordinatorClientStub) cancelAfter(method string) {
	if method == c.cancelAfterCall {
		c.cancel()
	}
}

func (c *coordinatorClientStub) cancelOn(ctx context.Context, method string) error {
	if method != c.cancelOnCall {
		return nil
	}
	c.cancel()
	return ctx.Err()
}

func (c *coordinatorClientStub) ListStorageClasses(_ context.Context) (*storagev1.StorageClassList, error) {
	annotations := map[string]string{shared.AnnDefaultStorageClass: "true"}
	if c.noDefault {
		annotations = nil
	}
	list := &storagev1.StorageClassList{Items: []storagev1.StorageClass{{
		ObjectMeta:  metav1.ObjectMeta{Name: coordinatorStorageClass, Annotations: annotations},
		Provisioner: coordinatorCSIDriver,
	}}}
	if c.extraStorageClass != "" {
		list.Items = append(list.Items, storagev1.StorageClass{
			ObjectMeta: metav1.ObjectMeta{Name: c.extraStorageClass}, Provisioner: coordinatorCSIDriver,
		})
	}
	return list, c.storageErr
}

func (c *coordinatorClientStub) GetCSIDriver(ctx context.Context, name string) (*storagev1.CSIDriver, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.csiName = name
	if err := c.cancelOn(ctx, "GetCSIDriver"); err != nil {
		return nil, err
	}
	c.cancelAfter("GetCSIDriver")
	return &storagev1.CSIDriver{ObjectMeta: metav1.ObjectMeta{Name: name}}, nil
}

func (c *coordinatorClientStub) ListVirtualMachinesInstances(
	_ context.Context, namespace string,
) (*kvcorev1.VirtualMachineInstanceList, error) {
	c.vmiCalled, c.vmiNamespace = true, namespace
	return &kvcorev1.VirtualMachineInstanceList{}, c.vmiErr
}

func (c *coordinatorClientStub) ListCDIs(_ context.Context) (*cdiv1.CDIList, error) {
	c.cdiCalled = true
	result := &cdiv1.CDIList{}
	if !c.noCDI {
		result.Items = []cdiv1.CDI{{}}
	}
	return result, c.cdiErr
}

func (c *coordinatorClientStub) GetClusterVersion(_ context.Context, _ string) (*configv1.ClusterVersion, error) {
	return nil, errors.New("not an OpenShift cluster")
}

func (c *coordinatorClientStub) ListStorageProfiles(_ context.Context) (*cdiv1.StorageProfileList, error) {
	return &cdiv1.StorageProfileList{}, c.storageProfilesErr
}

func (c *coordinatorClientStub) ListVolumeSnapshotClasses(_ context.Context) (*snapshotv1.VolumeSnapshotClassList, error) {
	return &snapshotv1.VolumeSnapshotClassList{}, nil
}

func (c *coordinatorClientStub) ListNamespaces(_ context.Context) (*corev1.NamespaceList, error) {
	return &corev1.NamespaceList{}, nil
}

func (c *coordinatorClientStub) GetNamespace(_ context.Context, name string) (*corev1.Namespace, error) {
	return nil, k8serrors.NewNotFound(schema.GroupResource{Resource: "namespaces"}, name)
}

func (c *coordinatorClientStub) CreateDataVolume(ctx context.Context, _ string, _ *cdiv1.DataVolume) (*cdiv1.DataVolume, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, c.cancelOn(ctx, "CreateDataVolume")
}

func (c *coordinatorClientStub) GetPersistentVolumeClaim(ctx context.Context, namespace, name string) (
	*corev1.PersistentVolumeClaim, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}, nil
}

func (c *coordinatorClientStub) DeleteDataVolume(ctx context.Context, _, _ string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.cancelAfter("DeleteDataVolume")
	return nil
}

func TestCoordinatorCheckupBoundaries(t *testing.T) {
	vmiResource := schema.GroupResource{Group: "kubevirt.io", Resource: "virtualmachineinstances"}
	cdiResource := schema.GroupResource{Group: "cdi.kubevirt.io", Resource: "cdis"}
	storageErr := errors.New("storage API unavailable")
	vmiForbidden := k8serrors.NewForbidden(vmiResource, "", errors.New("access denied"))
	cdiForbidden := k8serrors.NewForbidden(cdiResource, "", errors.New("access denied"))

	tests := []struct {
		name                string
		storageErr          error
		vmiErr, cdiErr      error
		noCDI               bool
		wantErr             error
		wantVMI, wantCDI    bool
		wantKubeVirt        string
		wantKubeVirtMessage string
	}{
		{name: "k8s checkup failure prevents KubeVirt calls", storageErr: storageErr, wantErr: storageErr},
		{
			name: "missing KubeVirt API skips KubeVirt checkup", wantVMI: true,
			vmiErr:       k8serrors.NewNotFound(vmiResource, ""),
			wantKubeVirt: status.CheckNotRun, wantKubeVirtMessage: kubevirt.MessageNotRunKubeVirtAPIUnavailable,
		},
		{
			name: "missing CDI API skips KubeVirt checkup", wantVMI: true, wantCDI: true,
			cdiErr:       k8serrors.NewNotFound(cdiResource, ""),
			wantKubeVirt: status.CheckNotRun, wantKubeVirtMessage: kubevirt.MessageNotRunCDIAPIUnavailable,
		},
		{
			name: "no CDI installation skips KubeVirt checkup", noCDI: true, wantVMI: true, wantCDI: true,
			wantKubeVirt: status.CheckNotRun, wantKubeVirtMessage: kubevirt.MessageNotRunNoCDIInstallation,
		},
		{
			name: "KubeVirt permission error is propagated", vmiErr: vmiForbidden, wantErr: vmiForbidden, wantVMI: true,
			wantKubeVirt: status.CheckNotRun,
		},
		{
			name: "CDI permission error is propagated", cdiErr: cdiForbidden, wantErr: cdiForbidden,
			wantVMI: true, wantCDI: true,
			wantKubeVirt: status.CheckNotRun,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := &coordinatorClientStub{
				storageErr: tc.storageErr, vmiErr: tc.vmiErr, cdiErr: tc.cdiErr, noCDI: tc.noCDI,
			}
			cfg := config.Config{StorageClass: coordinatorStorageClass}
			runner := checkup.New(client, "target-ns", cfg)

			require.NoError(t, runner.Setup(context.Background()))

			err := runner.Run(context.Background())
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tc.wantVMI, client.vmiCalled)
			require.Equal(t, tc.wantCDI, client.cdiCalled)
			if tc.wantVMI {
				require.Equal(t, metav1.NamespaceAll, client.vmiNamespace)
			}

			results := runner.Results()
			formatted := reporter.FormatResults(results)

			if tc.storageErr != nil {
				require.Empty(t, client.csiName)
				require.Empty(t, results.Targets)
				require.Equal(t, status.CheckFailed, results.Cluster.DefaultStorageClass.Status)
				require.Contains(t, results.Cluster.DefaultStorageClass.Message, storageErr.Error())
				require.Equal(t, "list StorageClasses: "+storageErr.Error(), results.Cluster.Error)
				require.NoError(t, runner.Teardown(context.Background()))
				return
			}

			require.Len(t, results.Targets, 1)
			target := results.Targets[0]
			require.Equal(t, coordinatorCSIDriver, client.csiName)
			require.True(t, target.Default)
			require.Equal(t, status.CheckPassed, target.K8s.Status)
			require.Equal(t, tc.wantKubeVirt, results.Cluster.KubeVirt.Status)
			requireKubeVirtNotRunOnTarget(t, results, tc.wantErr, tc.wantKubeVirtMessage)

			require.Equal(t, coordinatorStorageClass, formatted[reporter.SelectedStorageClassKey])
			require.Equal(t, coordinatorStorageClass, formatted[reporter.DefaultStorageClassKey])
			require.Equal(t, coordinatorCSIDriver, formatted[reporter.K8sProvisionerKey])
			require.Equal(t, target.K8s.Checks.StorageClassDiscovery.Message, formatted[reporter.K8sStorageClassDiscoveryKey])
			require.Equal(t, target.K8s.Checks.CSIDriverDiscovery.Message, formatted[reporter.K8sCSIDriverDiscoveryKey])

			require.NoError(t, runner.Teardown(context.Background()))
		})
	}
}

// requireKubeVirtNotRunOnTarget checks the only StorageClass when its KubeVirt checks did not run:
// it passes without an error (no KubeVirt), and is notRun when an error stopped the run.
func requireKubeVirtNotRunOnTarget(t *testing.T, results status.Results, wantErr error, wantReason string) {
	t.Helper()
	target := results.Targets[0]
	require.Empty(t, target.KubeVirt.Error)
	require.Equal(t, status.CheckNotRun, target.KubeVirt.Status)

	wantSummaryReason := wantReason
	if wantErr != nil {
		wantSummaryReason = "Not run - " + results.Cluster.Error
	}
	require.Equal(t, map[string]string{
		reporter.K8sStatusKey:       status.CheckPassed,
		reporter.KubeVirtStatusKey:  status.CheckNotRun,
		reporter.KubeVirtMessageKey: wantSummaryReason,
	}, reporter.NewReport(results, wantErr == nil).SummaryKeys())

	if wantErr == nil {
		require.Empty(t, results.Cluster.Error)
		require.Equal(t, wantReason, results.Cluster.KubeVirt.Message)
		require.Equal(t, status.CheckPassed, target.Status)
		return
	}
	require.Contains(t, results.Cluster.Error, wantErr.Error())
	require.Equal(t, status.CheckNotRun, target.Status)
}

func TestCoordinatorReportsEveryStorageClass(t *testing.T) {
	client := &coordinatorClientStub{noCDI: true}
	cfg := config.Config{StorageClass: coordinatorStorageClass, StorageClasses: []string{"missing"}}
	runner := checkup.New(client, "target-ns", cfg)

	err := runner.Run(context.Background())
	require.ErrorContains(t, err, `[missing] storage class "missing" not found`)

	results := runner.Results()
	require.Len(t, results.Targets, 2)

	usable, missing := results.Targets[0], results.Targets[1]
	require.Equal(t, coordinatorStorageClass, usable.StorageClass)
	require.Equal(t, kubevirt.MessageNotRunNoCDIInstallation, results.Cluster.KubeVirt.Message)

	require.Equal(t, status.CheckPassed, usable.K8s.Status)
	require.Equal(t, status.CheckNotRun, usable.KubeVirt.Status)
	require.Equal(t, status.CheckPassed, usable.Status)

	require.Equal(t, "missing", missing.StorageClass)
	require.Equal(t, status.CheckFailed, missing.K8s.Status)
	require.Equal(t, status.CheckFailed, missing.K8s.Checks.StorageClassDiscovery.Status)
	require.Equal(t, `storage class "missing" not found`, missing.K8s.Checks.StorageClassDiscovery.Message)
	require.Equal(t, status.CheckNotRun, missing.KubeVirt.Status)
	require.Equal(t, status.CheckFailed, missing.Status)
}

func TestCoordinatorWithoutUsableStorageClassStillChecksKubeVirt(t *testing.T) {
	client := &coordinatorClientStub{noDefault: true, noCDI: true}
	runner := checkup.New(client, "target-ns", config.Config{})

	err := runner.Run(context.Background())
	require.ErrorContains(t, err, shared.ErrNoDefaultStorageClass)

	results := runner.Results()
	require.Empty(t, results.Targets)
	require.Equal(t, status.CheckFailed, results.Cluster.DefaultStorageClass.Status)
	require.True(t, client.cdiCalled, "KubeVirt cluster checks must run without a usable StorageClass")
	require.Equal(t, kubevirt.MessageNotRunNoCDIInstallation, results.Cluster.KubeVirt.Message)
	require.Equal(t, shared.ErrNoDefaultStorageClass, reporter.FormatResults(results)[reporter.DefaultStorageClassKey])
}

// An API error after the KubeVirt availability check stops the run, reported once in cluster.error.
// A usable StorageClass is then notRun; one that failed its k8s checks stays failed.
func TestCoordinatorReportsKubeVirtClusterCheckError(t *testing.T) {
	profilesErr := errors.New("storageprofiles.cdi.kubevirt.io is forbidden")
	client := &coordinatorClientStub{storageProfilesErr: profilesErr}
	cfg := config.Config{StorageClass: coordinatorStorageClass, StorageClasses: []string{"missing"}}
	runner := checkup.New(client, "target-ns", cfg)

	err := runner.Run(context.Background())
	require.ErrorIs(t, err, profilesErr)

	results := runner.Results()
	require.Equal(t, status.CheckPassed, results.Cluster.KubeVirt.Status)
	require.Equal(t, kubevirt.MessageKubeVirtAvailable, results.Cluster.KubeVirt.Message)
	require.Equal(t, profilesErr.Error(), results.Cluster.Error)

	require.Len(t, results.Targets, 2)
	usable, missing := results.Targets[0], results.Targets[1]
	require.Equal(t, status.CheckPassed, usable.K8s.Status)
	require.Equal(t, status.CheckNotRun, usable.KubeVirt.Status)
	require.Empty(t, usable.KubeVirt.Error, "the cluster error must not be copied into the StorageClass")
	require.Equal(t, status.CheckNotRun, usable.Status)

	require.Equal(t, status.CheckFailed, missing.K8s.Status)
	require.Equal(t, status.CheckNotRun, missing.KubeVirt.Status)
	require.Equal(t, status.CheckFailed, missing.Status)

	summary := reporter.NewReport(results, false).Summary
	require.Equal(t, status.CheckFailed, summary.Status)
	require.Empty(t, summary.FailedClusterChecks)
	require.Equal(t, status.Names{"missing"}, summary.FailedTargets)
	require.Equal(t, status.Names{coordinatorStorageClass}, summary.NotRunTargets)
	require.Empty(t, summary.PassedTargets)

	require.NoError(t, runner.Teardown(context.Background()))
}

// spec.timeout can expire just as a StorageClass finishes; the ones after it are notRun, not failed.
func TestCoordinatorStopsWhenTimeoutExpiresBetweenStorageClasses(t *testing.T) {
	tests := []struct {
		name, cancelAfterCall string
		wantFirst             string
	}{
		{name: "after the k8s checks", cancelAfterCall: "GetCSIDriver", wantFirst: status.CheckNotRun},
		// DeleteDataVolume is the last call of a run without a golden image.
		{name: "after the KubeVirt checks", cancelAfterCall: "DeleteDataVolume", wantFirst: status.CheckPassed},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			client := &coordinatorClientStub{extraStorageClass: "second", cancelAfterCall: tc.cancelAfterCall, cancel: cancel}
			cfg := config.Config{StorageClass: coordinatorStorageClass, StorageClasses: []string{"second"}}
			runner := checkup.New(client, "target-ns", cfg)

			require.ErrorIs(t, runner.Run(ctx), context.Canceled)

			results := runner.Results()
			require.Equal(t, context.Canceled.Error(), results.Cluster.Error)
			require.Len(t, results.Targets, 2)
			first, second := results.Targets[0], results.Targets[1]
			require.Equal(t, tc.wantFirst, first.Status)
			require.Empty(t, first.K8s.Error)
			require.Empty(t, first.KubeVirt.Error)
			require.Equal(t, status.CheckNotRun, second.Status)
			require.Empty(t, second.K8s.Error)
			require.Empty(t, second.KubeVirt.Error)

			summary := reporter.NewReport(results, false).Summary
			require.Empty(t, summary.FailedTargets)
			require.Contains(t, summary.NotRunTargets, "second")
		})
	}
}

// A StorageClass that spec.timeout stops before is notRun, with the reason in cluster.error.
func TestCoordinatorReportsStorageClassNotReachedBeforeTimeout(t *testing.T) {
	for _, cancelOnCall := range []string{"GetCSIDriver", "CreateDataVolume"} {
		t.Run("canceled in "+cancelOnCall, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			client := &coordinatorClientStub{extraStorageClass: "second", cancelOnCall: cancelOnCall, cancel: cancel}
			cfg := config.Config{StorageClass: coordinatorStorageClass, StorageClasses: []string{"second"}}
			runner := checkup.New(client, "target-ns", cfg)

			require.ErrorIs(t, runner.Run(ctx), context.Canceled)

			results := runner.Results()
			require.Equal(t, context.Canceled.Error(), results.Cluster.Error)
			require.Len(t, results.Targets, 2)
			require.Equal(t, status.CheckFailed, results.Targets[0].Status)
			require.Equal(t, "second", results.Targets[1].StorageClass)
			require.Equal(t, status.CheckNotRun, results.Targets[1].Status)

			summary := reporter.NewReport(results, false).Summary
			require.Equal(t, status.Names{coordinatorStorageClass}, summary.FailedTargets)
			require.Equal(t, status.Names{"second"}, summary.NotRunTargets)
			require.Empty(t, summary.PassedTargets)
		})
	}
}
