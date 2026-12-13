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

package kubevirt

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/wait"

	snapshotv1 "github.com/kubernetes-csi/external-snapshotter/client/v4/apis/volumesnapshot/v1"
	configv1 "github.com/openshift/api/config/v1"

	kvcorev1 "kubevirt.io/api/core/v1"
	cdiv1 "kubevirt.io/containerized-data-importer-api/pkg/apis/core/v1beta1"

	snapshotv1alpha1 "kubevirt.io/api/snapshot/v1alpha1"

	"github.com/kiagnose/kubevirt-storage-checkup/pkg/internal/checkup/shared"
	"github.com/kiagnose/kubevirt-storage-checkup/pkg/internal/config"
	"github.com/kiagnose/kubevirt-storage-checkup/pkg/internal/status"
)

type Client interface {
	CreateVirtualMachine(ctx context.Context, namespace string, vm *kvcorev1.VirtualMachine) (*kvcorev1.VirtualMachine, error)
	DeleteVirtualMachine(ctx context.Context, namespace, name string) error
	StopVirtualMachine(ctx context.Context, namespace, name string, stopOptions *kvcorev1.StopOptions) error
	GetVirtualMachine(ctx context.Context, namespace, name string) (*kvcorev1.VirtualMachine, error)
	PatchVirtualMachine(ctx context.Context, namespace string, original, modified *kvcorev1.VirtualMachine) (*kvcorev1.VirtualMachine, error)
	GetVirtualMachineInstance(ctx context.Context, namespace, name string) (*kvcorev1.VirtualMachineInstance, error)
	CreateVirtualMachineInstanceMigration(ctx context.Context, namespace string,
		vmim *kvcorev1.VirtualMachineInstanceMigration) (*kvcorev1.VirtualMachineInstanceMigration, error)
	GetVirtualMachineInstanceMigration(namespace, name string) (*kvcorev1.VirtualMachineInstanceMigration, error)
	CreateDataVolume(ctx context.Context, namespace string, dv *cdiv1.DataVolume) (*cdiv1.DataVolume, error)
	GetDataVolume(ctx context.Context, namespace, name string) (*cdiv1.DataVolume, error)
	DeleteDataVolume(ctx context.Context, namespace, name string) error
	DeletePersistentVolumeClaim(ctx context.Context, namespace, name string) error
	ListNodes(ctx context.Context) (*corev1.NodeList, error)
	ListNamespaces(ctx context.Context) (*corev1.NamespaceList, error)
	ListStorageProfiles(ctx context.Context) (*cdiv1.StorageProfileList, error)
	ListVolumeSnapshotClasses(ctx context.Context) (*snapshotv1.VolumeSnapshotClassList, error)
	ListDataImportCrons(ctx context.Context, namespace string) (*cdiv1.DataImportCronList, error)
	ListVirtualMachinesInstances(ctx context.Context, namespace string) (*kvcorev1.VirtualMachineInstanceList, error)
	ListCDIs(ctx context.Context) (*cdiv1.CDIList, error)
	GetNamespace(ctx context.Context, name string) (*corev1.Namespace, error)
	GetPersistentVolumeClaim(ctx context.Context, namespace, name string) (*corev1.PersistentVolumeClaim, error)
	GetPersistentVolume(ctx context.Context, name string) (*corev1.PersistentVolume, error)
	GetVolumeSnapshot(ctx context.Context, namespace, name string) (*snapshotv1.VolumeSnapshot, error)
	GetCSIDriver(ctx context.Context, name string) (*storagev1.CSIDriver, error)
	GetDataSource(ctx context.Context, namespace, name string) (*cdiv1.DataSource, error)
	GetClusterVersion(ctx context.Context, name string) (*configv1.ClusterVersion, error)
	CreateVirtualMachineSnapshot(ctx context.Context, namespace string,
		snapshot *snapshotv1alpha1.VirtualMachineSnapshot) (*snapshotv1alpha1.VirtualMachineSnapshot, error)
	GetVirtualMachineSnapshot(ctx context.Context, namespace, name string) (*snapshotv1alpha1.VirtualMachineSnapshot, error)
	DeleteVirtualMachineSnapshot(ctx context.Context, namespace, name string) error
	CreateVirtualMachineRestore(ctx context.Context, namespace string,
		restore *snapshotv1alpha1.VirtualMachineRestore) (*snapshotv1alpha1.VirtualMachineRestore, error)
	GetVirtualMachineRestore(ctx context.Context, namespace, name string) (*snapshotv1alpha1.VirtualMachineRestore, error)
	DeleteVirtualMachineRestore(ctx context.Context, namespace, name string) error
}

const (
	VMIUnderTestNamePrefix = "vmi-under-test"
	StrTrue                = "true"
	StrFalse               = "false"

	ErrPvcNotBound = "PVC binding check failed: a test PVC did not bind within the timeout. " +
		"Check that the storage provisioner is healthy and the StorageClass is functional"
	ErrEmptyClaimPropertySets = "Some StorageProfiles have empty ClaimPropertySets (unknown provisioners). " +
		"Check that all provisioners are properly configured"
	// FIXME: need to decide of we want to return errors in this cases
	// errMissingVolumeSnapshotClass    = "there are StorageProfiles missing VolumeSnapshotClass"
	// errVMsWithNonVirtRbdStorageClass = "there are VMs using the plain RBD storageclass when the virtualization storageclass exists"
	ErrVMsWithUnsetEfsStorageClass = "VMs are using an EFS StorageClass where uid/gid are not set. " +
		"Configure uid and gid in the StorageClass parameters"
	ErrGoldenImagesNotUpToDate = "Golden images are not up to date: DataImportCron is not current or DataSource is not ready"
	ErrGoldenImageNoDataSource = "Golden image DataSource has no PVC or Snapshot source configured"
	ErrBootFailedOnSomeVMs     = "Concurrent VM boot check failed: one or more VMs did not boot successfully. " +
		"Check the logs and the concurrentVMBoot result for details"
	MessageBootCompletedOnAllVMs         = "Boot completed on all VMs on time"
	MessageSkipNoGoldenImage             = "Skipped - no golden image PVC or Snapshot"
	MessageSkipGoldenImageOnTarget       = "Skipped - the golden image is stored on this StorageClass"
	MessageSkipGoldenImageCopyFailed     = "Skipped - the golden image copy failed"
	MessageSkipNoVMI                     = "Skipped - no VMI"
	MessageSkipNoSnapshot                = "Skipped - no VM snapshot"
	MessageSkipSingleNode                = "Skipped - single node"
	MessageSkipByConfig                  = "Skipped - listed in spec.param." + config.SkipChecksParamName
	MessageKubeVirtAvailable             = "KubeVirt API and CDI installation available"
	MessageNotRunKubeVirtAPIUnavailable  = "Not run - KubeVirt API is not available"
	MessageNotRunCDIAPIUnavailable       = "Not run - CDI API is not available"
	MessageNotRunNoCDIInstallation       = "Not run - no CDI installation found"
	MessageVMsWithNonVirtRbdStorageClass = "VMs use the plain RBD StorageClass while the virtualization RBD StorageClass exists"

	pollInterval = 5 * time.Second
	// deleteTimeout bounds a delete that must run after the run's context is done.
	deleteTimeout = time.Minute
)

// Internal sentinel errors used for golden image control flow. The customer-facing
// messages are the ErrGoldenImages* constants above; these lowercase errors satisfy
// the Go convention (staticcheck ST1005) that error strings are not capitalized.
var (
	errGoldenImagesNotUpToDate = errors.New("golden images not up to date")
	errGoldenImageNoDataSource = errors.New("golden image has no data source")
)

// UnsupportedProvisioners is a hash of provisioners which are known not to work with CDI
var UnsupportedProvisioners = map[string]struct{}{
	"kubernetes.io/no-provisioner": {},
	// The following provisioners may be found in Rook/Ceph deployments and are related to object storage
	"openshift-storage.ceph.rook.io/bucket": {},

	"openshift-storage.noobaa.io/obc": {},
}

type Checkup struct {
	client        Client
	namespace     string
	checkupConfig config.Config
	// cluster holds what RunCluster found; RunTarget requires it.
	cluster *clusterState
	// executions are the StorageClass runs whose resources Teardown deletes.
	executions []*execution
}

// clusterState holds what the cluster checks found, for the StorageClass checks.
type clusterState struct {
	defaultStorageClass string
	primaryTarget       string
	goldenImageScs      []string
	goldenImagePvc      *corev1.PersistentVolumeClaim
	goldenImageSnap     *snapshotv1.VolumeSnapshot
	// goldenImagePvcBySC holds the first ready golden image PVC found on each StorageClass.
	goldenImagePvcBySC map[string]*corev1.PersistentVolumeClaim
	storageProfiles    map[string]status.StorageProfileResult
}

// execution is one StorageClass run; its resources are named after its id, so never shared.
type execution struct {
	*Checkup
	id     string
	target *shared.Target
	// The golden image the VMs are cloned from; goldenImagePvc becomes the copy once it is ready.
	goldenImagePvc  *corev1.PersistentVolumeClaim
	goldenImageSnap *snapshotv1.VolumeSnapshot
	// goldenImageStorageClass is the StorageClass the golden image is stored on.
	goldenImageStorageClass string
	// goldenImageCopy is the DataVolume of the golden image copy, or "" when no copy is needed.
	goldenImageCopy       string
	goldenImageCopyFailed bool
	vmUnderTest           *kvcorev1.VirtualMachine
	vmSnapshotReady       bool
	checks                *status.KubeVirtChecks
}

type goldenImagesCheckState struct {
	notReadyDicNames     []string
	noDataSourceDicNames []string
	fallbackPvcDefaultSC *corev1.PersistentVolumeClaim
	fallbackPvc          *corev1.PersistentVolumeClaim
}

func New(client Client, namespace string, checkupConfig config.Config) *Checkup {
	return &Checkup{
		client:        client,
		namespace:     namespace,
		checkupConfig: checkupConfig,
	}
}

func (c *Checkup) Setup(ctx context.Context) error {
	return nil
}

// RunCluster runs the cluster-wide checks and selects the golden image. It reports whether KubeVirt
// and CDI are available, and returns the check failures, newline-separated.
func (c *Checkup) RunCluster(ctx context.Context, discovery *shared.Discovery,
	results *status.ClusterResults) (available bool, failures string, err error) {
	c.cluster = nil
	defer func() {
		if err != nil {
			c.cluster = nil
		}
	}()

	skipReason, err := c.checkVersions(ctx, results)
	if err != nil {
		return false, "", err
	}
	if skipReason != "" {
		log.Printf("Skipping KubeVirt validation: %s", skipReason)
		results.KubeVirt.Set(status.CheckNotRun, skipReason)
		return false, "", nil
	}
	results.KubeVirt.Set(status.CheckPassed, MessageKubeVirtAvailable)
	log.Print("Starting KubeVirt cluster validation")

	c.cluster = &clusterState{
		defaultStorageClass: discovery.DefaultStorageClass,
		primaryTarget:       discovery.PrimaryTarget(),
		goldenImagePvcBySC:  map[string]*corev1.PersistentVolumeClaim{},
		storageProfiles:     map[string]status.StorageProfileResult{},
	}
	errStr := ""

	sps, err := c.client.ListStorageProfiles(ctx)
	if err != nil {
		return true, errStr, err
	}

	vscs, err := c.client.ListVolumeSnapshotClasses(ctx)
	if err != nil {
		return true, errStr, err
	}

	c.checkStorageProfiles(ctx, sps, vscs, results, &errStr)
	c.checkVolumeSnapShotClasses(sps, vscs, results)

	nss, err := c.client.ListNamespaces(ctx)
	if err != nil {
		return true, errStr, err
	}

	if err := c.checkGoldenImages(ctx, nss, results, &errStr); err != nil {
		return true, errStr, err
	}
	if err := c.checkVMIs(ctx, nss, discovery.StorageClasses, results, &errStr); err != nil {
		return true, errStr, err
	}

	return true, errStr, nil
}

// RunTarget runs the checks on one StorageClass and returns the check failures, newline-separated.
func (c *Checkup) RunTarget(ctx context.Context, target *shared.Target, results *status.TargetResults) (string, error) {
	if target == nil {
		return "", errors.New("KubeVirt checkup requires a resolved StorageClass")
	}
	if c.cluster == nil {
		return "", errors.New("KubeVirt cluster checks must succeed before the StorageClass checks")
	}

	e := c.newExecution(target, &results.KubeVirt.Checks)
	results.ExecutionID = e.id
	if profile, found := c.cluster.storageProfiles[target.Name()]; found {
		results.StorageProfile = &profile
	}
	results.GoldenImage = e.goldenImage()

	log.Printf("Starting KubeVirt validation on StorageClass %q (execution %s)", target.Name(), e.id)
	errStr := ""
	err := e.run(ctx, &errStr)
	if results.GoldenImage != nil {
		results.GoldenImage.Copy = e.goldenImageCopy
	}
	return errStr, err
}

func (c *Checkup) newExecution(target *shared.Target, checks *status.KubeVirtChecks) *execution {
	const idLength = 5
	e := &execution{
		Checkup: c,
		id:      rand.String(idLength),
		target:  target,
		checks:  checks,
	}
	if pvc, found := c.cluster.goldenImagePvcBySC[target.Name()]; found {
		e.goldenImagePvc = pvc
	} else {
		e.goldenImagePvc, e.goldenImageSnap = c.cluster.goldenImagePvc, c.cluster.goldenImageSnap
	}
	e.goldenImageStorageClass = goldenImageStorageClass(e.goldenImagePvc, c.cluster.defaultStorageClass)
	c.executions = append(c.executions, e)
	return e
}

func (e *execution) run(ctx context.Context, errStr *string) error {
	// The copy fills while the PVC check runs.
	if err := e.startGoldenImageCopy(ctx); err != nil {
		return err
	}
	if err := e.checkPVCCreationAndBinding(ctx, errStr); err != nil {
		return err
	}
	if err := e.checkGoldenImageCopy(ctx, errStr); err != nil {
		return err
	}
	if err := e.checkVMIBoot(ctx, errStr); err != nil {
		return err
	}

	for _, step := range e.stepsAfterBoot() {
		if step.name != "" && slices.Contains(e.checkupConfig.SkipChecks, step.name) {
			log.Printf("%s: %s", step.name, MessageSkipByConfig)
			step.result.Set(status.CheckSkipped, MessageSkipByConfig)
			continue
		}
		if err := step.run(ctx, errStr); err != nil {
			return err
		}
	}
	return nil
}

// runStep is a step after the VM boot. A named step is a check that spec.param.skipChecks can skip
// by its status.result key.
type runStep struct {
	name   string
	result *status.CheckResult
	run    func(ctx context.Context, errStr *string) error
}

// stepsAfterBoot returns the steps after the VM boot, in the order they run.
func (e *execution) stepsAfterBoot() []runStep {
	return []runStep{
		{"vmHotplugVolume", &e.checks.VMHotplugVolume, e.checkVMHotplugVolume},
		{"vmLiveMigration", &e.checks.VMLiveMigration, e.checkVMILiveMigration},
		{"vmSnapshot", &e.checks.VMSnapshot, e.checkVMSnapshot},
		{"vmRestore", &e.checks.VMRestore, e.checkVMRestore},
		// Never skipped: frees the VM under test for the concurrent VMs, also when vmRestore is skipped.
		{"", nil, func(ctx context.Context, _ *string) error { return e.stopVMUnderTestIfRunning(ctx) }},
		{"concurrentVMBoot", &e.checks.ConcurrentVMBoot, e.checkConcurrentVMIBoot},
	}
}

func (e *execution) vmName() string {
	return fmt.Sprintf("%s-%s", VMIUnderTestNamePrefix, e.id)
}

func (e *execution) pvcName() string {
	return "checkup-pvc-" + e.id
}

func (e *execution) hotplugVolumeName() string {
	return "hotplug-volume-" + e.id
}

func (e *execution) migrationName() string {
	return "vmim-" + e.id
}

func (e *execution) goldenImageCopyName() string {
	return "golden-copy-" + e.id
}

// goldenImageStorageClass returns the StorageClass a golden image is on. A snapshot, or a PVC
// without a StorageClass, is assumed to be on the default one.
func goldenImageStorageClass(pvc *corev1.PersistentVolumeClaim, defaultStorageClass string) string {
	if pvc != nil && pvc.Spec.StorageClassName != nil {
		return *pvc.Spec.StorageClassName
	}
	return defaultStorageClass
}

// goldenImage describes the golden image of the execution. Call it before the copy replaces it.
func (e *execution) goldenImage() *status.GoldenImageResult {
	if pvc := e.goldenImagePvc; pvc != nil {
		result := &status.GoldenImageResult{Kind: "PersistentVolumeClaim", Name: pvc.Namespace + "/" + pvc.Name}
		if pvc.Spec.StorageClassName != nil {
			result.StorageClass = *pvc.Spec.StorageClassName
		}
		return result
	}
	if snap := e.goldenImageSnap; snap != nil {
		return &status.GoldenImageResult{Kind: "VolumeSnapshot", Name: snap.Namespace + "/" + snap.Name}
	}
	return nil
}

// checkVersions returns a non-empty reason when KubeVirt or CDI is not available.
func (c *Checkup) checkVersions(ctx context.Context, results *status.ClusterResults) (string, error) {
	log.Print("checkVersions")

	_, err := c.client.ListVirtualMachinesInstances(ctx, metav1.NamespaceAll)
	if k8serrors.IsNotFound(err) {
		return MessageNotRunKubeVirtAPIUnavailable, nil
	}
	if err != nil {
		return "", fmt.Errorf("check KubeVirt API availability: %w", err)
	}

	cdis, err := c.client.ListCDIs(ctx)
	if k8serrors.IsNotFound(err) {
		return MessageNotRunCDIAPIUnavailable, nil
	}
	if err != nil {
		return "", fmt.Errorf("check CDI availability: %w", err)
	}
	if len(cdis.Items) == 0 {
		return MessageNotRunNoCDIInstallation, nil
	}
	if len(cdis.Items) != 1 {
		return "", errors.New("expecting single CDI instance in cluster")
	}

	ocpVersion := ""
	ver, err := c.client.GetClusterVersion(ctx, "version")
	if err != nil {
		log.Printf(
			"OpenShift ClusterVersion not available (non-OpenShift cluster): %v",
			err,
		)
	} else {
		for _, update := range ver.Status.History {
			if update.State == configv1.CompletedUpdate {
				ocpVersion = update.Version
				break
			}
		}
	}

	cnvVersion := cdis.Items[0].Labels["app.kubernetes.io/version"]

	log.Printf("OCP version: %s, CNV version: %s", ocpVersion, cnvVersion)

	results.OCPVersion = ocpVersion
	results.CNVVersion = cnvVersion

	return "", nil
}

// FIXME: allow providing specific golden image namespace in the config, instead of scanning all namespaces
func (c *Checkup) checkGoldenImages(ctx context.Context, namespaces *corev1.NamespaceList, results *status.ClusterResults,
	errStr *string) error {
	log.Print("checkGoldenImages")

	const defaultGoldenImagesNamespace = "openshift-virtualization-os-images"
	var cs goldenImagesCheckState

	if ns, err := c.client.GetNamespace(ctx, defaultGoldenImagesNamespace); err == nil {
		if err := c.checkDataImportCrons(ctx, ns.Name, &cs); err != nil {
			return err
		}
	}

	for i := range namespaces.Items {
		if ns := namespaces.Items[i].Name; ns != defaultGoldenImagesNamespace {
			if err := c.checkDataImportCrons(ctx, ns, &cs); err != nil {
				return err
			}
		}
	}

	if c.cluster.goldenImagePvc == nil {
		if cs.fallbackPvcDefaultSC != nil {
			c.cluster.goldenImagePvc = cs.fallbackPvcDefaultSC
		} else if cs.fallbackPvc != nil {
			c.cluster.goldenImagePvc = cs.fallbackPvc
		}
	}

	if pvc := c.cluster.goldenImagePvc; pvc != nil {
		log.Printf("Selected golden image PVC: %s/%s %s %s %s", pvc.Namespace, pvc.Name, *pvc.Spec.VolumeMode,
			pvc.Status.AccessModes[0], *pvc.Spec.StorageClassName)
	} else if snap := c.cluster.goldenImageSnap; snap != nil {
		log.Printf("Selected golden image Snapshot: %s/%s", snap.Namespace, snap.Name)
	} else {
		log.Print("No golden image PVC or Snapshot found")
	}

	results.Checks.GoldenImagesNotUpToDate.SetItems(cs.notReadyDicNames, status.CheckFailed, ErrGoldenImagesNotUpToDate)
	if len(cs.notReadyDicNames) > 0 {
		appendSep(errStr, ErrGoldenImagesNotUpToDate)
	}
	results.Checks.GoldenImagesNoDataSource.SetItems(cs.noDataSourceDicNames, status.CheckFailed, ErrGoldenImageNoDataSource)
	if len(cs.noDataSourceDicNames) > 0 {
		appendSep(errStr, ErrGoldenImageNoDataSource)
	}
	return nil
}

func (c *Checkup) checkDataImportCrons(ctx context.Context, namespace string, cs *goldenImagesCheckState) error {
	dics, err := c.client.ListDataImportCrons(ctx, namespace)
	if err != nil {
		return err
	}

	sort.Slice(dics.Items, func(i, j int) bool {
		iTS := dics.Items[i].Status.LastImportTimestamp
		jTS := dics.Items[j].Status.LastImportTimestamp
		if iTS != nil && jTS != nil {
			return iTS.After(jTS.Time)
		}
		return iTS != nil && jTS == nil
	})

	for i := range dics.Items {
		dic := &dics.Items[i]
		pvc, snap, err := c.getGoldenImage(ctx, dic)
		if err != nil {
			if errors.Is(err, errGoldenImageNoDataSource) {
				cs.noDataSourceDicNames = append(cs.noDataSourceDicNames, dic.Namespace+"/"+dic.Name)
				continue
			} else if errors.Is(err, errGoldenImagesNotUpToDate) {
				cs.notReadyDicNames = append(cs.notReadyDicNames, dic.Namespace+"/"+dic.Name)
				continue
			}
			return err
		}

		c.updateGoldenImageSnapshot(snap)
		c.updateGoldenImagePvc(pvc, cs)
	}

	return nil
}

func (c *Checkup) getGoldenImage(ctx context.Context, dic *cdiv1.DataImportCron) (
	*corev1.PersistentVolumeClaim, *snapshotv1.VolumeSnapshot, error) {
	if !isDataImportCronUpToDate(dic.Status.Conditions) {
		return nil, nil, errGoldenImagesNotUpToDate
	}
	das, err := c.client.GetDataSource(ctx, dic.Namespace, dic.Spec.ManagedDataSource)
	if err != nil {
		return nil, nil, err
	}
	if !isDataSourceReady(das.Status.Conditions) {
		return nil, nil, errGoldenImagesNotUpToDate
	}

	if srcPvc := das.Spec.Source.PVC; srcPvc != nil {
		pvc, err := c.client.GetPersistentVolumeClaim(ctx, srcPvc.Namespace, srcPvc.Name)
		if err != nil {
			return nil, nil, err
		}
		return pvc, nil, nil
	}
	if srcSnap := das.Spec.Source.Snapshot; srcSnap != nil {
		snap, err := c.client.GetVolumeSnapshot(ctx, srcSnap.Namespace, srcSnap.Name)
		if err != nil {
			return nil, nil, err
		}
		return nil, snap, nil
	}

	return nil, nil, errGoldenImageNoDataSource
}

func isDataImportCronUpToDate(conditions []cdiv1.DataImportCronCondition) bool {
	for i := range conditions {
		cond := conditions[i]
		if cond.Type == cdiv1.DataImportCronUpToDate && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func isDataSourceReady(conditions []cdiv1.DataSourceCondition) bool {
	for i := range conditions {
		cond := conditions[i]
		if cond.Type == cdiv1.DataSourceReady && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func (c *Checkup) updateGoldenImagePvc(pvc *corev1.PersistentVolumeClaim, cs *goldenImagesCheckState) {
	if pvc == nil {
		return
	}

	if sc := pvc.Spec.StorageClassName; sc != nil {
		if _, found := c.cluster.goldenImagePvcBySC[*sc]; !found {
			c.cluster.goldenImagePvcBySC[*sc] = pvc
		}
	}

	// Prefer golden image with configured/default storage class
	if c.cluster.goldenImagePvc != nil {
		sc := c.cluster.goldenImagePvc.Spec.StorageClassName
		if sc == nil {
			return
		}
		if *sc == c.cluster.defaultStorageClass || *sc == c.cluster.primaryTarget {
			return
		}
	}

	sc := pvc.Spec.StorageClassName
	if sc != nil && contains(c.cluster.goldenImageScs, *sc) {
		c.cluster.goldenImagePvc = pvc
	} else if cs.fallbackPvcDefaultSC == nil && (sc == nil || *sc == c.cluster.defaultStorageClass) {
		cs.fallbackPvcDefaultSC = pvc
	} else if cs.fallbackPvc == nil {
		cs.fallbackPvc = pvc
	}
}

func (c *Checkup) updateGoldenImageSnapshot(snap *snapshotv1.VolumeSnapshot) {
	if snap != nil && c.cluster.goldenImageSnap == nil {
		c.cluster.goldenImageSnap = snap
	}
}

func (e *execution) checkPVCCreationAndBinding(ctx context.Context, errStr *string) error {
	log.Print("checkPVCCreationAndBinding")

	dv := &cdiv1.DataVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: e.pvcName(),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1",
				Kind:       "Pod",
				Name:       e.checkupConfig.PodName,
				UID:        types.UID(e.checkupConfig.PodUID),
			}},
			Annotations: map[string]string{
				"cdi.kubevirt.io/storage.bind.immediate.requested": StrTrue,
			},
		},
		Spec: cdiv1.DataVolumeSpec{
			Storage: &cdiv1.StorageSpec{
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceStorage: resource.MustParse("10Mi"),
					},
				},
			},
			Source: &cdiv1.DataVolumeSource{
				Blank: &cdiv1.DataVolumeBlankImage{},
			},
		},
	}

	sc := e.target.Name()
	log.Printf("PVC storage class %q", sc)
	dv.Spec.Storage.StorageClassName = &sc

	if _, err := e.client.CreateDataVolume(ctx, e.namespace, dv); err != nil {
		return err
	}

	e.waitForPVCBound(ctx, &e.checks.PVCBound, errStr)

	return e.client.DeleteDataVolume(ctx, e.namespace, e.pvcName())
}

func (e *execution) waitForPVCBound(ctx context.Context, result *status.CheckResult, errStr *string) {
	pvcName := e.pvcName()
	conditionFn := func(ctx context.Context) (bool, error) {
		pvc, err := e.client.GetPersistentVolumeClaim(ctx, e.namespace, pvcName)
		if err != nil {
			return false, ignoreNotFound(err)
		}
		return pvc.Status.Phase == corev1.ClaimBound, nil
	}

	log.Printf("Waiting for PVC %q bound", pvcName)
	if err := wait.PollImmediateWithContext(ctx, pollInterval, time.Minute, conditionFn); err != nil {
		log.Printf("PVC %q failed to bound", pvcName)
		result.Add(status.CheckFailed, ErrPvcNotBound)
		appendSep(errStr, ErrPvcNotBound)
		return
	}

	res := fmt.Sprintf("PVC %q bound", pvcName)
	log.Print(res)
	result.Add(status.CheckPassed, res)
}

func (c *Checkup) hasSmartClone(ctx context.Context, sp *cdiv1.StorageProfile, vscs *snapshotv1.VolumeSnapshotClassList) bool {
	strategy := sp.Status.CloneStrategy
	provisioner := sp.Status.Provisioner

	if strategy != nil {
		if *strategy == cdiv1.CloneStrategyHostAssisted {
			return false
		}
		if *strategy == cdiv1.CloneStrategyCsiClone && provisioner != nil {
			_, err := c.client.GetCSIDriver(ctx, *provisioner)
			return err == nil
		}
	}

	if (strategy == nil || *strategy == cdiv1.CloneStrategySnapshot) && provisioner != nil {
		return hasDriver(vscs, *provisioner)
	}

	return false
}

// storageProfileClass returns a StorageProfile's StorageClass, else its name, which CDI sets to it.
func storageProfileClass(sp *cdiv1.StorageProfile) string {
	if sp.Status.StorageClass != nil {
		return *sp.Status.StorageClass
	}
	return sp.Name
}

func (c *Checkup) checkStorageProfiles(ctx context.Context, sps *cdiv1.StorageProfileList,
	vscs *snapshotv1.VolumeSnapshotClassList, results *status.ClusterResults, errStr *string) {
	var spWithEmptyClaimPropertySets, spWithSpecClaimPropertySets, spWithSmartClone, spWithRWX []string

	log.Print("checkStorageProfiles")
	for i := range sps.Items {
		sp := &sps.Items[i]
		provisioner := sp.Status.Provisioner
		if provisioner == nil || unsupportedProvisioner(*provisioner) {
			continue
		}

		sc := sp.Status.StorageClass
		hasSmartClone := c.hasSmartClone(ctx, sp, vscs)
		hasRWX := hasRWX(sp.Status.ClaimPropertySets)
		if sc != nil && hasSmartClone && hasRWX {
			c.cluster.goldenImageScs = append(c.cluster.goldenImageScs, *sc)
		}

		profile := status.StorageProfileResult{
			SmartClone:             hasSmartClone,
			RWX:                    hasRWX,
			EmptyClaimPropertySets: len(sp.Status.ClaimPropertySets) == 0,
			SpecClaimPropertySets:  len(sp.Spec.ClaimPropertySets) != 0,
		}
		c.cluster.storageProfiles[storageProfileClass(sp)] = profile

		if profile.EmptyClaimPropertySets {
			spWithEmptyClaimPropertySets = append(spWithEmptyClaimPropertySets, sp.Name)
		}
		if profile.SpecClaimPropertySets {
			spWithSpecClaimPropertySets = append(spWithSpecClaimPropertySets, sp.Name)
		}
		if hasSmartClone {
			spWithSmartClone = append(spWithSmartClone, sp.Name)
		}
		if hasRWX {
			spWithRWX = append(spWithRWX, sp.Name)
		}
	}

	results.Checks.StorageProfilesWithEmptyClaimPropertySets.SetItems(spWithEmptyClaimPropertySets,
		status.CheckFailed, ErrEmptyClaimPropertySets)
	if len(spWithEmptyClaimPropertySets) > 0 {
		appendSep(errStr, ErrEmptyClaimPropertySets)
	}
	results.StorageProfiles.WithSpecClaimPropertySets = spWithSpecClaimPropertySets
	results.StorageProfiles.WithSmartClone = spWithSmartClone
	results.StorageProfiles.WithRWX = spWithRWX
}

func hasRWX(cpSets []cdiv1.ClaimPropertySet) bool {
	for i := range cpSets {
		cpSet := cpSets[i]
		for i := range cpSet.AccessModes {
			am := cpSet.AccessModes[i]
			if am == corev1.ReadWriteMany {
				return true
			}
		}
	}
	return false
}

func (c *Checkup) checkVolumeSnapShotClasses(sps *cdiv1.StorageProfileList, vscs *snapshotv1.VolumeSnapshotClassList,
	results *status.ClusterResults) {
	log.Print("checkVolumeSnapShotClasses")

	var spNames []string
	for i := range sps.Items {
		sp := &sps.Items[i]
		strategy := sp.Status.CloneStrategy
		provisioner := sp.Status.Provisioner
		if (strategy == nil || *strategy == cdiv1.CloneStrategySnapshot) &&
			provisioner != nil && !unsupportedProvisioner(*provisioner) &&
			!hasDriver(vscs, *provisioner) {
			spNames = append(spNames, sp.Name)
			if profile, found := c.cluster.storageProfiles[storageProfileClass(sp)]; found {
				profile.MissingVolumeSnapshotClass = true
				c.cluster.storageProfiles[storageProfileClass(sp)] = profile
			}
		}
	}
	// FIXME: not sure the checkup should fail on this one
	// appendSep(errStr, errMissingVolumeSnapshotClass)
	results.StorageProfiles.MissingVolumeSnapshotClass = spNames
}

func unsupportedProvisioner(provisioner string) bool {
	_, ok := UnsupportedProvisioners[provisioner]
	return ok
}

func hasDriver(vscs *snapshotv1.VolumeSnapshotClassList, driver string) bool {
	for i := range vscs.Items {
		vsc := vscs.Items[i]
		if vsc.Driver == driver {
			return true
		}
	}
	return false
}

func (c *Checkup) checkVMIs(ctx context.Context, namespaces *corev1.NamespaceList, scs *storagev1.StorageClassList,
	results *status.ClusterResults, errStr *string) error {
	var vmisWithNonVirtRbdSC, vmisWithUnsetEfsSC []string

	log.Print("checkVMIs")
	virtSC, err := c.getVirtStorageClass(scs)
	if err != nil {
		return err
	}
	unsetEfsSC, err := c.getUnsetEfsStorageClass(scs)
	if err != nil {
		return err
	}
	if virtSC == nil && unsetEfsSC == nil {
		results.Checks.VMsWithNonVirtRbdStorageClass.SetItems(nil, status.CheckWarning, "")
		results.Checks.VMsWithUnsetEfsStorageClass.SetItems(nil, status.CheckFailed, "")
		return nil
	}

	for i := range namespaces.Items {
		ns := namespaces.Items[i]
		vmis, err := c.client.ListVirtualMachinesInstances(ctx, ns.Name)
		if err != nil {
			return fmt.Errorf("failed ListVirtualMachinesInstances: %s", err)
		}
		for i := range vmis.Items {
			vmi := vmis.Items[i]
			if vmi.Status.Phase != kvcorev1.Running {
				continue
			}

			hasNonVirtRbdSC, hasUnsetEfsSC, err := c.checkVMIVolumes(ctx, &vmi, virtSC, unsetEfsSC)
			if err != nil {
				return err
			}
			if hasNonVirtRbdSC {
				vmisWithNonVirtRbdSC = append(vmisWithNonVirtRbdSC, vmi.Namespace+"/"+vmi.Name)
			}
			if hasUnsetEfsSC {
				vmisWithUnsetEfsSC = append(vmisWithUnsetEfsSC, vmi.Namespace+"/"+vmi.Name)
			}
		}
	}

	// FIXME: not sure the checkup should fail on this one
	// appendSep(errStr, errVMsWithNonVirtRbdStorageClass)
	results.Checks.VMsWithNonVirtRbdStorageClass.SetItems(vmisWithNonVirtRbdSC, status.CheckWarning,
		MessageVMsWithNonVirtRbdStorageClass)
	results.Checks.VMsWithUnsetEfsStorageClass.SetItems(vmisWithUnsetEfsSC, status.CheckFailed,
		ErrVMsWithUnsetEfsStorageClass)
	if len(vmisWithUnsetEfsSC) > 0 {
		appendSep(errStr, ErrVMsWithUnsetEfsStorageClass)
	}

	return nil
}

func (c *Checkup) getVirtStorageClass(scs *storagev1.StorageClassList) (*string, error) {
	var virtSC *string

	hasVirtParams := func(sc *storagev1.StorageClass) bool {
		return strings.Contains(sc.Provisioner, "rbd.csi.ceph.com") &&
			sc.Parameters["mounter"] == "rbd" &&
			sc.Parameters["mapOptions"] == "krbd:rxbounce"
	}

	// First look for SC named with virtualization suffix
	for i := range scs.Items {
		sc := &scs.Items[i]
		if strings.HasSuffix(sc.Name, "-ceph-rbd-virtualization") {
			if virtSC != nil {
				return nil, errors.New("multiple virt StorageClasses")
			}
			if hasVirtParams(sc) {
				virtSC = &sc.Name
			}
		}
	}

	if virtSC != nil {
		return virtSC, nil
	}

	// If virt SC not found, look for one with virt params
	for i := range scs.Items {
		sc := &scs.Items[i]
		if hasVirtParams(sc) {
			if virtSC != nil {
				return nil, errors.New("multiple virt StorageClasses")
			}
			virtSC = &sc.Name
		}
	}

	return virtSC, nil
}

func (c *Checkup) getUnsetEfsStorageClass(scs *storagev1.StorageClassList) (*string, error) {
	var unsetEfsSC *string
	for i := range scs.Items {
		sc := scs.Items[i]
		if strings.Contains(sc.Provisioner, "efs.csi.aws.com") &&
			(sc.Parameters["uid"] == "" || sc.Parameters["gid"] == "") {
			if unsetEfsSC != nil {
				return nil, errors.New("multiple unset EFS StorageClasses")
			}
			unsetEfsSC = &sc.Name
		}
	}
	return unsetEfsSC, nil
}

func (c *Checkup) checkVMIVolumes(ctx context.Context, vmi *kvcorev1.VirtualMachineInstance, virtSC, unsetEfsSC *string) (
	hasNonVirtRbdSC bool, hasUnsetEfsSC bool, err error) {
	vols := vmi.Spec.Volumes
	for i := range vols {
		var pv *corev1.PersistentVolume
		pv, err = c.getVolumePV(ctx, vols[i], vmi.Namespace)
		if err != nil || pv == nil {
			return
		}
		if !hasNonVirtRbdSC && pvHasNonVirtRbdStorageClass(pv, virtSC) {
			hasNonVirtRbdSC = true
		}
		if !hasUnsetEfsSC && pvHasUnsetEfsStorageClass(pv, unsetEfsSC) {
			hasUnsetEfsSC = true
		}
	}
	return
}

func (c *Checkup) getVolumePV(ctx context.Context, vol kvcorev1.Volume, namespace string) (*corev1.PersistentVolume, error) {
	pvcName := ""
	if pvc := vol.PersistentVolumeClaim; pvc != nil {
		pvcName = pvc.ClaimName
	} else if dv := vol.DataVolume; dv != nil {
		pvcName = dv.Name
	} else {
		return nil, nil
	}
	pvc, err := c.client.GetPersistentVolumeClaim(ctx, namespace, pvcName)
	if err != nil {
		return nil, fmt.Errorf("failed GetPersistentVolumeClaim: %s", err)
	}
	pv, err := c.client.GetPersistentVolume(ctx, pvc.Spec.VolumeName)
	if err != nil {
		return nil, fmt.Errorf("failed GetPersistentVolume: %s", err)
	}
	return pv, nil
}

func pvHasNonVirtRbdStorageClass(pv *corev1.PersistentVolume, virtSC *string) bool {
	return virtSC != nil && pv.Spec.CSI != nil &&
		strings.Contains(pv.Spec.CSI.Driver, "rbd.csi.ceph.com") &&
		pv.Spec.StorageClassName != *virtSC
}

func pvHasUnsetEfsStorageClass(pv *corev1.PersistentVolume, unsetEfsSC *string) bool {
	return unsetEfsSC != nil && pv.Spec.CSI != nil &&
		pv.Spec.CSI.Driver == "efs.csi.aws.com" &&
		pv.Spec.StorageClassName == *unsetEfsSC
}

// Teardown deletes the resources of every StorageClass run, keeping failed ones for a retry.
func (c *Checkup) Teardown(ctx context.Context) error {
	var errs []error
	var remaining []*execution
	for _, e := range c.executions {
		if err := e.teardown(ctx); err != nil {
			errs = append(errs, err)
			remaining = append(remaining, e)
		}
	}
	c.executions = remaining

	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("teardown: %w", err)
	}
	return nil
}

func (e *execution) teardown(ctx context.Context) error {
	var errs []error
	appendTeardownErr := func(action, name string, err error) {
		if err = ignoreNotFound(err); err != nil {
			errs = append(errs, fmt.Errorf("%s %q: %w", action, name, err))
		}
	}

	if e.vmUnderTest != nil {
		appendTeardownErr("delete restore", e.restoreName(),
			e.client.DeleteVirtualMachineRestore(ctx, e.namespace, e.restoreName()))
		appendTeardownErr("delete snapshot", e.snapshotName(),
			e.client.DeleteVirtualMachineSnapshot(ctx, e.namespace, e.snapshotName()))
		appendTeardownErr("delete VM", e.vmUnderTest.Name,
			e.client.DeleteVirtualMachine(ctx, e.namespace, e.vmUnderTest.Name))
		appendTeardownErr("delete DataVolume", e.hotplugVolumeName(),
			e.client.DeleteDataVolume(ctx, e.namespace, e.hotplugVolumeName()))
		appendTeardownErr("delete PVC", e.hotplugVolumeName(),
			e.client.DeletePersistentVolumeClaim(ctx, e.namespace, e.hotplugVolumeName()))
	}

	if e.goldenImageCopy != "" {
		appendTeardownErr("delete DataVolume", e.goldenImageCopy,
			e.client.DeleteDataVolume(ctx, e.namespace, e.goldenImageCopy))
		appendTeardownErr("delete PVC", e.goldenImageCopy,
			e.client.DeletePersistentVolumeClaim(ctx, e.namespace, e.goldenImageCopy))
	}

	return errors.Join(errs...)
}

func (c *Checkup) Config() config.Config {
	return c.checkupConfig
}

func (e *execution) checkVMIBoot(ctx context.Context, errStr *string) error {
	log.Print("checkVMIBoot")

	if reason := e.goldenImageSkipReason(); reason != "" {
		log.Print(reason)
		e.checks.VMBootFromGoldenImage.Set(status.CheckSkipped, reason)
		return nil
	}

	vmName := e.vmName()
	e.vmUnderTest = newVMUnderTest(vmName, e.target.Name(), e.goldenImagePvc, e.goldenImageSnap,
		e.checkupConfig, e.checkupConfig.NumOfDataVolumes)
	log.Printf("Creating VM %q", vmName)
	if _, err := e.client.CreateVirtualMachine(ctx, e.namespace, e.vmUnderTest); err != nil {
		return fmt.Errorf("failed to create VM: %w", err)
	}

	if err := e.waitForVMIBoot(ctx, vmName, &e.checks.VMBootFromGoldenImage, errStr); err != nil {
		return err
	}

	pvc, err := e.client.GetPersistentVolumeClaim(ctx, e.namespace, getVMDvName(vmName))
	if err != nil {
		return err
	}
	cloneType := pvc.Annotations["cdi.kubevirt.io/cloneType"]
	e.checks.VMVolumeClone.Set(status.CheckPassed, fmt.Sprintf("DV cloneType: %q", cloneType))
	log.Print(e.checks.VMVolumeClone.Message)
	if cloneType != "snapshot" && cloneType != "csi-clone" {
		if reason := pvc.Annotations["cdi.kubevirt.io/cloneFallbackReason"]; reason != "" {
			cloneFallbackReason := fmt.Sprintf("DV clone fallback reason: %s", reason)
			log.Print(cloneFallbackReason)
			e.checks.VMVolumeClone.Add(status.CheckFailed, cloneFallbackReason)
			appendSep(errStr, cloneFallbackReason)
		}
	}

	return nil
}

// goldenImageSkipReason returns why no VM can be created from a golden image, or "" when one can.
func (e *execution) goldenImageSkipReason() string {
	if e.goldenImageCopyFailed {
		return MessageSkipGoldenImageCopyFailed
	}
	if e.goldenImagePvc == nil && e.goldenImageSnap == nil {
		return MessageSkipNoGoldenImage
	}
	return ""
}

// startGoldenImageCopy copies the golden image to the target StorageClass when it is on another one,
// so every VM disk is cloned within the target StorageClass.
func (e *execution) startGoldenImageCopy(ctx context.Context) error {
	storageClass := e.target.Name()
	if (e.goldenImagePvc == nil && e.goldenImageSnap == nil) || e.goldenImageStorageClass == storageClass {
		return nil
	}

	source := &cdiv1.DataVolumeSource{}
	if pvc := e.goldenImagePvc; pvc != nil {
		source.PVC = &cdiv1.DataVolumeSourcePVC{Namespace: pvc.Namespace, Name: pvc.Name}
	} else {
		source.Snapshot = &cdiv1.DataVolumeSourceSnapshot{Namespace: e.goldenImageSnap.Namespace, Name: e.goldenImageSnap.Name}
	}

	dv := &cdiv1.DataVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: e.goldenImageCopyName(),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1",
				Kind:       "Pod",
				Name:       e.checkupConfig.PodName,
				UID:        types.UID(e.checkupConfig.PodUID),
			}},
			// Nothing consumes the copy, so WaitForFirstConsumer would never bind it.
			Annotations: map[string]string{
				"cdi.kubevirt.io/storage.bind.immediate.requested": StrTrue,
			},
		},
		Spec: cdiv1.DataVolumeSpec{
			Source:  source,
			Storage: &cdiv1.StorageSpec{StorageClassName: &storageClass},
		},
	}

	log.Printf("Copying golden image to StorageClass %q as DataVolume %q", storageClass, dv.Name)
	if _, err := e.client.CreateDataVolume(ctx, e.namespace, dv); err != nil {
		return fmt.Errorf("failed to create golden image copy: %w", err)
	}
	e.goldenImageCopy = dv.Name
	return nil
}

// checkGoldenImageCopy waits for the copy with its own vmiTimeout, so a slow copy is not a slow VM
// boot. A host-assisted copy is a warning; a failed copy skips the VM checks.
func (e *execution) checkGoldenImageCopy(ctx context.Context, errStr *string) error {
	log.Print("checkGoldenImageCopy")
	result := &e.checks.GoldenImageCopy

	if e.goldenImagePvc == nil && e.goldenImageSnap == nil {
		result.Set(status.CheckSkipped, MessageSkipNoGoldenImage)
		return nil
	}
	if e.goldenImageCopy == "" {
		result.Set(status.CheckSkipped, MessageSkipGoldenImageOnTarget)
		return nil
	}

	if err := wait.PollImmediateWithContext(ctx, pollInterval, e.checkupConfig.VMITimeout, e.goldenImageCopyDone); err != nil {
		res := fmt.Sprintf("Golden image copy %q from StorageClass %q failed: %v", e.goldenImageCopy, e.goldenImageStorageClass, err)
		log.Print(res)
		result.Set(status.CheckFailed, res)
		appendSep(errStr, res)
		e.goldenImageCopyFailed = true
		return nil
	}

	pvc, err := e.client.GetPersistentVolumeClaim(ctx, e.namespace, e.goldenImageCopy)
	if err != nil {
		return err
	}
	res := fmt.Sprintf("Golden image copied from StorageClass %q to DataVolume %q, cloneType: %q",
		e.goldenImageStorageClass, e.goldenImageCopy, pvc.Annotations["cdi.kubevirt.io/cloneType"])
	log.Print(res)
	result.Set(status.CheckPassed, res)
	if reason := pvc.Annotations["cdi.kubevirt.io/cloneFallbackReason"]; reason != "" {
		res := fmt.Sprintf("Clone fallback reason: %s. VMs created from this golden image on StorageClass %q "+
			"are host-assisted copies", reason, e.target.Name())
		log.Print(res)
		result.Add(status.CheckWarning, res)
	}

	storageClass := e.target.Name()
	e.goldenImagePvc = &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: e.goldenImageCopy, Namespace: e.namespace},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: &storageClass},
	}
	e.goldenImageSnap = nil
	return nil
}

// goldenImageCopyDone reports whether the copy is populated. A garbage-collected DataVolume leaves
// its PVC, which also means done.
func (e *execution) goldenImageCopyDone(ctx context.Context) (bool, error) {
	dv, err := e.client.GetDataVolume(ctx, e.namespace, e.goldenImageCopy)
	if k8serrors.IsNotFound(err) {
		_, err = e.client.GetPersistentVolumeClaim(ctx, e.namespace, e.goldenImageCopy)
		return err == nil, ignoreNotFound(err)
	}
	if err != nil {
		return false, err
	}
	if dv.Status.Phase == cdiv1.Failed {
		return false, fmt.Errorf("DataVolume failed: %s", dataVolumeConditionMessages(dv))
	}
	return dv.Status.Phase == cdiv1.Succeeded, nil
}

func dataVolumeConditionMessages(dv *cdiv1.DataVolume) string {
	var messages []string
	for i := range dv.Status.Conditions {
		if message := dv.Status.Conditions[i].Message; message != "" {
			messages = append(messages, message)
		}
	}
	if len(messages) == 0 {
		return "no reason reported"
	}
	return strings.Join(messages, "; ")
}

func (e *execution) checkVMILiveMigration(ctx context.Context, errStr *string) error {
	log.Print("checkVMILiveMigration")

	skipReason, err := e.migrationSkipReason(ctx)
	if err != nil {
		return err
	}
	if skipReason != "" {
		log.Print(skipReason)
		e.checks.VMLiveMigration.Set(status.CheckSkipped, skipReason)
		return nil
	}

	vmName := e.vmUnderTest.Name
	vmim := &kvcorev1.VirtualMachineInstanceMigration{
		TypeMeta: metav1.TypeMeta{
			Kind:       kvcorev1.VirtualMachineInstanceGroupVersionKind.Kind,
			APIVersion: kvcorev1.GroupVersion.String(),
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: e.migrationName(),
		},
		Spec: kvcorev1.VirtualMachineInstanceMigrationSpec{
			VMIName: vmName,
		},
	}

	if _, err := e.client.CreateVirtualMachineInstanceMigration(ctx, e.namespace, vmim); err != nil {
		return fmt.Errorf("failed to create VMI LiveMigration: %w", err)
	}

	if err := e.waitForVMIStatus(ctx, vmName, "migration completed", &e.checks.VMLiveMigration, errStr,
		func(vmi *kvcorev1.VirtualMachineInstance) (done bool, err error) {
			ms := vmi.Status.MigrationState
			if ms == nil {
				return false, nil
			}
			if ms.Failed {
				return false, e.migrationFailure(vmim.Name)
			}
			return ms.Completed && ms.EndTimestamp != nil, nil
		}); err != nil {
		return err
	}

	return nil
}

// migrationSkipReason returns a non-empty message explaining why live migration cannot be tested, or "" when the test should run.
func (e *execution) migrationSkipReason(ctx context.Context) (string, error) {
	if e.vmUnderTest == nil {
		return MessageSkipNoVMI, nil
	}

	nodes, err := e.client.ListNodes(ctx)
	if err != nil {
		return "", err
	}
	if len(nodes.Items) == 1 {
		return MessageSkipSingleNode, nil
	}

	vmi, err := e.client.GetVirtualMachineInstance(ctx, e.namespace, e.vmUnderTest.Name)
	if err != nil {
		return "", err
	}
	for i := range vmi.Status.Conditions {
		cond := vmi.Status.Conditions[i]
		if cond.Type == kvcorev1.VirtualMachineInstanceIsMigratable && cond.Status == corev1.ConditionFalse {
			return cond.Message, nil
		}
	}

	return "", nil
}

// migrationFailure returns an error explaining why the migration failed.
func (e *execution) migrationFailure(name string) error {
	vmim, err := e.client.GetVirtualMachineInstanceMigration(e.namespace, name)
	if err != nil {
		return fmt.Errorf("migration failed (could not read reason: %w)", err)
	}

	var reasons string
	for i := range vmim.Status.Conditions {
		cond := vmim.Status.Conditions[i]
		if cond.Status == corev1.ConditionTrue && cond.Message != "" {
			appendSep(&reasons, cond.Message)
		}
	}
	if reasons != "" {
		return fmt.Errorf("migration failed: %s", reasons)
	}

	return errors.New("migration failed")
}

func (e *execution) checkVMHotplugVolume(ctx context.Context, errStr *string) error {
	log.Print("checkVMHotplugVolume")

	if e.vmUnderTest == nil {
		log.Print(MessageSkipNoVMI)
		e.checks.VMHotplugVolume.Set(status.CheckSkipped, MessageSkipNoVMI)
		return nil
	}

	hotplugVolumeName := e.hotplugVolumeName()
	dv := &cdiv1.DataVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: hotplugVolumeName,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1",
				Kind:       "Pod",
				Name:       e.checkupConfig.PodName,
				UID:        types.UID(e.checkupConfig.PodUID),
			}},
		},
		Spec: e.vmUnderTest.Spec.DataVolumeTemplates[0].Spec,
	}

	if _, err := e.client.CreateDataVolume(ctx, e.namespace, dv); err != nil {
		return err
	}

	vmName := e.vmUnderTest.Name
	if err := e.hotplugVolume(ctx, vmName, hotplugVolumeName); err != nil {
		return err
	}

	if err := e.waitForVMIStatus(ctx, vmName, "hotplug volume ready", &e.checks.VMHotplugVolume, errStr,
		func(vmi *kvcorev1.VirtualMachineInstance) (done bool, err error) {
			for i := range vmi.Status.VolumeStatus {
				vs := vmi.Status.VolumeStatus[i]
				// Assuming single HotplugVolume
				if vs.HotplugVolume != nil {
					return vs.Phase == kvcorev1.VolumeReady, nil
				}
			}
			return false, nil
		}); err != nil {
		return err
	}

	if err := e.unplugVolume(ctx, vmName, hotplugVolumeName); err != nil {
		return err
	}

	if err := e.waitForVMIStatus(ctx, vmName, "hotplug volume removed", &e.checks.VMHotplugVolume, errStr,
		func(vmi *kvcorev1.VirtualMachineInstance) (done bool, err error) {
			for i := range vmi.Status.VolumeStatus {
				vs := vmi.Status.VolumeStatus[i]
				if vs.HotplugVolume != nil {
					return false, nil
				}
			}
			return true, nil
		}); err != nil {
		return err
	}

	return nil
}

func (e *execution) hotplugVolume(ctx context.Context, vmName, volumeName string) error {
	vm, err := e.client.GetVirtualMachine(ctx, e.namespace, vmName)
	if err != nil {
		return err
	}
	original := vm.DeepCopy()

	volume := kvcorev1.Volume{
		Name: volumeName,
		VolumeSource: kvcorev1.VolumeSource{
			DataVolume: &kvcorev1.DataVolumeSource{
				Name:         volumeName,
				Hotpluggable: true,
			},
		},
	}
	disk := kvcorev1.Disk{
		Name: volumeName,
		DiskDevice: kvcorev1.DiskDevice{
			Disk: &kvcorev1.DiskTarget{
				Bus: kvcorev1.DiskBusSCSI,
			},
		},
	}

	vm.Spec.Template.Spec.Volumes = append(vm.Spec.Template.Spec.Volumes, volume)
	vm.Spec.Template.Spec.Domain.Devices.Disks = append(vm.Spec.Template.Spec.Domain.Devices.Disks, disk)

	_, err = e.client.PatchVirtualMachine(ctx, e.namespace, original, vm)
	return err
}

func (e *execution) unplugVolume(ctx context.Context, vmName, volumeName string) error {
	vm, err := e.client.GetVirtualMachine(ctx, e.namespace, vmName)
	if err != nil {
		return err
	}
	original := vm.DeepCopy()

	filteredVolumes := make([]kvcorev1.Volume, 0, len(vm.Spec.Template.Spec.Volumes))
	for _, vol := range vm.Spec.Template.Spec.Volumes {
		if vol.Name != volumeName {
			filteredVolumes = append(filteredVolumes, vol)
		}
	}
	vm.Spec.Template.Spec.Volumes = filteredVolumes

	filteredDisks := make([]kvcorev1.Disk, 0, len(vm.Spec.Template.Spec.Domain.Devices.Disks))
	for _, disk := range vm.Spec.Template.Spec.Domain.Devices.Disks {
		if disk.Name != volumeName {
			filteredDisks = append(filteredDisks, disk)
		}
	}
	vm.Spec.Template.Spec.Domain.Devices.Disks = filteredDisks

	_, err = e.client.PatchVirtualMachine(ctx, e.namespace, original, vm)
	return err
}

func (e *execution) checkConcurrentVMIBoot(ctx context.Context, errStr *string) error {
	numOfVMs := e.checkupConfig.NumOfVMs
	log.Printf("checkConcurrentVMIBoot numOfVMs:%d", numOfVMs)

	if reason := e.goldenImageSkipReason(); reason != "" {
		log.Print(reason)
		e.checks.ConcurrentVMBoot.Set(status.CheckSkipped, reason)
		return nil
	}

	var wg sync.WaitGroup
	reasons := make(chan string, numOfVMs)

	for i := 0; i < numOfVMs; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			vmName := fmt.Sprintf("%s-%d", e.vmName(), i+1)
			log.Printf("Creating VM %q", vmName)

			vm := newVMUnderTest(vmName, e.target.Name(), e.goldenImagePvc, e.goldenImageSnap,
				e.checkupConfig, max(e.checkupConfig.NumOfDataVolumes, 1))
			if _, err := e.client.CreateVirtualMachine(ctx, e.namespace, vm); err != nil {
				log.Printf("failed to create VM %q: %s", vmName, err)
				reasons <- fmt.Sprintf("%s: %v", vmName, err)
				return
			}

			defer func() {
				// Not the run's context: after spec.timeout the delete would fail and leave the VM running.
				deleteCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), deleteTimeout)
				defer cancel()
				if err := e.client.DeleteVirtualMachine(deleteCtx, e.namespace, vmName); err != nil {
					log.Printf("failed to delete VM %q: %s", vmName, err)
				}
			}()

			var result status.CheckResult
			var errs string
			if err := e.waitForVMIBoot(ctx, vmName, &result, &errs); err != nil || errs != "" {
				log.Printf("failed waiting for VM boot %q", vmName)
				reasons <- fmt.Sprintf("%s: %s", vmName, errs)
			}
		}()
	}

	wg.Wait()
	close(reasons)
	var failed []string
	for r := range reasons {
		failed = append(failed, r)
	}
	if len(failed) > 0 {
		res := fmt.Sprintf("%s: %s", ErrBootFailedOnSomeVMs, strings.Join(failed, ", "))
		log.Print(res)
		e.checks.ConcurrentVMBoot.Set(status.CheckFailed, res)
		appendSep(errStr, res)
		return nil
	}

	log.Print(MessageBootCompletedOnAllVMs)
	e.checks.ConcurrentVMBoot.Set(status.CheckPassed, MessageBootCompletedOnAllVMs)

	return nil
}

func (e *execution) waitForVMIBoot(ctx context.Context, vmName string, result *status.CheckResult, errStr *string) error {
	return e.waitForVMIStatus(ctx, vmName, "successfully booted", result, errStr,
		func(vmi *kvcorev1.VirtualMachineInstance) (done bool, err error) {
			for i := range vmi.Status.Conditions {
				condition := vmi.Status.Conditions[i]
				if condition.Type == kvcorev1.VirtualMachineInstanceAgentConnected && condition.Status == corev1.ConditionTrue {
					return true, nil
				}
			}
			return false, nil
		})
}

type checkVMIStatusFn func(*kvcorev1.VirtualMachineInstance) (done bool, err error)

func (e *execution) waitForVMIStatus(ctx context.Context, vmName, checkMsg string, result *status.CheckResult, errStr *string,
	checkVMIStatus checkVMIStatusFn) error {
	conditionFn := func(ctx context.Context) (bool, error) {
		vmi, err := e.client.GetVirtualMachineInstance(ctx, e.namespace, vmName)
		if err != nil {
			return false, ignoreNotFound(err)
		}
		return checkVMIStatus(vmi)
	}

	log.Printf("Waiting for VMI %q to reach: %s", vmName, checkMsg)
	if err := wait.PollImmediateWithContext(ctx, pollInterval, e.checkupConfig.VMITimeout, conditionFn); err != nil {
		res := fmt.Sprintf("failed waiting for VMI %q %s: %v", vmName, checkMsg, err)
		log.Print(res)
		result.Add(status.CheckFailed, res)
		appendSep(errStr, res)
		return nil
	}
	res := fmt.Sprintf("VMI %q %s", vmName, checkMsg)
	log.Print(res)
	result.Add(status.CheckPassed, res)

	return nil
}

func (e *execution) reportVMSnapshotFailure(res string, errStr *string) {
	log.Print(res)
	e.checks.VMSnapshot.Add(status.CheckFailed, res)
	appendSep(errStr, res)
}

func (e *execution) waitForVMSnapshotReady(ctx context.Context, errStr *string) (bool, time.Duration) {
	waitStart := time.Now()
	log.Printf("Waiting for VMSnapshot %q ready (started at %s)", e.snapshotName(), waitStart.Format(time.RFC3339))
	err := wait.PollImmediateWithContext(ctx, pollInterval, e.checkupConfig.VMITimeout, func(ctx context.Context) (bool, error) {
		snapshot, err := e.client.GetVirtualMachineSnapshot(ctx, e.namespace, e.snapshotName())
		if err != nil {
			return false, ignoreNotFound(err)
		}
		if snapshot.Status != nil && snapshot.Status.ReadyToUse != nil && *snapshot.Status.ReadyToUse {
			return true, nil
		}
		if snapshot.Status != nil && snapshot.Status.Phase == snapshotv1alpha1.Failed {
			if snapshot.Status.Error != nil && snapshot.Status.Error.Message != nil {
				return false, fmt.Errorf("snapshot failed: %s", *snapshot.Status.Error.Message)
			}
			return false, errors.New("snapshot failed")
		}
		return false, nil
	})
	elapsed := time.Since(waitStart).Round(time.Millisecond)
	if err != nil {
		e.reportVMSnapshotFailure(
			fmt.Sprintf("failed waiting for VMSnapshot %q after %s: %v", e.snapshotName(), elapsed, err),
			errStr,
		)
		return false, 0
	}
	log.Printf("VMSnapshot %q ReadyToUse after %s", e.snapshotName(), elapsed)
	return true, elapsed
}

func (e *execution) validateVMSnapshot(snapshot *snapshotv1alpha1.VirtualMachineSnapshot, errStr *string) bool {
	if snapshot.Status == nil || snapshot.Status.Phase != snapshotv1alpha1.Succeeded {
		phase := "has no status"
		if snapshot.Status != nil {
			phase = string(snapshot.Status.Phase)
		}
		e.reportVMSnapshotFailure(fmt.Sprintf("VMSnapshot %q phase is %s, expected Succeeded", e.snapshotName(), phase), errStr)
		return false
	}

	actual := sets.New[snapshotv1alpha1.Indication](snapshot.Status.Indications...)
	indicationsWithGA := sets.New(
		snapshotv1alpha1.VMSnapshotOnlineSnapshotIndication,
		snapshotv1alpha1.VMSnapshotGuestAgentIndication,
	)
	indicationsWithoutGA := sets.New(
		snapshotv1alpha1.VMSnapshotOnlineSnapshotIndication,
		snapshotv1alpha1.VMSnapshotNoGuestAgentIndication,
	)
	if !actual.Equal(indicationsWithGA) && !actual.Equal(indicationsWithoutGA) {
		e.reportVMSnapshotFailure(
			fmt.Sprintf("VMSnapshot %q indications %v do not equal expected %v or %v",
				e.snapshotName(), sets.List(actual), sets.List(indicationsWithGA), sets.List(indicationsWithoutGA)),
			errStr,
		)
		return false
	}

	if snapshot.Status.SnapshotVolumes == nil {
		e.reportVMSnapshotFailure(fmt.Sprintf("VMSnapshot %q has no SnapshotVolumes", e.snapshotName()), errStr)
		return false
	}

	return true
}

func (e *execution) checkVMSnapshot(ctx context.Context, errStr *string) error {
	log.Print("checkVMSnapshot")

	if e.vmUnderTest == nil {
		log.Print(MessageSkipNoVMI)
		e.checks.VMSnapshot.Set(status.CheckSkipped, MessageSkipNoVMI)
		return nil
	}
	vmSnapshot := &snapshotv1alpha1.VirtualMachineSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name: e.snapshotName(),
		},
		Spec: snapshotv1alpha1.VirtualMachineSnapshotSpec{
			Source: corev1.TypedLocalObjectReference{
				APIGroup: new("kubevirt.io"),
				Kind:     "VirtualMachine",
				Name:     e.vmUnderTest.Name,
			},
		},
	}

	log.Printf("Creating VMSnapshot %q at %s", e.snapshotName(), time.Now().Format(time.RFC3339))
	if _, err := e.client.CreateVirtualMachineSnapshot(ctx, e.namespace, vmSnapshot); err != nil {
		return fmt.Errorf("failed to create VMSnapshot: %w", err)
	}
	log.Printf("VMSnapshot %q created", e.snapshotName())

	ready, elapsed := e.waitForVMSnapshotReady(ctx, errStr)
	if !ready {
		return nil
	}

	snapshot, err := e.client.GetVirtualMachineSnapshot(ctx, e.namespace, e.snapshotName())
	if err != nil {
		return fmt.Errorf("failed to get VMSnapshot %q: %w", e.snapshotName(), err)
	}
	if !e.validateVMSnapshot(snapshot, errStr) {
		return nil
	}

	log.Printf("VMSnapshot for VM %q succeeded, CreationTime=%s, ReadyToUse=%s",
		e.vmUnderTest.Name, formatMetaTime(snapshot.Status.CreationTime), formatBoolPtr(snapshot.Status.ReadyToUse))
	result := &e.checks.VMSnapshot
	result.Add(status.CheckPassed, fmt.Sprintf("VMSnapshot for VM %q succeeded", e.vmUnderTest.Name))
	result.Add(status.CheckPassed, fmt.Sprintf("VMSnapshot name: %s", e.snapshotName()))
	result.Add(status.CheckPassed, fmt.Sprintf("Creation time: %s", formatMetaTime(snapshot.Status.CreationTime)))
	result.Add(status.CheckPassed, fmt.Sprintf("Creation duration: %s",
		snapshot.Status.CreationTime.Time.Sub(snapshot.CreationTimestamp.Time).Round(time.Millisecond)))
	result.Add(status.CheckPassed, fmt.Sprintf("Ready duration: %s", elapsed))
	result.Add(status.CheckPassed, fmt.Sprintf("ReadyToUse=%s", formatBoolPtr(snapshot.Status.ReadyToUse)))
	result.Add(status.CheckPassed, fmt.Sprintf("Indications: %v", snapshot.Status.Indications))
	result.Add(status.CheckPassed, fmt.Sprintf("Included volumes: %v", snapshot.Status.SnapshotVolumes.IncludedVolumes))
	if len(snapshot.Status.SnapshotVolumes.ExcludedVolumes) > 0 {
		result.Add(status.CheckPassed, fmt.Sprintf("Excluded volumes: %v", snapshot.Status.SnapshotVolumes.ExcludedVolumes))
	}
	e.vmSnapshotReady = true
	return nil
}

// stopVMUnderTest stops the VM via the KubeVirt Stop subresource and waits until the VMI is gone.
// Required before VirtualMachineRestore (v1alpha1 has no StopTarget policy).
func (e *execution) stopVMUnderTest(ctx context.Context) error {
	if e.vmUnderTest == nil {
		return nil
	}
	vmName := e.vmUnderTest.Name
	log.Printf("Stopping VM %q", vmName)

	if err := e.client.StopVirtualMachine(ctx, e.namespace, vmName, &kvcorev1.StopOptions{}); err != nil {
		return fmt.Errorf("failed to stop VM %q: %w", vmName, err)
	}

	log.Printf("Waiting for VMI %q to disappear", vmName)
	if err := wait.PollImmediateWithContext(ctx, pollInterval, e.checkupConfig.VMITimeout, func(ctx context.Context) (bool, error) {
		_, err := e.client.GetVirtualMachineInstance(ctx, e.namespace, vmName)
		if err != nil {
			if k8serrors.IsNotFound(err) {
				return true, nil
			}
			return false, err
		}
		return false, nil
	}); err != nil {
		return fmt.Errorf("failed waiting for VMI %q to stop: %w", vmName, err)
	}

	log.Printf("VM %q stopped", vmName)
	return nil
}

// stopVMUnderTestIfRunning stops the VM under test, so its memory is free for the concurrent VMs
// and the next StorageClass.
func (e *execution) stopVMUnderTestIfRunning(ctx context.Context) error {
	if e.vmUnderTest == nil {
		return nil
	}

	_, err := e.client.GetVirtualMachineInstance(ctx, e.namespace, e.vmUnderTest.Name)
	if k8serrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to get VMI %q: %w", e.vmUnderTest.Name, err)
	}

	return e.stopVMUnderTest(ctx)
}

func (e *execution) checkVMRestore(ctx context.Context, errStr *string) error {
	log.Print("checkVMRestore")

	if e.vmUnderTest == nil {
		log.Print(MessageSkipNoVMI)
		e.checks.VMRestore.Set(status.CheckSkipped, MessageSkipNoVMI)
		return nil
	}
	if !e.vmSnapshotReady {
		log.Print(MessageSkipNoSnapshot)
		e.checks.VMRestore.Set(status.CheckSkipped, MessageSkipNoSnapshot)
		return nil
	}

	if err := e.stopVMUnderTest(ctx); err != nil {
		return fmt.Errorf("failed to stop VM before restore: %w", err)
	}

	vmRestore := &snapshotv1alpha1.VirtualMachineRestore{
		ObjectMeta: metav1.ObjectMeta{
			Name: e.restoreName(),
		},
		Spec: snapshotv1alpha1.VirtualMachineRestoreSpec{
			Target: corev1.TypedLocalObjectReference{
				APIGroup: new("kubevirt.io"),
				Kind:     "VirtualMachine",
				Name:     e.vmUnderTest.Name,
			},
			VirtualMachineSnapshotName: e.snapshotName(),
		},
	}

	log.Printf("Creating VMRestore %q at %s", e.restoreName(), time.Now().Format(time.RFC3339))
	if _, err := e.client.CreateVirtualMachineRestore(ctx, e.namespace, vmRestore); err != nil {
		return fmt.Errorf("failed to create VMRestore: %w", err)
	}
	log.Printf("VMRestore %q created", e.restoreName())

	complete, elapsed := e.waitForVMRestoreComplete(ctx, errStr)
	if !complete {
		return nil
	}

	restore, err := e.client.GetVirtualMachineRestore(ctx, e.namespace, e.restoreName())
	if err != nil {
		return fmt.Errorf("failed to get VMRestore %q: %w", e.restoreName(), err)
	}
	if !e.validateVMRestore(restore, errStr) {
		return nil
	}

	log.Printf("VMRestore for VM %q succeeded (RestoreTime=%s, Complete=%s)",
		e.vmUnderTest.Name, formatMetaTime(restore.Status.RestoreTime), formatBoolPtr(restore.Status.Complete))

	result := &e.checks.VMRestore
	result.Add(status.CheckPassed, fmt.Sprintf("VMRestore for VM %q succeeded", e.vmUnderTest.Name))
	result.Add(status.CheckPassed, fmt.Sprintf("VMRestore name: %s", e.restoreName()))
	result.Add(status.CheckPassed, fmt.Sprintf("Restore time: %s", formatMetaTime(restore.Status.RestoreTime)))
	result.Add(status.CheckPassed, fmt.Sprintf("Complete duration: %s", elapsed))
	result.Add(status.CheckPassed, fmt.Sprintf("Complete=%s", formatBoolPtr(restore.Status.Complete)))
	return nil
}

func (e *execution) reportVMRestoreFailure(res string, errStr *string) {
	log.Print(res)
	e.checks.VMRestore.Add(status.CheckFailed, res)
	appendSep(errStr, res)
}

func (e *execution) waitForVMRestoreComplete(ctx context.Context, errStr *string) (bool, time.Duration) {
	waitStart := time.Now()
	log.Printf("Waiting for VMRestore %q complete (started at %s)", e.restoreName(), waitStart.Format(time.RFC3339))
	err := wait.PollImmediateWithContext(ctx, pollInterval, e.checkupConfig.VMITimeout, func(ctx context.Context) (bool, error) {
		restore, err := e.client.GetVirtualMachineRestore(ctx, e.namespace, e.restoreName())
		if err != nil {
			return false, ignoreNotFound(err)
		}
		if restore.Status != nil && restore.Status.Complete != nil && *restore.Status.Complete {
			return true, nil
		}
		return false, nil
	})
	elapsed := time.Since(waitStart).Round(time.Millisecond)
	if err != nil {
		e.reportVMRestoreFailure(
			fmt.Sprintf("failed waiting for VMRestore %q after %s: %v", e.restoreName(), elapsed, err),
			errStr,
		)
		return false, 0
	}
	log.Printf("VMRestore %q complete after %s", e.restoreName(), elapsed)
	return true, elapsed
}

func (e *execution) validateVMRestore(restore *snapshotv1alpha1.VirtualMachineRestore, errStr *string) bool {
	if restore.Status == nil {
		e.reportVMRestoreFailure(fmt.Sprintf("VMRestore %q has no status", e.restoreName()), errStr)
		return false
	}
	if restore.Status.Complete == nil || !*restore.Status.Complete {
		e.reportVMRestoreFailure(fmt.Sprintf("VMRestore %q is not complete", e.restoreName()), errStr)
		return false
	}
	if len(restore.Status.Restores) == 0 {
		e.reportVMRestoreFailure(fmt.Sprintf("VMRestore %q has no volume restores", e.restoreName()), errStr)
		return false
	}

	expectedVolumes := sets.New[string]()
	for _, vol := range e.vmUnderTest.Spec.Template.Spec.Volumes {
		expectedVolumes.Insert(vol.Name)
	}
	restoredVolumes := sets.New[string]()
	for _, vr := range restore.Status.Restores {
		restoredVolumes.Insert(vr.VolumeName)
	}
	if !expectedVolumes.Equal(restoredVolumes.Intersection(expectedVolumes)) {
		e.reportVMRestoreFailure(
			fmt.Sprintf("VMRestore %q restored volumes %v do not contain all expected %v",
				e.restoreName(), sets.List(restoredVolumes), sets.List(expectedVolumes)),
			errStr,
		)
		return false
	}
	return true
}

func (e *execution) snapshotName() string {
	return fmt.Sprintf("snapshot-%s", e.vmUnderTest.Name)
}

func (e *execution) restoreName() string {
	return fmt.Sprintf("restore-%s", e.vmUnderTest.Name)
}

func appendSep(s *string, appended string) {
	if s == nil {
		return
	}
	if *s == "" {
		*s = appended
		return
	}
	*s = *s + "\n" + appended
}

func formatMetaTime(t *metav1.Time) string {
	if t == nil {
		return "<nil>"
	}
	return t.UTC().Format("15:04:05 UTC")
}

func formatBoolPtr(b *bool) string {
	if b == nil {
		return "<nil>"
	}
	return strconv.FormatBool(*b)
}

// FIXME: use slices.contains instead
func contains(s []string, str string) bool {
	for _, v := range s {
		if v == str {
			return true
		}
	}

	return false
}

func ignoreNotFound(err error) error {
	if k8serrors.IsNotFound(err) {
		return nil
	}
	return err
}
