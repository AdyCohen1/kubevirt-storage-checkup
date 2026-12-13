# kubevirt-storage-checkup

This checkup performs storage checks, validating storage is working correctly for virtual machines. The checkup is using the Kiagnose engine.

## Permissions

The [following](manifests/storage_checkup_permissions.yaml) ServiceAccount, Role and RoleBinding should be applied on the test namespace.

The Role grants `create`/`delete`/`get`/`patch` on VirtualMachines. `get` and `patch` are used for declarative volume hotplug.

```bash
kubectl apply -n <target-namespace> -f manifests/storage_checkup_permissions.yaml
```

Cluster admin should create the following cluster-reader permissions for dedicated `storage-checkup-sa` ServiceAccount and namespace:

```yaml
- apiVersion: rbac.authorization.k8s.io/v1
  kind: ClusterRoleBinding
  metadata:
    name: kubevirt-storage-checkup-clustereader
  roleRef:
    apiGroup: rbac.authorization.k8s.io
    kind: ClusterRole
    name: cluster-reader
  subjects:
  - kind: ServiceAccount
    name: storage-checkup-sa
    namespace: <target-namespace>
```

## Non-OpenShift / Vanilla Kubernetes

If you are running this checkup on vanilla Kubernetes (kubeadm, kOps, etc.) rather than OpenShift, additional setup is required for RBAC, KubeVirt feature gates, networking, and golden images. See [docs/vanilla-k8s-guide.md](docs/vanilla-k8s-guide.md) for the full guide.

## Configuration

|Key|Description|Is Mandatory|Remarks|
|---------------------------------------------|-------------------------------------------------------------------------------------------------------------------|--------------|-------------------------------------------------------------------------------------|
|spec.timeout|How much time before the checkup will try to close itself|False|Default is 10m. It covers every validated storage class; raise it when validating several, see [Multiple storage classes](#multiple-storage-classes)|
|spec.param.storageClass|Optional storage class to be used instead of the default one|False||
|spec.param.storageClasses|Optional comma-separated list of storage classes to validate, e.g. `sc-a,sc-b`|False|Combined with `storageClass` (validated first), duplicates removed. When neither is set, only the default storage class is validated. See [Multiple storage classes](#multiple-storage-classes)|
|spec.param.vmiTimeout|Optional timeout for VMI operations|False|Default is 3m|
|spec.param.numOfVMs|Optional number of concurrent VMs to boot|False|Default is 10|
|spec.param.numOfDataVolumes|Optional number of additional data volumes to attach to the VM|False|Default is 0, max is 10|
|spec.param.skipTeardown|Controls whether the teardown steps should be skipped after checkup completion|False|Available modes: `always`, `onfailure`, `never`. Default is `never`|
|spec.param.skipChecks|Comma-separated list of checks to skip|False|Available checks: `vmHotplugVolume`, `vmLiveMigration`, `vmSnapshot`, `vmRestore`, `concurrentVMBoot`. Default is to run all checks|


### Example

In order to execute the checkup, the [following](manifests/storage_checkup.yaml) ConfigMap and Job should be applied on the test namespace.

You can create the ConfigMap and Job with:
```bash
export CHECKUP_NAMESPACE=<target-namespace>

envsubst < manifests/storage_checkup.yaml|kubectl apply -f -
```

and cleanup them with:
```bash
envsubst < manifests/storage_checkup.yaml|kubectl delete -f -
```

### SkipTeardown Modes

The `skipTeardown` field provides more flexibility for debugging by allowing control over when teardown steps are skipped. The available modes are:

- **`always`/`true`**: Skips the teardown process in all cases. This is useful when you want to keep resources for further inspection.
- **`onfailure`**: Skips teardown only if a failure occurs. This is particularly helpful when debugging issues after a failure.
- **`never`/`false`**: Always performs the teardown steps, ensuring that all resources are cleaned up after the checkup run. This is the default behavior.

### SkipChecks

For debugging purposes, the `skipChecks` field skips checks, for example when the feature they exercise is not enabled. It takes the names of the checks as they appear under `status.result`:

```yaml
spec.param.skipChecks: "vmSnapshot,vmRestore"
```

A skipped check reports `Skipped - listed in spec.param.skipChecks` and is not counted as a failure. Skipping `vmSnapshot` also skips `vmRestore`, which needs the snapshot. All other checks always run, as later checks build on them. When several storage classes are validated, the listed checks are skipped on every storage class.

### Multiple storage classes

The checkup first runs the cluster-wide checks once (versions, default storage class, StorageProfiles, golden images, existing VMs), then validates each requested storage class independently: Kubernetes/CSI discovery, then the KubeVirt checks (PVC binding, VM boot, clone, hotplug, live migration, snapshot, restore, concurrent boot). A failing storage class does not stop the others; failure reasons are prefixed with `[<storage class>]` when more than one storage class is validated.

Things to consider when validating more than one storage class:
- Each storage class uses a golden image stored on it when there is one. Otherwise the checkup first copies the golden image selected for the run, usually the one on the default storage class, into it (DataVolume `golden-copy-<executionId>`), and all VM disks of that storage class are cloned from the copy. `vmVolumeClone` therefore reports the storage class's own clone support on every storage class.
- The copy is reported as `goldenImageCopy` in the JSON report: `skipped` when no copy was needed, `failed` when the copy failed (the VM checks of that storage class are then skipped), and `warning` when CDI fell back to a host-assisted copy, which means VMs created from the golden image on that storage class are slow to provision. The copy has its own `vmiTimeout`, which counts towards `spec.timeout`.
- The copy is bound immediately, so on node-local storage (for example LVMS) it lands on one node, and the VMs cloned from it are likely to run on that node.
- `spec.timeout` covers all storage classes together, so raise it with the number of storage classes. A storage class that is slow at every step can use up the time; the storage classes after it are then `notRun`, with the timeout in `cluster.error`.
- Each storage class creates its own resources, named with its `executionId`. The concurrent VMs are deleted right after their boot check. The VM under test, the hotplug volume and the copy are deleted at teardown, after all storage classes were validated, unless `skipTeardown` keeps them.

When KubeVirt or CDI is not installed, the Kubernetes/CSI checks still run and the KubeVirt checks are reported as `notRun`; the storage class passes when its Kubernetes/CSI checks pass. The reason is in `status.result.kubevirt.message`, and in `cluster.kubevirt` of the JSON report.

## Checkup Results Retrieval

After the checkup Job had completed, the results are made available at the user-supplied ConfigMap object:

```bash
kubectl get configmap storage-checkup-config -n <target-namespace> -o yaml
```
|Key|Description|Remarks|
|--------------------------------------------------|-------------------------------------------------------------------|----------|
|status.succeeded|Has the checkup succeeded||
|status.failureReason|Failure reason in case of a failure||
|status.startTimestamp|Checkup start timestamp|RFC 3339|
|status.completionTimestamp|Checkup completion timestamp|RFC 3339|
|status.result.cnvVersion|OpenShift Virtualization version||
|status.result.ocpVersion|OpenShift Container Platform cluster version||
|status.result.defaultStorageClass|Indicates whether there is a default storage class||
|status.result.pvcBound|PVC of 10Mi created and bound by the provisioner||
|status.result.storageProfilesWithEmptyClaimPropertySets|StorageProfiles with empty claimPropertySets (unknown provisioners)||
|status.result.storageProfilesWithSpecClaimPropertySets|StorageProfiles with spec-overriden claimPropertySets||
|status.result.storageProfilesWithSmartClone|StorageProfiles with smart clone support (CSI/snapshot)||
|status.result.storageProfilesWithRWX|StorageProfiles with ReadWriteMany access mode||
|status.result.storageProfileMissingVolumeSnapshotClass|StorageProfiles using snapshot-based clone but missing VolumeSnapshotClass||
|status.result.goldenImagesNotUpToDate|Golden images whose DataImportCron is not up to date or DataSource is not ready||
|status.result.goldenImagesNoDataSource|Golden images with no DataSource||
|status.result.vmsWithNonVirtRbdStorageClass|VMs using the plain RBD storageclass when the virtualization storageclass exists||
|status.result.vmsWithUnsetEfsStorageClass|VMs using an EFS storageclass where the gid and uid are not set in the storageclass||
|status.result.vmBootFromGoldenImage|VM created and started from a golden image||
|status.result.vmVolumeClone|VM volume clone type used (efficient or host-assisted) and fallback reason||
|status.result.vmLiveMigration|VM live-migration||
|status.result.vmHotplugVolume|VM volume hotplug and unplug||
|status.result.vmSnapshot|VM snapshot creation and validation||
|status.result.vmRestore|VM restore from snapshot||
|status.result.concurrentVMBoot|Concurrent VM boot from a golden image||
|status.result.k8s.status|Status of the Kubernetes/CSI checks of the selected storage class|`passed`, `warning`, `failed` or `notRun`|
|status.result.k8s.provisioner|Provisioner of the selected storage class||
|status.result.k8s.storageClassDiscovery|Storage class discovery result||
|status.result.k8s.csiDriverDiscovery|CSIDriver discovery result for the provisioner||
|status.result.kubevirt.status|Status of the KubeVirt checks of the selected storage class|`passed`, `warning`, `failed` or `notRun`|
|status.result.kubevirt.message|Why the KubeVirt checks of the selected storage class did not run, for example `Not run - KubeVirt API is not available`|Empty when they ran|
|status.result.selectedStorageClass|Storage class whose results are shown in the keys above|Empty when no storage class was validated|
|status.result.report|Full results of every validated storage class, as JSON|See [JSON report](#json-report)|

The `status.result.*` keys other than `report` show the cluster-wide results and the results of the first validated storage class only. They are kept for existing consumers such as the OpenShift console; the results of every storage class are in the JSON report.

### JSON report

`status.result.report` holds a versioned JSON document. Each check has a `status` (`passed`, `failed`, `warning`, `skipped` or `notRun`), a `message`, and optional `details`:

```json
{
  "version": "v1",
  "summary": {"status": "failed", "failedClusterChecks": [], "passedTargets": ["sc-a"], "failedTargets": ["sc-b"], "notRunTargets": []},
  "cluster": {
    "ocpVersion": "4.20.3", "cnvVersion": "4.20.1",
    "kubevirt": {"status": "passed", "message": "KubeVirt API and CDI installation available"},
    "defaultStorageClass": {"status": "passed", "message": "sc-a"},
    "storageProfiles": {"withSmartClone": ["sc-a"], "withRWX": ["sc-a"], "withSpecClaimPropertySets": [], "missingVolumeSnapshotClass": []},
    "checks": {"goldenImagesNotUpToDate": {"status": "passed", "items": []}}
  },
  "targets": [
    {
      "storageClass": "sc-a", "provisioner": "csi.example.com", "default": true, "executionId": "x7k2p", "status": "passed",
      "storageProfile": {"smartClone": true, "rwx": true, "emptyClaimPropertySets": false, "specClaimPropertySets": false, "missingVolumeSnapshotClass": false},
      "goldenImage": {"kind": "PersistentVolumeClaim", "name": "os-images/rhel9", "storageClass": "sc-a"},
      "k8s": {"status": "passed", "checks": {"storageClassDiscovery": {"status": "passed", "message": "..."}}},
      "kubevirt": {"status": "passed", "checks": {"pvcBound": {"status": "passed", "message": "PVC \"checkup-pvc-x7k2p\" bound"}}}
    }
  ]
}
```

The example is shortened; every check is present in a real report. `summary.passedTargets` also lists the storage classes with warnings; their `status` in `targets` is `warning`. Resource names created for a storage class end with its `executionId`. When an API error or `spec.timeout` stops the checkup, `cluster.error` holds the reason, and the storage classes it left unvalidated are `notRun` and listed in `summary.notRunTargets`. To read the report:

```bash
kubectl get configmap storage-checkup-config -n <target-namespace> -o jsonpath='{.data.status\.result\.report}' | jq .
```