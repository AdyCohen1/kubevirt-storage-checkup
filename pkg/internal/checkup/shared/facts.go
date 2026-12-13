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

package shared

import (
	"fmt"

	storagev1 "k8s.io/api/storage/v1"
)

const (
	ErrNoDefaultStorageClass = "No default storage class found. " +
		"Set a default StorageClass on the cluster or provide one via spec.param.storageClass"
	ErrMultipleDefaultStorageClasses = "Multiple default storage classes found. Ensure only one StorageClass is annotated as default"
)

const (
	AnnDefaultStorageClass     = "storageclass.kubernetes.io/is-default-class"
	AnnDefaultVirtStorageClass = "storageclass.kubevirt.io/is-default-virt-class"
)

// Target is the storage class the checkup validates.
type Target struct {
	StorageClass *storagev1.StorageClass
	// CSIDriver is nil when no CSIDriver object exists or CSI discovery does not apply.
	CSIDriver *storagev1.CSIDriver
}

// Name returns the name of the target storage class.
func (t *Target) Name() string {
	return t.StorageClass.Name
}

// Discovery is what the k8s checkup found, passed to the KubeVirt checkup.
type Discovery struct {
	StorageClasses *storagev1.StorageClassList
	// DefaultStorageClass is empty when there is no default.
	DefaultStorageClass string
	// TargetNames are the StorageClasses to validate: the configured ones, or else the default one.
	TargetNames []string
}

// PrimaryTarget returns the first StorageClass to validate, or "" when there is none.
func (d *Discovery) PrimaryTarget() string {
	if len(d.TargetNames) == 0 {
		return ""
	}
	return d.TargetNames[0]
}

// FindStorageClass returns the named class from the supplied list.
func FindStorageClass(scs *storagev1.StorageClassList, name string) (*storagev1.StorageClass, error) {
	if scs != nil {
		for i := range scs.Items {
			if scs.Items[i].Name == name {
				return &scs.Items[i], nil
			}
		}
	}
	return nil, fmt.Errorf("storage class %q not found", name)
}

// FindDefaultStorageClass returns the default StorageClass, the virtualization one first, or nil.
// multiple reports a duplicated default; the first one is still returned.
func FindDefaultStorageClass(scs *storagev1.StorageClassList) (defaultClass *storagev1.StorageClass, multiple bool) {
	if scs == nil {
		return nil, false
	}
	var defaultVirtClass, defaultK8sClass *storagev1.StorageClass
	for i := range scs.Items {
		sc := &scs.Items[i]
		if sc.Annotations[AnnDefaultVirtStorageClass] == "true" {
			if defaultVirtClass == nil {
				defaultVirtClass = sc
			} else {
				multiple = true
			}
		}
		if sc.Annotations[AnnDefaultStorageClass] == "true" {
			if defaultK8sClass == nil {
				defaultK8sClass = sc
			} else {
				multiple = true
			}
		}
	}
	if defaultVirtClass != nil {
		return defaultVirtClass, multiple
	}
	return defaultK8sClass, multiple
}
