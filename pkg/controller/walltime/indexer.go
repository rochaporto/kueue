/*
Copyright 2026 The Kubernetes Authors.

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

package walltime

import (
	"context"
	"errors"
	"fmt"

	"sigs.k8s.io/controller-runtime/pkg/client"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
)

const (
	// TargetKindKey indexes WalltimePolicies by their targeted Kueue API kind
	// (from either spec.targetRef.kind or spec.targetSelector.kind).
	TargetKindKey = "spec.targetKind"

	// TargetRefKey indexes WalltimePolicies with spec.targetRef by canonical target key
	// ("<Kind>/<namespace>/<name>" for namespaced targets, "<Kind>/<name>" for cluster-scoped targets).
	TargetRefKey = "spec.targetRef"

	// TargetSelectorKindKey indexes WalltimePolicies with spec.targetSelector by their
	// targeted Kueue API kind.
	TargetSelectorKindKey = "spec.targetSelector.kind"
)

// TargetRefIndexValue builds the canonical field-index value for a WalltimePolicy targetRef.
func TargetRefIndexValue(kind kueuealpha.PolicyTargetKind, namespace, name string) string {
	if namespace != "" {
		return fmt.Sprintf("%s/%s/%s", kind, namespace, name)
	}
	return fmt.Sprintf("%s/%s", kind, name)
}

// IndexWalltimePolicyTargetKind extracts the targeted PolicyTargetKind(s) for a WalltimePolicy.
func IndexWalltimePolicyTargetKind(obj client.Object) []string {
	wp, ok := obj.(*kueuealpha.WalltimePolicy)
	if !ok || wp == nil {
		return nil
	}

	var kinds []string
	if wp.Spec.TargetRef != nil && wp.Spec.TargetRef.Kind != "" {
		kinds = append(kinds, string(wp.Spec.TargetRef.Kind))
	}
	if wp.Spec.TargetSelector != nil && wp.Spec.TargetSelector.Kind != "" {
		selKind := string(wp.Spec.TargetSelector.Kind)
		if len(kinds) == 0 || kinds[0] != selKind {
			kinds = append(kinds, selKind)
		}
	}
	return kinds
}

// IndexWalltimePolicyTargetRef extracts the canonical targetRef key for a WalltimePolicy.
func IndexWalltimePolicyTargetRef(obj client.Object) []string {
	wp, ok := obj.(*kueuealpha.WalltimePolicy)
	if !ok || wp == nil || wp.Spec.TargetRef == nil {
		return nil
	}

	ref := wp.Spec.TargetRef
	if ref.Kind == "" || ref.Name == "" {
		return nil
	}

	if ref.Kind == kueuealpha.PolicyTargetKindLocalQueue {
		if ref.Namespace == nil || *ref.Namespace == "" {
			return nil
		}
		return []string{TargetRefIndexValue(ref.Kind, *ref.Namespace, ref.Name)}
	}

	// Cluster-scoped target kinds must not set namespace.
	if ref.Namespace != nil && *ref.Namespace != "" {
		return nil
	}
	return []string{TargetRefIndexValue(ref.Kind, "", ref.Name)}
}

// IndexWalltimePolicyTargetSelectorKind extracts the targetSelector kind for a WalltimePolicy.
func IndexWalltimePolicyTargetSelectorKind(obj client.Object) []string {
	wp, ok := obj.(*kueuealpha.WalltimePolicy)
	if !ok || wp == nil || wp.Spec.TargetSelector == nil || wp.Spec.TargetSelector.Kind == "" {
		return nil
	}
	return []string{string(wp.Spec.TargetSelector.Kind)}
}

// SetupIndexes registers field indexes for WalltimePolicy cached lookups.
func SetupIndexes(ctx context.Context, indexer client.FieldIndexer) error {
	if indexer == nil {
		return errors.New("field indexer must not be nil")
	}
	if err := indexer.IndexField(ctx, &kueuealpha.WalltimePolicy{}, TargetKindKey, IndexWalltimePolicyTargetKind); err != nil {
		return fmt.Errorf("setting index %s for WalltimePolicy: %w", TargetKindKey, err)
	}
	if err := indexer.IndexField(ctx, &kueuealpha.WalltimePolicy{}, TargetRefKey, IndexWalltimePolicyTargetRef); err != nil {
		return fmt.Errorf("setting index %s for WalltimePolicy: %w", TargetRefKey, err)
	}
	if err := indexer.IndexField(ctx, &kueuealpha.WalltimePolicy{}, TargetSelectorKindKey, IndexWalltimePolicyTargetSelectorKind); err != nil {
		return fmt.Errorf("setting index %s for WalltimePolicy: %w", TargetSelectorKindKey, err)
	}
	return nil
}
