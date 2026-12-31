/*
Copyright Meshery Authors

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

package v1alpha1

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	v1alpha2 "github.com/meshery/meshery-operator/api/v1alpha2"
	meshkiterrors "github.com/meshery/meshkit/errors"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

const (
	metadataEnvKey       = "env"
	productionEnvValue   = "production"
	stagingEnvValue      = "staging"
	testNamespace        = "meshery"
	testBrokerName       = "meshery-broker"
	testMeshSyncName     = "meshery-meshsync"
	testInternalEndpoint = "10.0.0.1:4222"
	// whitelistKey is the WatchList ConfigMap key MeshSync reads its resource
	// filter from.
	whitelistKey = "whitelist"
)

func TestBrokerConversionRoundTrip(t *testing.T) {
	lbClass := "internal"
	orig := &Broker{
		ObjectMeta: metav1.ObjectMeta{Name: testBrokerName, Namespace: testNamespace, Labels: map[string]string{"app": "meshery"}},
		Spec: BrokerSpec{
			Repository: "myregistry.corp.internal/nats",
			Version:    "2.14.2-alpine",
			Reloader: &BrokerReloaderSpec{
				Repository: "myregistry.corp.internal/nats-server-config-reloader",
				Version:    "0.25.0",
			},
			Size: 3,
			Service: BrokerServiceSpec{
				Type:                     corev1.ServiceTypeLoadBalancer,
				Annotations:              map[string]string{"a": "b"},
				LoadBalancerClass:        &lbClass,
				LoadBalancerSourceRanges: []string{"10.0.0.0/8"},
				ExternalEndpointOverride: "ext.example.com:4222",
			},
		},
		Status: BrokerStatus{
			Endpoint:   Endpoint{Internal: testInternalEndpoint, External: "1.2.3.4:4222"},
			Conditions: []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue, Reason: "ok"}},
		},
	}

	hub := &v1alpha2.Broker{}
	if err := orig.ConvertTo(hub); err != nil {
		t.Fatalf("ConvertTo: %v", err)
	}
	if hub.Spec.Size != 3 || hub.Spec.Service.Type != corev1.ServiceTypeLoadBalancer || hub.Status.Endpoint.Internal != testInternalEndpoint {
		t.Fatalf("hub not populated correctly: %+v", hub.Spec)
	}

	back := &Broker{}
	if err := back.ConvertFrom(hub); err != nil {
		t.Fatalf("ConvertFrom: %v", err)
	}
	if !reflect.DeepEqual(orig, back) {
		t.Errorf("round-trip mismatch:\n orig=%+v\n back=%+v", orig, back)
	}
}

func TestBrokerConnectionsV1Alpha1ToV1Alpha2RoundTrip(t *testing.T) {
	orig := &Broker{
		ObjectMeta: metav1.ObjectMeta{Name: testBrokerName, Namespace: testNamespace},
		Spec:       BrokerSpec{Size: 3},
		Status: BrokerStatus{
			Connections: &BrokerConnectionSummary{
				TotalClients:      5,
				ReachableReplicas: 2,
				DesiredReplicas:   3,
				Partial:           true,
			},
		},
	}

	hub := &v1alpha2.Broker{}
	if err := orig.ConvertTo(hub); err != nil {
		t.Fatalf("ConvertTo: %v", err)
	}
	if hub.Status.Connections == nil {
		t.Fatal("hub.Status.Connections is nil after ConvertTo")
	}
	if hub.Status.Connections.TotalClients != 5 ||
		hub.Status.Connections.ReachableReplicas != 2 ||
		hub.Status.Connections.DesiredReplicas != 3 ||
		!hub.Status.Connections.Partial {
		t.Fatalf("unexpected hub.Status.Connections: %+v", hub.Status.Connections)
	}

	back := &Broker{}
	if err := back.ConvertFrom(hub); err != nil {
		t.Fatalf("ConvertFrom: %v", err)
	}
	if !reflect.DeepEqual(orig, back) {
		t.Errorf("round-trip mismatch:\n orig=%+v\n back=%+v", orig, back)
	}
}

func TestBrokerConnectionsV1Alpha2ToV1Alpha1RoundTrip(t *testing.T) {
	orig := &v1alpha2.Broker{
		ObjectMeta: metav1.ObjectMeta{Name: testBrokerName, Namespace: testNamespace},
		Spec:       v1alpha2.BrokerSpec{Size: 1},
		Status: v1alpha2.BrokerStatus{
			Connections: &v1alpha2.BrokerConnectionSummary{
				TotalClients:      0,
				ReachableReplicas: 0,
				DesiredReplicas:   1,
				Partial:           true,
			},
		},
	}

	spoke := &Broker{}
	if err := spoke.ConvertFrom(orig); err != nil {
		t.Fatalf("ConvertFrom: %v", err)
	}
	if spoke.Status.Connections == nil {
		t.Fatal("spoke.Status.Connections is nil after ConvertFrom")
	}
	if spoke.Status.Connections.TotalClients != 0 ||
		spoke.Status.Connections.ReachableReplicas != 0 ||
		spoke.Status.Connections.DesiredReplicas != 1 ||
		!spoke.Status.Connections.Partial {
		t.Fatalf("unexpected spoke.Status.Connections: %+v", spoke.Status.Connections)
	}

	back := &v1alpha2.Broker{}
	if err := spoke.ConvertTo(back); err != nil {
		t.Fatalf("ConvertTo: %v", err)
	}
	if !reflect.DeepEqual(orig, back) {
		t.Errorf("round-trip mismatch:\n orig=%+v\n back=%+v", orig, back)
	}
}

func TestMeshSyncConversionRoundTrip(t *testing.T) {
	orig := &MeshSync{
		ObjectMeta: metav1.ObjectMeta{Name: testMeshSyncName, Namespace: testNamespace},
		Spec: MeshSyncSpec{
			Repository: "myregistry.corp.internal/meshery/meshsync",
			Size:       2,
			Version:    "stable-latest",
			Broker:     MeshsyncBroker{Native: NativeMeshsyncBroker{Name: testBrokerName, Namespace: testNamespace}},
			WatchList: corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "meshery-meshsync-watch"},
				Data:       map[string]string{whitelistKey: "[]"},
			},
		},
		Status: MeshSyncStatus{
			PublishingTo: "nats://10.0.0.1:4222",
			Conditions:   []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue, Reason: "ok"}},
		},
	}

	hub := &v1alpha2.MeshSync{}
	if err := orig.ConvertTo(hub); err != nil {
		t.Fatalf("ConvertTo: %v", err)
	}
	if hub.Spec.Broker.Native.Name != testBrokerName || hub.Spec.WatchList.Data[whitelistKey] != "[]" {
		t.Fatalf("hub not populated correctly: %+v", hub.Spec)
	}

	back := &MeshSync{}
	if err := back.ConvertFrom(hub); err != nil {
		t.Fatalf("ConvertFrom: %v", err)
	}
	if !reflect.DeepEqual(orig, back) {
		t.Errorf("round-trip mismatch:\n orig=%+v\n back=%+v", orig, back)
	}
}

func TestMeshSyncTierConfigConversionRoundTrip(t *testing.T) {
	orig := &MeshSync{
		ObjectMeta: metav1.ObjectMeta{Name: testMeshSyncName, Namespace: testNamespace},
		Spec: MeshSyncSpec{
			Size: 1,
			TierConfig: &MeshsyncTierConfig{
				Mode:          "tiered",
				EnabledInfra:  []string{"istio", "prometheus-operator"},
				DisabledInfra: []string{"linkerd"},
			},
		},
	}

	hub := &v1alpha2.MeshSync{}
	if err := orig.ConvertTo(hub); err != nil {
		t.Fatalf("ConvertTo: %v", err)
	}
	if hub.Spec.TierConfig == nil || hub.Spec.TierConfig.Mode != "tiered" ||
		len(hub.Spec.TierConfig.EnabledInfra) != 2 || len(hub.Spec.TierConfig.DisabledInfra) != 1 {
		t.Fatalf("hub TierConfig not populated correctly: %+v", hub.Spec.TierConfig)
	}

	back := &MeshSync{}
	if err := back.ConvertFrom(hub); err != nil {
		t.Fatalf("ConvertFrom: %v", err)
	}
	if !reflect.DeepEqual(orig, back) {
		t.Errorf("round-trip mismatch:\n orig=%+v\n back=%+v", orig, back)
	}

	// Verify omitting TierConfig preserves backward-compatible JSON without tierConfig.
	withoutTier := &MeshSync{
		ObjectMeta: metav1.ObjectMeta{Name: testMeshSyncName, Namespace: testNamespace},
		Spec:       MeshSyncSpec{Size: 1},
	}
	raw, err := json.Marshal(withoutTier)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if strings.Contains(string(raw), "tierConfig") {
		t.Errorf("expected nil TierConfig to be omitted from JSON, got: %s", raw)
	}
}

const (
	isolationAnnotationKey   = "key"
	isolationAnnotationValue = "original"
	isolationOwnerKind       = "Test"
	isolationOwnerName       = "owner"
	isolationFinalizer       = "meshery.io/test-finalizer"
	isolationMutatedValue    = "changed"
)

// isolationTestObjectMeta returns ObjectMeta populated with every map and slice
// field TestBrokerConversionObjectMetaIsolation checks for aliasing.
func isolationTestObjectMeta() metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:            testBrokerName,
		Labels:          map[string]string{metadataEnvKey: productionEnvValue},
		Annotations:     map[string]string{isolationAnnotationKey: isolationAnnotationValue},
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: isolationOwnerKind, Name: isolationOwnerName, UID: types.UID("owner-uid")}},
		Finalizers:      []string{isolationFinalizer},
	}
}

// assertObjectMetaIsolated checks that dst holds copies of src's owner
// references, finalizers, annotations and labels, then mutates dst and checks
// src is unchanged. srcName is how src is named in failure messages.
func assertObjectMetaIsolated(t *testing.T, srcName string, src, dst *metav1.ObjectMeta) {
	t.Helper()
	if !reflect.DeepEqual(dst.OwnerReferences, src.OwnerReferences) || !reflect.DeepEqual(dst.Finalizers, src.Finalizers) {
		t.Fatalf("ObjectMeta slices were not copied: ownerReferences=%v finalizers=%v", dst.OwnerReferences, dst.Finalizers)
	}
	dst.OwnerReferences[0].Name = isolationMutatedValue
	dst.Finalizers[0] = isolationMutatedValue
	if src.OwnerReferences[0].Name != isolationOwnerName || src.Finalizers[0] != isolationFinalizer {
		t.Errorf("Leaked ObjectMeta slice mutation: ownerReferences=%v finalizers=%v", src.OwnerReferences, src.Finalizers)
	}
	if dst.Annotations[isolationAnnotationKey] != isolationAnnotationValue {
		t.Fatalf("Converted annotation = %q, want original", dst.Annotations[isolationAnnotationKey])
	}
	dst.Annotations[isolationAnnotationKey] = isolationMutatedValue
	if src.Annotations[isolationAnnotationKey] != isolationAnnotationValue {
		t.Errorf("Leaked annotation mutation: got %q", src.Annotations[isolationAnnotationKey])
	}
	dst.Labels[metadataEnvKey] = stagingEnvValue
	if src.Labels[metadataEnvKey] != productionEnvValue {
		t.Errorf("Leaked metadata mutation: %s.Labels['env'] = %q, want 'production'", srcName, src.Labels["env"])
	}
}

// TestBrokerConversionObjectMetaIsolation ensures converted objects do not share
// label/annotation maps with their source, in both conversion directions and for
// both kinds.
func TestBrokerConversionObjectMetaIsolation(t *testing.T) {
	t.Run("Broker ConvertTo", func(t *testing.T) {
		orig := &Broker{ObjectMeta: isolationTestObjectMeta()}
		hub := &v1alpha2.Broker{}
		if err := orig.ConvertTo(hub); err != nil {
			t.Fatalf("ConvertTo failed: %v", err)
		}
		assertObjectMetaIsolated(t, "orig", &orig.ObjectMeta, &hub.ObjectMeta)
	})

	t.Run("Broker ConvertFrom", func(t *testing.T) {
		hub := &v1alpha2.Broker{ObjectMeta: isolationTestObjectMeta()}
		spoke := &Broker{}
		if err := spoke.ConvertFrom(hub); err != nil {
			t.Fatalf("ConvertFrom failed: %v", err)
		}
		assertObjectMetaIsolated(t, "hub", &hub.ObjectMeta, &spoke.ObjectMeta)
	})

	t.Run("MeshSync ConvertTo", func(t *testing.T) {
		orig := &MeshSync{ObjectMeta: isolationTestObjectMeta()}
		hub := &v1alpha2.MeshSync{}
		if err := orig.ConvertTo(hub); err != nil {
			t.Fatalf("ConvertTo failed: %v", err)
		}
		assertObjectMetaIsolated(t, "orig", &orig.ObjectMeta, &hub.ObjectMeta)
	})

	t.Run("MeshSync ConvertFrom", func(t *testing.T) {
		hub := &v1alpha2.MeshSync{ObjectMeta: isolationTestObjectMeta()}
		spoke := &MeshSync{}
		if err := spoke.ConvertFrom(hub); err != nil {
			t.Fatalf("ConvertFrom failed: %v", err)
		}
		assertObjectMetaIsolated(t, "hub", &hub.ObjectMeta, &spoke.ObjectMeta)
	})
}

// TestConversionNilAndWrongTypeReturnError ensures nil, typed-nil, and wrong-type
// arguments produce errors instead of panicking.
func TestConversionNilAndWrongTypeReturnError(t *testing.T) {
	b := &Broker{}
	m := &MeshSync{}

	cases := map[string]func() error{
		"Broker ConvertTo nil":            func() error { return b.ConvertTo(nil) },
		"Broker ConvertTo typed nil":      func() error { return b.ConvertTo((*v1alpha2.Broker)(nil)) },
		"Broker ConvertTo wrong type":     func() error { return b.ConvertTo(&v1alpha2.MeshSync{}) },
		"Broker ConvertFrom nil":          func() error { return b.ConvertFrom(nil) },
		"Broker ConvertFrom typed nil":    func() error { return b.ConvertFrom((*v1alpha2.Broker)(nil)) },
		"Broker ConvertFrom wrong type":   func() error { return b.ConvertFrom(&v1alpha2.MeshSync{}) },
		"MeshSync ConvertTo nil":          func() error { return m.ConvertTo(nil) },
		"MeshSync ConvertTo typed nil":    func() error { return m.ConvertTo((*v1alpha2.MeshSync)(nil)) },
		"MeshSync ConvertTo wrong type":   func() error { return m.ConvertTo(&v1alpha2.Broker{}) },
		"MeshSync ConvertFrom nil":        func() error { return m.ConvertFrom(nil) },
		"MeshSync ConvertFrom typed nil":  func() error { return m.ConvertFrom((*v1alpha2.MeshSync)(nil)) },
		"MeshSync ConvertFrom wrong type": func() error { return m.ConvertFrom(&v1alpha2.Broker{}) },
	}

	for name, call := range cases {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("panicked: %v", r)
				}
			}()
			err := call()
			if err == nil {
				t.Fatalf("expected an error, got nil")
			}
			if code := meshkiterrors.GetCode(err); code != ErrInvalidConversionHubCode {
				t.Errorf("error code = %q, want %q", code, ErrInvalidConversionHubCode)
			}
		})
	}
}
