package v1alpha1

import (
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/scheme"
)

var (
	GroupVersion  = schema.GroupVersion{Group: "agent.managed.io", Version: "v1alpha1"}
	SchemeBuilder = &scheme.Builder{GroupVersion: GroupVersion}
	AddToScheme   = SchemeBuilder.AddToScheme
	// SchemeGroupVersion is required by generated applyconfigurations (prom-op pattern).
	SchemeGroupVersion = GroupVersion
)

// Resource takes an unqualified resource and returns a Group qualified GroupResource
// (required by generated listers, prom-op pattern).
func Resource(resource string) schema.GroupResource {
	return SchemeGroupVersion.WithResource(resource).GroupResource()
}
