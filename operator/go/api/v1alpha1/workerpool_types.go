// Package v1alpha1 is the WorkerPool API, project.sad.upv.es/v1alpha1.
// controller-gen reads the markers in this file to produce the CRD (make generate).
//
// +kubebuilder:object:generate=true
// +groupName=project.sad.upv.es
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/scheme"
)

var (
	GroupVersion  = schema.GroupVersion{Group: "project.sad.upv.es", Version: "v1alpha1"}
	SchemeBuilder = &scheme.Builder{GroupVersion: GroupVersion}
	AddToScheme   = SchemeBuilder.AddToScheme
)

// WorkerPoolSpec is what the user wants.
//
// TODO(API): the fields of api/CONTRACT.md, each with a doc comment (it becomes the
// `kubectl explain` text) and validation markers. Validation belongs HERE, in the schema,
// because the API server then rejects a bad object before it is ever stored; a check in
// Reconcile only finds out afterwards. Remember the cross-field rule and immutability:
// both need CEL (+kubebuilder:validation:XValidation).
type WorkerPoolSpec struct {
}

// WorkerPoolStatus is what the operator observed and decided.
//
// TODO(API): the fields of api/CONTRACT.md. Ask yourself what the operator must REMEMBER
// between passes to apply the scale-down delay correctly — and why it cannot remember it
// in a Go variable.
type WorkerPoolStatus struct {
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// WorkerPool runs a pool of workers for a JetStream stream and scales it on the backlog.
//
// TODO(API): printer columns (+kubebuilder:printcolumn) — see the contract.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=wp
type WorkerPool struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   WorkerPoolSpec   `json:"spec"`
	Status WorkerPoolStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type WorkerPoolList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []WorkerPool `json:"items"`
}

func init() { SchemeBuilder.Register(&WorkerPool{}, &WorkerPoolList{}) }
