/*
Copyright 2021.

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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RepoType defines the protocol to use to talk to the upstream server.
// +kubebuilder:validation:Enum=github;gitlab;ssh
type RepoType string

const (
	GitHub RepoType = "github"
	GitLab RepoType = "gitlab"
	SSH    RepoType = "ssh"
)

// GitHubAPIType identifies the GitHub API generation used for polling.
type GitHubAPIType string

const (
	// GitHubAPIV3 uses GitHub's REST API.
	GitHubAPIV3 GitHubAPIType = "v3"
	// GitHubAPIV4 uses GitHub's GraphQL API.
	GitHubAPIV4 GitHubAPIType = "v4"
)

// PolledRepositorySpec defines the desired state of PolledRepository
// +kubebuilder:validation:XValidation:rule="!has(self.type) || self.type != 'ssh' || has(self.auth)",message="spec.auth is required when type is ssh"
// +kubebuilder:validation:XValidation:rule="!has(self.type) || self.type != 'ssh' || has(self.ssh)",message="spec.ssh is required when type is ssh"
// +kubebuilder:validation:XValidation:rule="!has(self.type) || self.type != 'ssh' || self.url.startsWith('ssh://')",message="spec.url must use ssh:// when type is ssh"
type PolledRepositorySpec struct {
	// URL is the Git repository URL to poll.
	// +kubebuilder:validation:Pattern="^(https|ssh)://"
	// +required
	URL string `json:"url"`

	// Ref is the branch or tag to poll within the repository.
	// +required
	Ref string `json:"ref,omitempty"`

	// Auth provides an optional secret for polling the repository.
	// +optional
	Auth *AuthSecret `json:"auth,omitempty"`

	// Type is the protocol to use to access the repository.
	// +kubebuilder:validation:Enum=github;gitlab;ssh
	Type RepoType `json:"type,omitempty"`

	// GitHub contains options specific to GitHub API polling.
	// +optional
	GitHub *GitHubOptions `json:"github,omitempty"`

	// SSH contains options specific to SSH polling.
	// +optional
	SSH *SSHOptions `json:"ssh,omitempty"`

	// Frequency is how often to poll this repository.
	//+kubebuilder:default:="5m"
	// +required
	Frequency *metav1.Duration `json:"frequency,omitempty"`

	// The notification URL, this is where CloudEvents are dispatched to for
	// this repository.
	// +kubebuilder:validation:Pattern="^(http|https)://"
	// +required
	Endpoint string `json:"endpoint"`

	// TODO: Retries...guarantees around delivery?
	// Errors in delivery will cause rereconciliation?
}

// AuthSecret references a secret for authenticating the request.
type AuthSecret struct {
	// This is a local reference to the named secret to fetch.
	// For GitHub and GitLab, the selected key contains an API token. For SSH,
	// it contains a PEM-encoded private key.
	SecretRef corev1.LocalObjectReference `json:"secretRef,omitempty"`
	// Key selects the data key from SecretRef. It defaults to "token" for
	// GitHub and GitLab repositories and "ssh-privatekey" for SSH repositories.
	// +optional
	Key string `json:"key,omitempty"`
}

// GitHubOptions configures GitHub API polling.
type GitHubOptions struct {
	// Type selects the GitHub API generation. It defaults to the REST API (v3).
	// +kubebuilder:validation:Enum=v3;v4
	// +kubebuilder:default:=v3
	// +optional
	Type GitHubAPIType `json:"type,omitempty"`

	// OmitChitauriPreviewHeader omits the explicit REST API Accept header. The
	// field name is retained for compatibility with the former Chitauri preview
	// header behavior.
	// +optional
	OmitChitauriPreviewHeader bool `json:"omitChitauriPreviewHeader,omitempty"`
}

// SSHOptions configures Git-over-SSH polling.
type SSHOptions struct {
	// HostKey is the public SSH host key used to verify the Git server. It must
	// use authorized_keys format, for example "ssh-ed25519 AAAAC3...".
	// +kubebuilder:validation:MinLength=1
	// +required
	HostKey string `json:"hostKey"`
}

// PolledRepositoryStatus defines the observed state of PolledRepository
type PolledRepositoryStatus struct {
	PollStatus         `json:"pollStatus,omitempty"`
	LastError          string `json:"lastError,omitempty"`
	ObservedGeneration int64  `json:"observedGeneration,omitempty"`
}

// PollStatus represents the last polled state of the repo.
type PollStatus struct {
	Ref  string `json:"ref"`
	SHA  string `json:"sha"`
	ETag string `json:"etag"`
}

// Equal returns true if two PollStatus values match.
func (p PollStatus) Equal(o PollStatus) bool {
	return (p.Ref == o.Ref) && (p.SHA == o.SHA) && (p.ETag == o.ETag)
}

//+kubebuilder:object:root=true
//+kubebuilder:subresource:status
//+kubebuilder:printcolumn:name="URL",type=string,JSONPath=`.spec.url`
//+kubebuilder:printcolumn:name="Ref",type=string,JSONPath=".status.pollStatus.ref",description=""
//+kubebuilder:printcolumn:name="SHA",type=string,JSONPath=".status.pollStatus.sha",description=""
//+kubebuilder:printcolumn:name="Error",type=string,JSONPath=".status.lastError",description=""

// PolledRepository is the Schema for the polledrepositories API
type PolledRepository struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   PolledRepositorySpec   `json:"spec,omitempty"`
	Status PolledRepositoryStatus `json:"status,omitempty"`
}

//+kubebuilder:object:root=true

// PolledRepositoryList contains a list of PolledRepository
type PolledRepositoryList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PolledRepository `json:"items"`
}

func init() {
	SchemeBuilder.Register(&PolledRepository{}, &PolledRepositoryList{})
}
