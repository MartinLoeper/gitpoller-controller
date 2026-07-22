/*
Copyright 2024.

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

package controller

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gitops-tools/gitpoller-controller/api/v1alpha1"
	pollingv1 "github.com/gitops-tools/gitpoller-controller/api/v1alpha1"
	"github.com/gitops-tools/gitpoller-controller/pkg/git"
	"github.com/gitops-tools/gitpoller-controller/pkg/secrets"
	"github.com/gitops-tools/gitpoller-controller/test/utils"
	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

const (
	testNamespace      = "testing"
	testRepoURL        = "https://github.com/bigkevmcd/go-demo.git"
	testRef            = "main"
	testCommitSHA      = "24317a55785cd98d6c9bf50a5204bc6be17e7316"
	testRepositoryName = "test-repository"
	testCommitETag     = `W/"878f43039ad0553d0d3122d8bc171b01"`
)

func TestReconciliation(t *testing.T) {
	scheme := runtime.NewScheme()
	utils.AssertNoError(t, clientgoscheme.AddToScheme(scheme))
	utils.AssertNoError(t, pollingv1.AddToScheme(scheme))

	t.Run("polling a github repository", func(t *testing.T) {
		repository := newPolledRepository()
		repositoryKey := client.ObjectKeyFromObject(repository)
		k8sClient := newFakeClient(scheme, repository)
		mockPoller := git.NewFakePoller()
		dispatcher := &mockDispatcher{}
		reconciler := &PolledRepositoryReconciler{
			Client: k8sClient,
			Scheme: scheme,
			PollerFactory: func(cl *http.Client, repo *pollingv1.PolledRepository, endpoint, token string, connections *git.SSHConnectionPool) (git.CommitPoller, error) {
				return mockPoller, nil
			},
			EventDispatcher: dispatcher,
		}

		completeStatus := pollingv1.PollStatus{
			Ref:  testRef,
			SHA:  testCommitSHA,
			ETag: testCommitETag,
		}
		responseBody := map[string]interface{}{"id": testRef}

		// The poll status here is empty.
		mockPoller.AddFakeResponse("bigkevmcd/go-demo",
			pollingv1.PollStatus{Ref: testRef},
			responseBody,
			completeStatus)

		mockPoller.AddFakeResponse("bigkevmcd/go-demo",
			completeStatus,
			responseBody,
			completeStatus)

		result, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: repositoryKey})
		utils.AssertNoError(t, err)

		want := ctrl.Result{RequeueAfter: time.Minute * 5}
		if diff := cmp.Diff(want, result); diff != "" {
			t.Errorf("incorrect result:\n%s", diff)
		}

		wantDispatches := []dispatch{
			{
				Endpoint: "https://example.com/testing",
				Commit:   map[string]any{"id": "main"},
			},
		}
		if diff := cmp.Diff(wantDispatches, dispatcher.dispatched); diff != "" {
			t.Errorf("failed to dispatch events:\n%s", diff)
		}
		utils.AssertNoError(t, k8sClient.Get(context.Background(), repositoryKey, repository))
		wantStatus := pollingv1.PolledRepositoryStatus{
			PollStatus: v1alpha1.PollStatus{
				Ref:  testRef,
				SHA:  testCommitSHA,
				ETag: testCommitETag,
			},
		}
		if diff := cmp.Diff(wantStatus, repository.Status); diff != "" {
			t.Errorf("failed to update repository status:\n%s", diff)
		}
	})

	t.Run("checking repository with no updates", func(t *testing.T) {
		repository := newPolledRepository()
		repository.Status.PollStatus = v1alpha1.PollStatus{
			Ref:  testRef,
			SHA:  testCommitSHA,
			ETag: testCommitETag,
		}
		repository.Status.LastError = "previous poll failed"

		repositoryKey := client.ObjectKeyFromObject(repository)
		k8sClient := newFakeClient(scheme, repository)
		mockPoller := git.NewFakePoller()
		dispatcher := &mockDispatcher{}
		reconciler := &PolledRepositoryReconciler{
			Client: k8sClient,
			Scheme: scheme,
			PollerFactory: func(cl *http.Client, repo *pollingv1.PolledRepository, endpoint, token string, connections *git.SSHConnectionPool) (git.CommitPoller, error) {
				return mockPoller, nil
			},
			EventDispatcher: dispatcher,
		}

		completeStatus := pollingv1.PollStatus{
			Ref:  testRef,
			SHA:  testCommitSHA,
			ETag: testCommitETag,
		}
		responseBody := map[string]interface{}{"id": testRef}

		mockPoller.AddFakeResponse("bigkevmcd/go-demo",
			completeStatus,
			responseBody,
			completeStatus)

		result, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: repositoryKey})
		utils.AssertNoError(t, err)

		want := ctrl.Result{RequeueAfter: time.Minute * 5}
		if diff := cmp.Diff(want, result); diff != "" {
			t.Errorf("incorrect result:\n%s", diff)
		}

		if len(dispatcher.dispatched) > 0 {
			t.Errorf("dispatched %v events when no change detected", len(dispatcher.dispatched))
		}
		utils.AssertNoError(t, k8sClient.Get(context.Background(), repositoryKey, repository))
		wantStatus := pollingv1.PolledRepositoryStatus{
			PollStatus: v1alpha1.PollStatus{
				Ref:  testRef,
				SHA:  testCommitSHA,
				ETag: testCommitETag,
			},
		}
		if diff := cmp.Diff(wantStatus, repository.Status); diff != "" {
			t.Errorf("updated repository status when no change:\n%s", diff)
		}
	})

	t.Run("passes through authentication", func(t *testing.T) {
		wantToken := "abc123"
		secret := utils.NewSecret(map[string]string{"token": wantToken})

		repository := newPolledRepository(withSecretRef(secret))
		repositoryKey := client.ObjectKeyFromObject(repository)
		k8sClient := newFakeClient(scheme, repository, secret)
		mockPoller := git.NewFakePoller()
		dispatcher := &mockDispatcher{}
		reconciler := &PolledRepositoryReconciler{
			Client: k8sClient,
			Scheme: scheme,
			PollerFactory: func(cl *http.Client, repo *pollingv1.PolledRepository, endpoint, token string, connections *git.SSHConnectionPool) (git.CommitPoller, error) {
				if token != wantToken {
					t.Fatal("did not pass in a token")
				}
				return mockPoller, nil
			},
			SecretGetter:    secrets.New(k8sClient),
			EventDispatcher: dispatcher,
		}

		completeStatus := pollingv1.PollStatus{
			Ref:  testRef,
			SHA:  testCommitSHA,
			ETag: testCommitETag,
		}
		responseBody := map[string]interface{}{"id": testRef}

		// The poll status here is empty.
		mockPoller.AddFakeResponse("bigkevmcd/go-demo",
			pollingv1.PollStatus{Ref: testRef},
			responseBody,
			completeStatus)

		mockPoller.AddFakeResponse("bigkevmcd/go-demo",
			completeStatus,
			responseBody,
			completeStatus)

		result, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: repositoryKey})
		utils.AssertNoError(t, err)

		want := ctrl.Result{RequeueAfter: time.Minute * 5}
		if diff := cmp.Diff(want, result); diff != "" {
			t.Errorf("incorrect result:\n%s", diff)
		}
	})

}

func TestRepoFromURL(t *testing.T) {
	tests := []struct {
		name         string
		url          string
		wantRepo     string
		wantEndpoint string
	}{
		{
			name:         "github",
			url:          "https://github.com/owner/repository.git",
			wantRepo:     "owner/repository",
			wantEndpoint: "https://api.github.com",
		},
		{
			name:         "github enterprise",
			url:          "https://github.example.com/owner/repository.git",
			wantRepo:     "owner/repository",
			wantEndpoint: "https://github.example.com",
		},
		{
			name:         "ssh",
			url:          "ssh://git@github.example.com:2222/owner/repository.git",
			wantRepo:     "owner/repository.git",
			wantEndpoint: "ssh://git@github.example.com:2222",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo, endpoint, err := repoFromURL(tt.url)
			if err != nil {
				t.Fatal(err)
			}
			if repo != tt.wantRepo || endpoint != tt.wantEndpoint {
				t.Fatalf("repoFromURL() = (%q, %q), want (%q, %q)", repo, endpoint, tt.wantRepo, tt.wantEndpoint)
			}
		})
	}
}

func TestSSHAuthenticationDefaultsToPrivateKey(t *testing.T) {
	scheme := runtime.NewScheme()
	utils.AssertNoError(t, clientgoscheme.AddToScheme(scheme))
	utils.AssertNoError(t, pollingv1.AddToScheme(scheme))

	const wantPrivateKey = "private-key"
	secret := utils.NewSecret(map[string]string{"ssh-privatekey": wantPrivateKey})
	repository := newPolledRepository(withSecretRef(secret))
	repository.Spec.Type = pollingv1.SSH
	k8sClient := newFakeClient(scheme, repository, secret)
	reconciler := &PolledRepositoryReconciler{SecretGetter: secrets.New(k8sClient)}

	credential, err := reconciler.authCredentialForRepo(context.Background(), testNamespace, *repository)
	utils.AssertNoError(t, err)
	if credential != wantPrivateKey {
		t.Fatalf("credential = %q, want %q", credential, wantPrivateKey)
	}
}

func TestMakeCommitPoller(t *testing.T) {
	repository := newPolledRepository()

	poller, err := MakeCommitPoller(http.DefaultClient, repository, "https://api.github.com", "", nil)
	utils.AssertNoError(t, err)
	if _, ok := poller.(*git.GitHubPoller); !ok {
		t.Fatalf("GitHub poller type = %T", poller)
	}

	graphQLRequests := make(chan *http.Request, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		graphQLRequests <- r
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"repository":{"object":{"oid":"24317a55785cd98d6c9bf50a5204bc6be17e7316"}}}}`))
	}))
	t.Cleanup(server.Close)
	repository.Spec.GitHub = &pollingv1.GitHubOptions{Type: pollingv1.GitHubAPIV4}
	poller, err = MakeCommitPoller(server.Client(), repository, server.URL, "", nil)
	utils.AssertNoError(t, err)
	_, _, err = poller.Poll(context.Background(), "owner/repository", pollingv1.PollStatus{Ref: "main"})
	utils.AssertNoError(t, err)
	request := <-graphQLRequests
	if request.Method != http.MethodPost || request.URL.Path != "/api/graphql" {
		t.Fatalf("GitHub v4 request = %s %s, want POST /api/graphql", request.Method, request.URL.Path)
	}

	repository.Spec.GitHub.Type = pollingv1.GitHubAPIType("v5")
	_, err = MakeCommitPoller(http.DefaultClient, repository, "https://api.github.com", "", nil)
	if err == nil || err.Error() != `unsupported GitHub API type "v5"` {
		t.Fatalf("unsupported GitHub API error = %v", err)
	}
	repository.Spec.GitHub = nil

	repository.Spec.Type = pollingv1.GitLab
	poller, err = MakeCommitPoller(http.DefaultClient, repository, "https://gitlab.com", "", nil)
	utils.AssertNoError(t, err)
	if _, ok := poller.(*git.GitLabPoller); !ok {
		t.Fatalf("GitLab poller type = %T", poller)
	}

	repository.Spec.Type = pollingv1.SSH
	_, err = MakeCommitPoller(http.DefaultClient, repository, "ssh://git@example.com", "", nil)
	if err == nil || err.Error() != "spec.ssh is required for SSH repositories" {
		t.Fatalf("missing SSH options error = %v", err)
	}

	repository.Spec.SSH = &pollingv1.SSHOptions{HostKey: "invalid"}
	_, err = MakeCommitPoller(http.DefaultClient, repository, "ssh://git@example.com", "", nil)
	if err == nil || err.Error() != "SSH connection pool is required" {
		t.Fatalf("missing SSH pool error = %v", err)
	}

	repository.Spec.Type = pollingv1.RepoType("unknown")
	_, err = MakeCommitPoller(http.DefaultClient, repository, "", "", nil)
	if err == nil || err.Error() != `unsupported repository type "unknown"` {
		t.Fatalf("unsupported repository error = %v", err)
	}
}

func withSecretRef(s *corev1.Secret) func(*pollingv1.PolledRepository) {
	return func(r *pollingv1.PolledRepository) {
		r.Spec.Auth = &pollingv1.AuthSecret{
			SecretRef: corev1.LocalObjectReference{
				Name: s.Name,
			},
		}
	}
}

func newPolledRepository(opts ...func(*pollingv1.PolledRepository)) *pollingv1.PolledRepository {
	repo := &pollingv1.PolledRepository{
		ObjectMeta: metav1.ObjectMeta{
			Name:      testRepositoryName,
			Namespace: testNamespace,
		},
		Spec: pollingv1.PolledRepositorySpec{
			URL:       testRepoURL,
			Ref:       testRef,
			Endpoint:  "https://example.com/testing",
			Type:      pollingv1.GitHub,
			Frequency: &metav1.Duration{Duration: time.Minute * 5},
		},
	}
	for _, opt := range opts {
		opt(repo)
	}

	return repo
}

func newFakeClient(scheme *runtime.Scheme, objs ...runtime.Object) client.WithWatch {
	return fake.NewClientBuilder().
		WithScheme(scheme).
		WithRuntimeObjects(objs...).
		WithStatusSubresource(&pollingv1.PolledRepository{}).Build()
}

type mockDispatcher struct {
	dispatched []dispatch
}

func (m *mockDispatcher) Dispatch(ctx context.Context, repo pollingv1.PolledRepository, commit map[string]any) error {
	m.dispatched = append(m.dispatched, dispatch{Endpoint: repo.Spec.Endpoint, Commit: commit})
	return nil
}

type dispatch struct {
	Endpoint string
	Commit   map[string]any
}
