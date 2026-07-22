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
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	pollingv1 "github.com/gitops-tools/gitpoller-controller/api/v1alpha1"
	"github.com/gitops-tools/gitpoller-controller/pkg/git"
	"github.com/gitops-tools/gitpoller-controller/pkg/secrets"
)

// EventDispatcher implementations publish the commit to the endpoint in the
// PolledRepository.
type EventDispatcher interface {
	Dispatch(ctx context.Context, repo pollingv1.PolledRepository, commit map[string]any) error
}

type pollerFactoryFunc func(cl *http.Client, repo *pollingv1.PolledRepository, endpoint, authCredential string, sshConnections *git.SSHConnectionPool) (git.CommitPoller, error)

// PolledRepositoryReconciler reconciles a PolledRepository object
type PolledRepositoryReconciler struct {
	client.Client
	Log            logr.Logger
	Scheme         *runtime.Scheme
	HTTPClient     *http.Client
	SSHConnections *git.SSHConnectionPool
	PollerFactory  pollerFactoryFunc
	EventDispatcher
	secrets.SecretGetter
}

// +kubebuilder:rbac:groups=polling.gitops.tools,resources=polledrepositories,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=polling.gitops.tools,resources=polledrepositories/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=polling.gitops.tools,resources=polledrepositories/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch

// Reconcile is part of the main Kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
func (r *PolledRepositoryReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {

	reqLogger := logr.FromContextOrDiscard(ctx)
	reqLogger.Info("reconciling PolledRepository")

	repo := pollingv1.PolledRepository{}
	err := r.Client.Get(ctx, req.NamespacedName, &repo)
	if err != nil {
		if errors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("failed to load repository %s: %w", req, err)
	}

	repoName, endpoint, err := repoFromURL(repo.Spec.URL)
	if err != nil {
		reqLogger.Error(err, "Parsing the repo from the URL failed", "repoURL", repo.Spec.URL)
		return ctrl.Result{}, err
	}
	repo.Status.PollStatus.Ref = repo.Spec.Ref

	authCredential, err := r.authCredentialForRepo(ctx, req.Namespace, repo)
	if err != nil {
		// TODO: Patch this!
		repo.Status.LastError = err.Error()
		reqLogger.Error(err, "getting the authentication credential failed")
		if err := r.Client.Status().Update(ctx, &repo); err != nil {
			reqLogger.Error(err, "unable to update Repository status")
		}
		// TODO: improve the error
		return ctrl.Result{}, err
	}

	poller, err := r.PollerFactory(r.HTTPClient, &repo, endpoint, authCredential, r.SSHConnections)
	if err != nil {
		repo.Status.LastError = err.Error()
		reqLogger.Error(err, "creating repository poller failed")
		if err := r.Client.Status().Update(ctx, &repo); err != nil {
			reqLogger.Error(err, "unable to update Repository status")
		}
		return ctrl.Result{}, err
	}

	newStatus, commit, err := poller.Poll(ctx, repoName, repo.Status.PollStatus)
	if err != nil {
		// TODO: Patch this!
		repo.Status.LastError = err.Error()
		reqLogger.Error(err, "repository poll failed")
		if err := r.Client.Status().Update(ctx, &repo); err != nil {
			reqLogger.Error(err, "unable to update Repository status")
		}
		// TODO: improve the error
		return ctrl.Result{}, err
	}

	reqLogger.Info("polled", "status", newStatus)

	hadLastError := repo.Status.LastError != ""
	repo.Status.LastError = ""
	changed := !newStatus.Equal(repo.Status.PollStatus)
	if !changed {
		if hadLastError {
			if err := r.Client.Status().Update(ctx, &repo); err != nil {
				reqLogger.Error(err, "unable to clear Repository status error")
				return ctrl.Result{}, fmt.Errorf("failed to clear status error after successful poll: %w", err)
			}
		}
		reqLogger.Info("poll status unchanged, requeueing next check", "frequency", repo.Spec.Frequency)
		return ctrl.Result{RequeueAfter: repo.Spec.Frequency.Duration}, nil
	}

	reqLogger.Info("poll status changed", "status", newStatus)
	repo.Status.PollStatus = newStatus
	if err := r.Client.Status().Update(ctx, &repo); err != nil {
		reqLogger.Error(err, "unable to update Repository status")
		return ctrl.Result{}, fmt.Errorf("failed to update status after change detected: %w", err)
	}

	if err := r.EventDispatcher.Dispatch(ctx, repo, commit); err != nil {
		reqLogger.Error(err, "failed to dispatch commit")
		return ctrl.Result{}, fmt.Errorf("failed to send notification to %q: %w", repo.Spec.Endpoint, err)
	}

	reqLogger.Info("requeueing next check", "frequency", repo.Spec.Frequency.Duration)
	return ctrl.Result{RequeueAfter: repo.Spec.Frequency.Duration}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *PolledRepositoryReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&pollingv1.PolledRepository{}).
		WithEventFilter(predicate.GenerationChangedPredicate{}).
		Complete(r)
}

func (r *PolledRepositoryReconciler) authCredentialForRepo(ctx context.Context, namespace string, repo pollingv1.PolledRepository) (string, error) {
	if repo.Spec.Auth == nil {
		return "", nil
	}
	key := "token"
	if repo.Spec.Type == pollingv1.SSH {
		key = "ssh-privatekey"
	}
	if repo.Spec.Auth.Key != "" {
		key = repo.Spec.Auth.Key
	}
	authCredential, err := r.SecretGetter.SecretToken(ctx, types.NamespacedName{Name: repo.Spec.Auth.SecretRef.Name, Namespace: namespace}, key)
	if err != nil {
		return "", err
	}

	return authCredential, nil
}

func repoFromURL(s string) (string, string, error) {
	parsed, err := url.Parse(s)
	if err != nil {
		return "", "", fmt.Errorf("failed to parse repo from URL %s: %s", s, err)
	}
	host := parsed.Host
	if parsed.Scheme == "https" && strings.HasSuffix(host, "github.com") {
		host = "api." + host
	}

	endpointURL := &url.URL{Scheme: parsed.Scheme, Host: host}
	if parsed.Scheme == "ssh" {
		endpointURL.User = parsed.User
	}
	endpoint := endpointURL.String()

	repo := strings.TrimPrefix(parsed.Path, "/")
	if parsed.Scheme != "ssh" {
		repo = strings.TrimSuffix(repo, ".git")
	}
	return repo, endpoint, nil
}

// MakeCommitPoller creates the correct poller from the repository with
// authentication.
// TODO: allow custom TLS
func MakeCommitPoller(cl *http.Client, repo *pollingv1.PolledRepository, endpoint, authCredential string, sshConnections *git.SSHConnectionPool) (git.CommitPoller, error) {
	switch repo.Spec.Type {
	case pollingv1.GitHub:
		options := make([]git.GitHubPollerOption, 0, 2)
		if repo.Spec.GitHub != nil {
			if repo.Spec.GitHub.Type != "" {
				switch repo.Spec.GitHub.Type {
				case pollingv1.GitHubAPIV3, pollingv1.GitHubAPIV4:
					options = append(options, git.WithGitHubAPIType(repo.Spec.GitHub.Type))
				default:
					return nil, fmt.Errorf("unsupported GitHub API type %q", repo.Spec.GitHub.Type)
				}
			}
			if repo.Spec.GitHub.OmitChitauriPreviewHeader {
				options = append(options, git.WithoutChitauriPreviewHeader())
			}
		}
		return git.NewGitHubPoller(cl, endpoint, authCredential, options...), nil
	case pollingv1.GitLab:
		return git.NewGitLabPoller(cl, endpoint, authCredential), nil
	case pollingv1.SSH:
		if repo.Spec.SSH == nil {
			return nil, fmt.Errorf("spec.ssh is required for SSH repositories")
		}
		return git.NewSSHPoller(sshConnections, endpoint, authCredential, repo.Spec.SSH.HostKey)
	}
	return nil, fmt.Errorf("unsupported repository type %q", repo.Spec.Type)
}
