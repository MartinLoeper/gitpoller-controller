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
package git

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"

	pollingv1alpha1 "github.com/gitops-tools/gitpoller-controller/api/v1alpha1"
	"github.com/go-logr/logr"
)

// TODO: add logging - especially of the response body.

type GitHubPoller struct {
	client                    *http.Client
	endpoint                  string
	authToken                 string
	apiType                   pollingv1alpha1.GitHubAPIType
	omitChitauriPreviewHeader bool
}

const (
	githubJSON         = "application/vnd.github+json"
	chitauriPreview    = "application/vnd.github.chitauri-preview+sha"
	githubGraphQLQuery = `query Commit($owner: String!, $name: String!, $expression: String!) {
  repository(owner: $owner, name: $name) {
    object(expression: $expression) {
      ...CommitFields
    }
  }
}

fragment CommitFields on Commit {
  oid
  abbreviatedOid
  authoredDate
  committedDate
  message
  messageHeadline
  messageBody
  url
  author {
    name
    email
    date
    user {
      login
    }
  }
  committer {
    name
    email
    date
    user {
      login
    }
  }
  parents(first: 100) {
    nodes {
      oid
      url
    }
  }
  tree {
    oid
  }
}`
)

// GitHubPollerOption configures a GitHubPoller.
type GitHubPollerOption func(*GitHubPoller)

// WithoutChitauriPreviewHeader configures the poller to omit GitHub's REST
// Accept header. The name is retained for API compatibility with the former
// Chitauri preview header option.
func WithoutChitauriPreviewHeader() GitHubPollerOption {
	return func(poller *GitHubPoller) {
		poller.omitChitauriPreviewHeader = true
	}
}

// WithGitHubAPIType configures the GitHub API generation used by the poller.
func WithGitHubAPIType(apiType pollingv1alpha1.GitHubAPIType) GitHubPollerOption {
	return func(poller *GitHubPoller) {
		poller.apiType = apiType
	}
}

// NewGitHubPoller creates and returns a new GitHub poller.
func NewGitHubPoller(c *http.Client, endpoint, authToken string, opts ...GitHubPollerOption) *GitHubPoller {
	poller := &GitHubPoller{
		client:    c,
		endpoint:  endpoint,
		authToken: authToken,
		apiType:   pollingv1alpha1.GitHubAPIV3,
	}
	for _, opt := range opts {
		opt(poller)
	}
	return poller
}

func (g GitHubPoller) Poll(ctx context.Context, repo string, pr pollingv1alpha1.PollStatus) (pollingv1alpha1.PollStatus, Commit, error) {
	logger := logr.FromContextOrDiscard(ctx).WithValues("endpoint", g.endpoint, "repo", repo)
	requestURL, err := makeGitHubURL(g.endpoint, repo, pr.Ref, g.apiType)
	if err != nil {
		logger.Error(err, "polling GitHub repo")
		return pollingv1alpha1.PollStatus{}, nil, fmt.Errorf("failed to make the request URL: %w", err)
	}
	logger.Info("polling GitHub repo", "url", requestURL)

	method := http.MethodGet
	var requestBody io.Reader
	if g.apiType == pollingv1alpha1.GitHubAPIV4 {
		method = http.MethodPost
		body, err := makeGitHubGraphQLBody(repo, pr.Ref)
		if err != nil {
			return pollingv1alpha1.PollStatus{}, nil, fmt.Errorf("failed to create request for GitHub: %w", err)
		}
		requestBody = bytes.NewReader(body)
	}

	req, err := http.NewRequestWithContext(ctx, method, requestURL, requestBody)
	if err != nil {
		return pollingv1alpha1.PollStatus{}, nil, fmt.Errorf("failed to create request for GitHub: %w", err)
	}

	if g.apiType == pollingv1alpha1.GitHubAPIV3 && pr.ETag != "" {
		req.Header.Add("If-None-Match", pr.ETag)
	}
	if g.apiType == pollingv1alpha1.GitHubAPIV3 && !g.omitChitauriPreviewHeader {
		req.Header.Add("Accept", githubJSON)
	}
	if g.apiType == pollingv1alpha1.GitHubAPIV4 {
		req.Header.Add("Accept", "application/json")
		req.Header.Add("Content-Type", "application/json")
	}
	if g.authToken != "" {
		authScheme := "token"
		if g.apiType == pollingv1alpha1.GitHubAPIV4 {
			authScheme = "Bearer"
		}
		req.Header.Add("Authorization", fmt.Sprintf("%s %s", authScheme, g.authToken))
	}
	resp, err := g.client.Do(req)
	if err != nil {
		logger.Error(err, "polling GitHub repo")
		return pollingv1alpha1.PollStatus{}, nil, fmt.Errorf("failed to get current commit: %v", err)
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			logger.Error(err, "closing request body from GitHub")
		}
	}()
	// TODO: Return an error type that we can identify as a NotFound, likely
	// this is either a security token issue, or an unknown repo.
	logger.Info("polled GitHub repo", "status", resp.StatusCode)
	if resp.StatusCode >= http.StatusBadRequest {
		return pollingv1alpha1.PollStatus{}, nil, fmt.Errorf("server error: %d", resp.StatusCode)
	}
	if resp.StatusCode == http.StatusNotModified {
		return pr, nil, nil
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return pollingv1alpha1.PollStatus{}, nil, fmt.Errorf("reading body from GitHub: %w", err)
	}
	commit, sha, err := parseGitHubCommit(body, g.apiType)
	if err != nil {
		logger.Error(err, "unmarshalling GitHub response")
		return pollingv1alpha1.PollStatus{}, nil, err
	}
	logger.Info("poll complete", "ref", pr.Ref, "sha", sha)
	etag := ""
	if g.apiType == pollingv1alpha1.GitHubAPIV3 {
		etag = resp.Header.Get("ETag")
	}
	return pollingv1alpha1.PollStatus{Ref: pr.Ref, SHA: sha, ETag: etag}, commit, nil
}

func makeGitHubURL(endpoint, repo, ref string, apiType pollingv1alpha1.GitHubAPIType) (string, error) {
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return "", err
	}
	if parsed.Scheme == "" || parsed.Host == "" {
		return "", fmt.Errorf("invalid GitHub endpoint %q", endpoint)
	}

	basePath := strings.TrimSuffix(parsed.Path, "/")
	switch apiType {
	case pollingv1alpha1.GitHubAPIV3:
		if parsed.Hostname() != "api.github.com" && !strings.HasSuffix(basePath, "/api/v3") {
			basePath = path.Join(basePath, "api", "v3")
		}
		parsed.Path = path.Join(basePath, "repos", repo, "commits", ref)
	case pollingv1alpha1.GitHubAPIV4:
		if parsed.Hostname() == "api.github.com" {
			if !strings.HasSuffix(basePath, "/graphql") {
				basePath = path.Join(basePath, "graphql")
			}
		} else if !strings.HasSuffix(basePath, "/api/graphql") {
			basePath = path.Join(basePath, "api", "graphql")
		}
		parsed.Path = basePath
	default:
		return "", fmt.Errorf("unsupported GitHub API type %q", apiType)
	}
	parsed.RawPath = ""

	return parsed.String(), nil
}

func makeGitHubGraphQLBody(repo, ref string) ([]byte, error) {
	owner, name, ok := strings.Cut(repo, "/")
	if !ok || owner == "" || name == "" || strings.Contains(name, "/") {
		return nil, fmt.Errorf("GitHub repository must have the form owner/name, got %q", repo)
	}
	if ref == "" {
		return nil, fmt.Errorf("GitHub ref must not be empty")
	}

	payload := struct {
		Query     string            `json:"query"`
		Variables map[string]string `json:"variables"`
	}{
		Query: githubGraphQLQuery,
		Variables: map[string]string{
			"owner":      owner,
			"name":       name,
			"expression": ref + "^{commit}",
		},
	}
	return json.Marshal(payload)
}

func parseGitHubCommit(body []byte, apiType pollingv1alpha1.GitHubAPIType) (Commit, string, error) {
	var commit Commit
	if err := json.Unmarshal(body, &commit); err != nil {
		return nil, "", fmt.Errorf("failed to decode response body: %w", err)
	}

	switch apiType {
	case pollingv1alpha1.GitHubAPIV3:
		sha, ok := commit["sha"].(string)
		if !ok || sha == "" {
			return nil, "", fmt.Errorf("failed to decode GitHub v3 response: missing string field sha")
		}
		return commit, sha, nil
	case pollingv1alpha1.GitHubAPIV4:
		var response struct {
			Data struct {
				Repository *struct {
					Object *struct {
						OID string `json:"oid"`
					} `json:"object"`
				} `json:"repository"`
			} `json:"data"`
			Errors []struct {
				Message string `json:"message"`
			} `json:"errors"`
		}
		if err := json.Unmarshal(body, &response); err != nil {
			return nil, "", fmt.Errorf("failed to decode response body: %w", err)
		}
		if len(response.Errors) > 0 {
			messages := make([]string, 0, len(response.Errors))
			for _, graphQLError := range response.Errors {
				messages = append(messages, graphQLError.Message)
			}
			return nil, "", fmt.Errorf("GitHub v4 response contained errors: %s", strings.Join(messages, "; "))
		}
		if response.Data.Repository == nil {
			return nil, "", fmt.Errorf("failed to decode GitHub v4 response: missing repository")
		}
		if response.Data.Repository.Object == nil || response.Data.Repository.Object.OID == "" {
			return nil, "", fmt.Errorf("failed to decode GitHub v4 response: missing commit oid")
		}
		return commit, response.Data.Repository.Object.OID, nil
	default:
		return nil, "", fmt.Errorf("unsupported GitHub API type %q", apiType)
	}
}
