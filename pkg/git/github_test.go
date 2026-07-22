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
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	pollingv1alpha1 "github.com/gitops-tools/gitpoller-controller/api/v1alpha1"
	"github.com/gitops-tools/gitpoller-controller/test/utils"
)

const (
	testToken string = "test12345"
	testEtag  string = `W/"878f43039ad0553d0d3122d8bc171b01"`
)

var _ CommitPoller = (*GitHubPoller)(nil)

func TestNewGitHubPoller(t *testing.T) {
	newTests := []struct {
		endpoint     string
		wantEndpoint string
		opts         []GitHubPollerOption
		wantAPIType  pollingv1alpha1.GitHubAPIType
	}{
		{
			endpoint:     "https://gh.example.com",
			wantEndpoint: "https://gh.example.com",
			wantAPIType:  pollingv1alpha1.GitHubAPIV3,
		},
		{
			endpoint:     "https://gh.example.com",
			wantEndpoint: "https://gh.example.com",
			opts:         []GitHubPollerOption{WithGitHubAPIType(pollingv1alpha1.GitHubAPIV4)},
			wantAPIType:  pollingv1alpha1.GitHubAPIV4,
		},
	}

	for _, tt := range newTests {
		c := NewGitHubPoller(http.DefaultClient, tt.endpoint, "testToken", tt.opts...)
		if c.endpoint != tt.wantEndpoint {
			t.Errorf("%#v got %#v, want %#v", tt.endpoint, c.endpoint, tt.wantEndpoint)
		}
		if c.apiType != tt.wantAPIType {
			t.Errorf("API type got %q, want %q", c.apiType, tt.wantAPIType)
		}
	}
}

func TestGitHubWithUnknownETag(t *testing.T) {
	as := utils.MakeGitHubAPIServer(t, testToken, "/api/v3/repos/testing/repo/commits/master", testEtag, mustReadFile(t, "testdata/github_commit.json"))
	t.Cleanup(as.Close)
	g := NewGitHubPoller(as.Client(), as.URL, testToken)
	g.endpoint = as.URL

	polled, body, err := g.Poll(context.TODO(), "testing/repo", pollingv1alpha1.PollStatus{Ref: "master"})
	if err != nil {
		t.Fatal(err)
	}

	if polled.ETag != testEtag {
		t.Errorf("Poll() ETag got %s, want %s", polled.ETag, testEtag)
	}
	if polled.SHA != "7638417db6d59f3c431d3e1f261cc637155684cd" {
		t.Errorf("Poll() SHA got %s, want %s", polled.SHA, "7638417db6d59f3c431d3e1f261cc637155684cd")
	}
	if m := body["message"]; m != "added readme, because im a good github citizen" {
		t.Fatalf("body doesn't match:\n%s", m)
	}
}

func TestGitHubWithKnownTag(t *testing.T) {
	as := utils.MakeGitHubAPIServer(t, testToken, "/api/v3/repos/testing/repo/commits/master", testEtag, nil)
	t.Cleanup(as.Close)
	g := NewGitHubPoller(as.Client(), as.URL, testToken)
	g.endpoint = as.URL

	polled, body, err := g.Poll(context.TODO(), "testing/repo", pollingv1alpha1.PollStatus{Ref: "master", ETag: testEtag})
	if err != nil {
		t.Fatal(err)
	}

	if polled.ETag != testEtag {
		t.Fatalf("Poll() got %s, want %s", polled.ETag, testEtag)
	}
	if body != nil {
		t.Fatalf("for unknown tag, got %#v, want nil", body)
	}
}

func TestGitHubWithNotFoundResponse(t *testing.T) {
	as := utils.MakeGitHubAPIServer(t, testToken, "/api/v3/repos/testing/repo/commits/master", testEtag, nil)
	t.Cleanup(as.Close)
	g := NewGitHubPoller(as.Client(), as.URL, testToken)
	g.endpoint = as.URL

	_, _, err := g.Poll(context.TODO(), "testing/testing", pollingv1alpha1.PollStatus{Ref: "master", ETag: testEtag})
	if err.Error() != "server error: 404" {
		t.Fatal(err)
	}
}

// It's impossible to distinguish between unknown repo, and bad auth token, both
// respond with a 404.
func TestGitHubWithBadAuthentication(t *testing.T) {
	as := utils.MakeGitHubAPIServer(t, testToken, "/api/v3/repos/testing/repo/commits/master", testEtag, nil)
	t.Cleanup(as.Close)
	g := NewGitHubPoller(as.Client(), as.URL, "anotherToken")
	g.endpoint = as.URL

	_, _, err := g.Poll(context.TODO(), "testing/repo", pollingv1alpha1.PollStatus{Ref: "master", ETag: testEtag})
	if err.Error() != "server error: 404" {
		t.Fatal(err)
	}
}

// With no auth-token, no auth header should be sent.
func TestGitHubWithNoAuthentication(t *testing.T) {
	as := utils.MakeGitHubAPIServer(t, "", "/api/v3/repos/testing/repo/commits/master", testEtag, nil)
	t.Cleanup(as.Close)
	g := NewGitHubPoller(as.Client(), as.URL, "")
	g.endpoint = as.URL

	_, _, err := g.Poll(context.TODO(), "testing/repo", pollingv1alpha1.PollStatus{Ref: "master", ETag: testEtag})
	if err != nil {
		t.Fatal(err)
	}
}

func TestGitHubWithoutChitauriPreviewHeader(t *testing.T) {
	receivedAccept := make(chan string, 1)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedAccept <- r.Header.Get("Accept")
		w.Header().Set("ETag", testEtag)
		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write(mustReadFile(t, "testdata/github_commit.json")); err != nil {
			t.Errorf("writing response: %v", err)
		}
	}))
	t.Cleanup(server.Close)

	poller := NewGitHubPoller(server.Client(), server.URL, "", WithoutChitauriPreviewHeader())
	if _, _, err := poller.Poll(context.Background(), "testing/repo", pollingv1alpha1.PollStatus{Ref: "master"}); err != nil {
		t.Fatal(err)
	}
	if accept := <-receivedAccept; accept != "" {
		t.Fatalf("Accept header = %q, want empty", accept)
	}
}

func TestGitHubV4(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("method = %s, want POST", r.Method)
		}
		if r.URL.Path != "/api/graphql" {
			t.Errorf("path = %q, want %q", r.URL.Path, "/api/graphql")
		}
		if auth := r.Header.Get("Authorization"); auth != "Bearer "+testToken {
			t.Errorf("Authorization = %q, want Bearer token", auth)
		}
		if contentType := r.Header.Get("Content-Type"); contentType != "application/json" {
			t.Errorf("Content-Type = %q, want application/json", contentType)
		}
		if accept := r.Header.Get("Accept"); accept != "application/json" {
			t.Errorf("Accept = %q, want application/json", accept)
		}
		if etag := r.Header.Get("If-None-Match"); etag != "" {
			t.Errorf("If-None-Match = %q, want empty for GraphQL", etag)
		}

		var request struct {
			Query     string            `json:"query"`
			Variables map[string]string `json:"variables"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decoding GraphQL request: %v", err)
		}
		if !strings.Contains(request.Query, "fragment CommitFields on Commit") {
			t.Errorf("query does not request CommitFields: %q", request.Query)
		}
		wantVariables := map[string]string{
			"owner":      "testing",
			"name":       "repo",
			"expression": "master^{commit}",
		}
		for key, want := range wantVariables {
			if got := request.Variables[key]; got != want {
				t.Errorf("variable %s = %q, want %q", key, got, want)
			}
		}

		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", testEtag)
		if _, err := w.Write(mustReadFile(t, "testdata/github_graphql_commit.json")); err != nil {
			t.Errorf("writing response: %v", err)
		}
	}))
	t.Cleanup(server.Close)

	poller := NewGitHubPoller(
		server.Client(),
		server.URL,
		testToken,
		WithGitHubAPIType(pollingv1alpha1.GitHubAPIV4),
	)
	status, commit, err := poller.Poll(context.Background(), "testing/repo", pollingv1alpha1.PollStatus{
		Ref:  "master",
		ETag: testEtag,
	})
	if err != nil {
		t.Fatal(err)
	}
	if status.SHA != "7638417db6d59f3c431d3e1f261cc637155684cd" {
		t.Errorf("SHA = %q, want fixture SHA", status.SHA)
	}
	if status.ETag != "" {
		t.Errorf("ETag = %q, want empty", status.ETag)
	}
	if _, ok := commit["data"]; !ok {
		t.Errorf("commit does not contain raw GraphQL data: %#v", commit)
	}
}

func TestMakeGitHubURL(t *testing.T) {
	tests := []struct {
		name     string
		endpoint string
		apiType  pollingv1alpha1.GitHubAPIType
		want     string
	}{
		{
			name:     "GitHub.com v3",
			endpoint: "https://api.github.com",
			apiType:  pollingv1alpha1.GitHubAPIV3,
			want:     "https://api.github.com/repos/owner/repo/commits/main",
		},
		{
			name:     "GitHub Enterprise v3",
			endpoint: "https://github.example.com",
			apiType:  pollingv1alpha1.GitHubAPIV3,
			want:     "https://github.example.com/api/v3/repos/owner/repo/commits/main",
		},
		{
			name:     "GitHub.com v4",
			endpoint: "https://api.github.com",
			apiType:  pollingv1alpha1.GitHubAPIV4,
			want:     "https://api.github.com/graphql",
		},
		{
			name:     "GitHub Enterprise v4",
			endpoint: "https://github.example.com",
			apiType:  pollingv1alpha1.GitHubAPIV4,
			want:     "https://github.example.com/api/graphql",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := makeGitHubURL(tt.endpoint, "owner/repo", "main", tt.apiType)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("makeGitHubURL() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestParseGitHubCommit(t *testing.T) {
	tests := []struct {
		name    string
		fixture string
		apiType pollingv1alpha1.GitHubAPIType
		wantSHA string
	}{
		{
			name:    "v3",
			fixture: "testdata/github_commit.json",
			apiType: pollingv1alpha1.GitHubAPIV3,
			wantSHA: "7638417db6d59f3c431d3e1f261cc637155684cd",
		},
		{
			name:    "v4",
			fixture: "testdata/github_graphql_commit.json",
			apiType: pollingv1alpha1.GitHubAPIV4,
			wantSHA: "7638417db6d59f3c431d3e1f261cc637155684cd",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			commit, sha, err := parseGitHubCommit(mustReadFile(t, tt.fixture), tt.apiType)
			if err != nil {
				t.Fatal(err)
			}
			if sha != tt.wantSHA {
				t.Errorf("SHA = %q, want %q", sha, tt.wantSHA)
			}
			if commit == nil {
				t.Fatal("commit is nil")
			}
		})
	}
}

func TestParseGitHubV4Error(t *testing.T) {
	body := []byte(`{"data":{"repository":null},"errors":[{"message":"Could not resolve to a Repository"}]}`)
	_, _, err := parseGitHubCommit(body, pollingv1alpha1.GitHubAPIV4)
	if err == nil || !strings.Contains(err.Error(), "Could not resolve to a Repository") {
		t.Fatalf("error = %v, want GraphQL error", err)
	}
}

func TestParseGitHubResponseWithoutCommitID(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		apiType pollingv1alpha1.GitHubAPIType
	}{
		{name: "v3", body: `{}`, apiType: pollingv1alpha1.GitHubAPIV3},
		{name: "v4", body: `{"data":{"repository":{"object":null}}}`, apiType: pollingv1alpha1.GitHubAPIV4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := parseGitHubCommit([]byte(tt.body), tt.apiType)
			if err == nil {
				t.Fatal("expected missing commit ID error")
			}
		})
	}
}

func mustReadFile(t *testing.T, filename string) []byte {
	t.Helper()
	d, err := os.ReadFile(filename)
	if err != nil {
		t.Fatal(err)
	}

	return d
}
