/*
Copyright 2026.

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
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	pollingv1alpha1 "github.com/gitops-tools/gitpoller-controller/api/v1alpha1"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/protocol/packp"
	cryptossh "golang.org/x/crypto/ssh"
)

const (
	sshTestSHA       = "24317a55785cd98d6c9bf50a5204bc6be17e7316"
	sshTestTagSHA    = "7638417db6d59f3c431d3e1f261cc637155684cd"
	sshTestPeeledSHA = "ed899a2f4b50b4370feeea94676502b42383c746"
)

func TestSSHPollerPoll(t *testing.T) {
	tests := []struct {
		name        string
		requested   string
		previousSHA string
		refs        []*plumbing.Reference
		wantSHA     string
		wantRef     string
		wantCommit  bool
		wantErr     string
	}{
		{
			name:       "branch changed",
			requested:  "main",
			refs:       []*plumbing.Reference{hashReference("refs/heads/main", sshTestSHA)},
			wantSHA:    sshTestSHA,
			wantRef:    "refs/heads/main",
			wantCommit: true,
		},
		{
			name:        "branch unchanged",
			requested:   "main",
			previousSHA: sshTestSHA,
			refs:        []*plumbing.Reference{hashReference("refs/heads/main", sshTestSHA)},
			wantSHA:     sshTestSHA,
		},
		{
			name:      "annotated tag resolves peeled commit",
			requested: "v1.0.0",
			refs: []*plumbing.Reference{
				hashReference("refs/tags/v1.0.0", sshTestTagSHA),
				hashReference("refs/tags/v1.0.0^{}", sshTestPeeledSHA),
			},
			wantSHA:    sshTestPeeledSHA,
			wantRef:    "refs/tags/v1.0.0",
			wantCommit: true,
		},
		{
			name:      "branch wins over same-named tag",
			requested: "release",
			refs: []*plumbing.Reference{
				hashReference("refs/tags/release", sshTestTagSHA),
				hashReference("refs/heads/release", sshTestSHA),
			},
			wantSHA:    sshTestSHA,
			wantRef:    "refs/heads/release",
			wantCommit: true,
		},
		{
			name:      "symbolic HEAD",
			requested: "HEAD",
			refs: []*plumbing.Reference{
				plumbing.NewSymbolicReference(plumbing.HEAD, plumbing.NewBranchReferenceName("main")),
				hashReference("refs/heads/main", sshTestSHA),
			},
			wantSHA:    sshTestSHA,
			wantRef:    "HEAD",
			wantCommit: true,
		},
		{
			name:      "missing reference",
			requested: "missing",
			refs:      []*plumbing.Reference{hashReference("refs/heads/main", sshTestSHA)},
			wantErr:   `Git reference "missing" not found`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			poller := &SSHPoller{
				endpoint: "ssh://git@example.com",
				pollReferences: func(_ context.Context, repo string) ([]*plumbing.Reference, error) {
					if repo != "owner/repository.git" {
						t.Fatalf("Poll() repo = %q", repo)
					}
					return tt.refs, nil
				},
			}

			status, commit, err := poller.Poll(context.Background(), "owner/repository.git", pollingv1alpha1.PollStatus{
				Ref: tt.requested,
				SHA: tt.previousSHA,
			})
			if tt.wantErr != "" {
				if err == nil || err.Error() != tt.wantErr {
					t.Fatalf("Poll() error = %v, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if status.Ref != tt.requested || status.SHA != tt.wantSHA || status.ETag != "" {
				t.Fatalf("Poll() status = %#v", status)
			}
			if !tt.wantCommit {
				if commit != nil {
					t.Fatalf("Poll() commit = %#v, want nil", commit)
				}
				return
			}
			if commit["sha"] != tt.wantSHA || commit["ref"] != tt.wantRef {
				t.Fatalf("Poll() commit = %#v", commit)
			}
		})
	}
}

func TestSSHPollerReturnsListError(t *testing.T) {
	poller := &SSHPoller{
		endpoint: "ssh://git@example.com",
		pollReferences: func(context.Context, string) ([]*plumbing.Reference, error) {
			return nil, errors.New("connection failed")
		},
	}

	_, _, err := poller.Poll(context.Background(), "owner/repository.git", pollingv1alpha1.PollStatus{Ref: "main"})
	if err == nil || err.Error() != "listing remote Git references: connection failed" {
		t.Fatalf("Poll() error = %v", err)
	}
}

func TestNewSSHConnectionSpec(t *testing.T) {
	privateKey, hostKey, parsedHostKey := makeSSHTestKeys(t)
	spec, err := newSSHConnectionSpec("ssh://git@example.com:2222", privateKey, hostKey)
	if err != nil {
		t.Fatal(err)
	}
	if spec.address != "example.com:2222" {
		t.Fatalf("address = %q", spec.address)
	}
	if spec.config.User != "git" {
		t.Fatalf("user = %q", spec.config.User)
	}
	if err := spec.config.HostKeyCallback("example.com:2222", nil, parsedHostKey); err != nil {
		t.Fatalf("pinned host key rejected: %v", err)
	}

	_, _, anotherHostKey := makeSSHTestKeys(t)
	if err := spec.config.HostKeyCallback("example.com:2222", nil, anotherHostKey); err == nil {
		t.Fatal("different host key was accepted")
	}
}

func TestNewSSHConnectionSpecValidation(t *testing.T) {
	privateKey, hostKey, _ := makeSSHTestKeys(t)
	tests := []struct {
		name       string
		endpoint   string
		privateKey string
		hostKey    string
		wantErr    string
	}{
		{name: "wrong scheme", endpoint: "https://git@example.com", privateKey: privateKey, hostKey: hostKey, wantErr: "SSH endpoint must use the ssh scheme"},
		{name: "missing host", endpoint: "ssh://git@", privateKey: privateKey, hostKey: hostKey, wantErr: "SSH endpoint must include a host"},
		{name: "missing user", endpoint: "ssh://example.com", privateKey: privateKey, hostKey: hostKey, wantErr: "SSH endpoint must include a user"},
		{name: "password in URL", endpoint: "ssh://git:password@example.com", privateKey: privateKey, hostKey: hostKey, wantErr: "SSH endpoint must not include a password"},
		{name: "missing private key", endpoint: "ssh://git@example.com", hostKey: hostKey, wantErr: "SSH private key is required"},
		{name: "bad private key", endpoint: "ssh://git@example.com", privateKey: "bad", hostKey: hostKey, wantErr: "parsing SSH private key:"},
		{name: "missing host key", endpoint: "ssh://git@example.com", privateKey: privateKey, wantErr: "SSH host key is required"},
		{name: "bad host key", endpoint: "ssh://git@example.com", privateKey: privateKey, hostKey: "bad", wantErr: "parsing SSH host key:"},
		{name: "bad port", endpoint: "ssh://git@example.com:70000", privateKey: privateKey, hostKey: hostKey, wantErr: `SSH endpoint has invalid port "70000"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := newSSHConnectionSpec(tt.endpoint, tt.privateKey, tt.hostKey)
			if err == nil || !strings.HasPrefix(err.Error(), tt.wantErr) {
				t.Fatalf("newSSHConnectionSpec() error = %v, want prefix %q", err, tt.wantErr)
			}
		})
	}
}

func TestSSHConnectionPoolReusesAndReconnects(t *testing.T) {
	privateKey, hostKey, _ := makeSSHTestKeys(t)
	spec, err := newSSHConnectionSpec("ssh://git@example.com", privateKey, hostKey)
	if err != nil {
		t.Fatal(err)
	}

	first := &fakeSSHClient{}
	second := &fakeSSHClient{}
	clients := []sshClient{first, second}
	dialCount := 0
	pool := NewSSHConnectionPool()
	pool.dial = func(context.Context, string, *cryptossh.ClientConfig) (sshClient, error) {
		client := clients[dialCount]
		dialCount++
		return client, nil
	}
	pool.listWithClient = func(_ context.Context, client sshClient, repo string) ([]*plumbing.Reference, bool, error) {
		if client == first {
			return nil, true, net.ErrClosed
		}
		return []*plumbing.Reference{hashReference("refs/heads/main", sshTestSHA)}, false, nil
	}

	for _, repo := range []string{"owner/first.git", "owner/second.git"} {
		refs, err := pool.listReferences(context.Background(), spec, repo)
		if err != nil {
			t.Fatal(err)
		}
		if len(refs) != 1 {
			t.Fatalf("listReferences(%q) returned %d refs", repo, len(refs))
		}
	}
	if dialCount != 2 {
		t.Fatalf("dial count = %d, want 2", dialCount)
	}
	if first.closeCalls != 1 {
		t.Fatalf("failed client close count = %d, want 1", first.closeCalls)
	}
	if second.closeCalls != 0 {
		t.Fatalf("shared client closed before pool shutdown")
	}
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	if second.closeCalls != 1 {
		t.Fatalf("shared client close count = %d, want 1", second.closeCalls)
	}
}

func TestSSHConnectionPoolRetriesInitialDial(t *testing.T) {
	privateKey, hostKey, _ := makeSSHTestKeys(t)
	spec, err := newSSHConnectionSpec("ssh://git@example.com", privateKey, hostKey)
	if err != nil {
		t.Fatal(err)
	}

	dialCount := 0
	pool := NewSSHConnectionPool()
	pool.dial = func(context.Context, string, *cryptossh.ClientConfig) (sshClient, error) {
		dialCount++
		if dialCount == 1 {
			return nil, errors.New("temporary dial failure")
		}
		return &fakeSSHClient{}, nil
	}
	pool.listWithClient = func(context.Context, sshClient, string) ([]*plumbing.Reference, bool, error) {
		return []*plumbing.Reference{hashReference("refs/heads/main", sshTestSHA)}, false, nil
	}

	if _, err := pool.listReferences(context.Background(), spec, "owner/repository.git"); err != nil {
		t.Fatal(err)
	}
	if dialCount != 2 {
		t.Fatalf("dial count = %d, want 2", dialCount)
	}
}

func TestSSHConnectionPoolSharesConnectionConcurrently(t *testing.T) {
	privateKey, hostKey, _ := makeSSHTestKeys(t)
	spec, err := newSSHConnectionSpec("ssh://git@example.com", privateKey, hostKey)
	if err != nil {
		t.Fatal(err)
	}

	var dialCount atomic.Int32
	pool := NewSSHConnectionPool()
	pool.dial = func(context.Context, string, *cryptossh.ClientConfig) (sshClient, error) {
		dialCount.Add(1)
		return &fakeSSHClient{}, nil
	}
	pool.listWithClient = func(context.Context, sshClient, string) ([]*plumbing.Reference, bool, error) {
		return []*plumbing.Reference{hashReference("refs/heads/main", sshTestSHA)}, false, nil
	}

	var wait sync.WaitGroup
	errorsSeen := make(chan error, 8)
	for i := 0; i < cap(errorsSeen); i++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			_, err := pool.listReferences(context.Background(), spec, "owner/repository.git")
			errorsSeen <- err
		}()
	}
	wait.Wait()
	close(errorsSeen)
	for err := range errorsSeen {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := dialCount.Load(); got != 1 {
		t.Fatalf("dial count = %d, want 1", got)
	}
}

func TestListReferencesWithClient(t *testing.T) {
	advertised := packp.NewAdvRefs()
	advertised.References["refs/heads/main"] = plumbing.NewHash(sshTestSHA)
	advertised.References["refs/tags/v1.0.0"] = plumbing.NewHash(sshTestTagSHA)
	advertised.Peeled["refs/tags/v1.0.0"] = plumbing.NewHash(sshTestPeeledSHA)
	var encoded bytes.Buffer
	if err := advertised.Encode(&encoded); err != nil {
		t.Fatal(err)
	}

	session := &fakeSSHSession{stdout: bytes.NewReader(encoded.Bytes()), stderr: strings.NewReader("")}
	client := &fakeSSHClient{session: session}
	refs, reconnect, err := listReferencesWithClient(context.Background(), client, "owner/repository.git")
	if err != nil {
		t.Fatal(err)
	}
	if reconnect {
		t.Fatal("successful request asked for a reconnect")
	}
	if len(refs) != 3 {
		t.Fatalf("reference count = %d, want 3", len(refs))
	}
	if session.command != "git-upload-pack 'owner/repository.git'" {
		t.Fatalf("command = %q", session.command)
	}
}

func TestListReferencesWithClientRequestsReconnectForClosedConnection(t *testing.T) {
	session := &fakeSSHSession{stdout: strings.NewReader(""), stderr: strings.NewReader("")}
	client := &fakeSSHClient{session: session}
	_, reconnect, err := listReferencesWithClient(context.Background(), client, "owner/repository.git")
	if !errors.Is(err, packp.ErrEmptyInput) {
		t.Fatalf("error = %v, want %v", err, packp.ErrEmptyInput)
	}
	if !reconnect {
		t.Fatal("closed connection did not request a reconnect")
	}
}

func TestListReferencesWithClientDoesNotReconnectForServerError(t *testing.T) {
	session := &fakeSSHSession{
		stdout: strings.NewReader(""),
		stderr: strings.NewReader("repository not found"),
	}
	client := &fakeSSHClient{session: session}
	_, reconnect, err := listReferencesWithClient(context.Background(), client, "owner/missing.git")
	if err == nil || !strings.Contains(err.Error(), "Git server: repository not found") {
		t.Fatalf("error = %v", err)
	}
	if reconnect {
		t.Fatal("server error requested a reconnect")
	}
}

func TestQuoteSSHPath(t *testing.T) {
	got := quoteSSHPath("owner/repo'!name.git")
	want := `'owner/repo'\'''\!'name.git'`
	if got != want {
		t.Fatalf("quoteSSHPath() = %q, want %q", got, want)
	}
}

func TestMakeSSHURL(t *testing.T) {
	got, err := makeSSHURL("ssh://git@example.com:2222", "owner/repository.git")
	if err != nil {
		t.Fatal(err)
	}
	if got != "ssh://git@example.com:2222/owner/repository.git" {
		t.Fatalf("makeSSHURL() = %q", got)
	}
}

func hashReference(name, hash string) *plumbing.Reference {
	return plumbing.NewHashReference(plumbing.ReferenceName(name), plumbing.NewHash(hash))
}

func makeSSHTestKeys(t *testing.T) (string, string, cryptossh.PublicKey) {
	t.Helper()
	_, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	encodedPrivateKey, err := x509.MarshalPKCS8PrivateKey(privateKey)
	if err != nil {
		t.Fatal(err)
	}
	privatePEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: encodedPrivateKey})

	hostPublicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	parsedHostKey, err := cryptossh.NewPublicKey(hostPublicKey)
	if err != nil {
		t.Fatal(err)
	}
	hostKey := strings.TrimSpace(string(cryptossh.MarshalAuthorizedKey(parsedHostKey)))
	return string(privatePEM), hostKey, parsedHostKey
}

type fakeSSHClient struct {
	session    sshSession
	newSession error
	closeCalls int
}

func (c *fakeSSHClient) NewSession() (sshSession, error) {
	if c.newSession != nil {
		return nil, c.newSession
	}
	if c.session == nil {
		return nil, errors.New("no fake SSH session configured")
	}
	return c.session, nil
}

func (c *fakeSSHClient) Close() error {
	c.closeCalls++
	return nil
}

type fakeSSHSession struct {
	stdin   testWriteCloser
	stdout  io.Reader
	stderr  io.Reader
	command string
}

func (s *fakeSSHSession) StdinPipe() (io.WriteCloser, error) {
	return &s.stdin, nil
}

func (s *fakeSSHSession) StdoutPipe() (io.Reader, error) {
	return s.stdout, nil
}

func (s *fakeSSHSession) StderrPipe() (io.Reader, error) {
	return s.stderr, nil
}

func (s *fakeSSHSession) Start(command string) error {
	s.command = command
	return nil
}

func (s *fakeSSHSession) Close() error {
	return nil
}

type testWriteCloser struct {
	bytes.Buffer
}

func (w *testWriteCloser) Close() error {
	return nil
}
