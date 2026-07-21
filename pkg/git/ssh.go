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
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	pollingv1alpha1 "github.com/gitops-tools/gitpoller-controller/api/v1alpha1"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/protocol/packp"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/go-logr/logr"
	cryptossh "golang.org/x/crypto/ssh"
)

const defaultSSHDialTimeout = 10 * time.Second

var _ CommitPoller = (*SSHPoller)(nil)

type pollReferencesFunc func(context.Context, string) ([]*plumbing.Reference, error)

// SSHPoller polls Git references directly over SSH without cloning the
// repository or invoking a Git executable.
type SSHPoller struct {
	endpoint       string
	pollReferences pollReferencesFunc
}

// NewSSHPoller creates an SSH poller using a PEM-encoded private key and a
// pinned public host key. Pollers with matching endpoints and credentials
// share a multiplexed SSH connection through connections.
func NewSSHPoller(connections *SSHConnectionPool, endpoint, privateKey, hostKey string) (*SSHPoller, error) {
	if connections == nil {
		return nil, fmt.Errorf("SSH connection pool is required")
	}

	connection, err := newSSHConnectionSpec(endpoint, privateKey, hostKey)
	if err != nil {
		return nil, err
	}

	return &SSHPoller{
		endpoint: endpoint,
		pollReferences: func(ctx context.Context, repo string) ([]*plumbing.Reference, error) {
			return connections.listReferences(ctx, connection, repo)
		},
	}, nil
}

// Poll lists the remote references and resolves the requested branch or tag.
func (s SSHPoller) Poll(ctx context.Context, repo string, previous pollingv1alpha1.PollStatus) (pollingv1alpha1.PollStatus, Commit, error) {
	logger := logr.FromContextOrDiscard(ctx).WithValues("endpoint", s.endpoint, "repo", repo)
	remoteURL, err := makeSSHURL(s.endpoint, repo)
	if err != nil {
		return pollingv1alpha1.PollStatus{}, nil, fmt.Errorf("making SSH repository URL: %w", err)
	}

	logger.Info("polling Git repository over SSH", "url", remoteURL)
	refs, err := s.pollReferences(ctx, repo)
	if err != nil {
		logger.Error(err, "polling Git repository over SSH")
		return pollingv1alpha1.PollStatus{}, nil, fmt.Errorf("listing remote Git references: %w", err)
	}

	resolved, err := resolveReference(previous.Ref, refs)
	if err != nil {
		return pollingv1alpha1.PollStatus{}, nil, err
	}

	status := pollingv1alpha1.PollStatus{
		Ref: previous.Ref,
		SHA: resolved.hash.String(),
	}
	if status.Equal(previous) {
		return previous, nil, nil
	}

	logger.Info("poll complete", "ref", resolved.name, "sha", status.SHA)
	return status, Commit{
		"ref": resolved.name.String(),
		"sha": status.SHA,
	}, nil
}

// SSHConnectionPool shares authenticated SSH connections between pollers.
// A connection is reused only when the host, port, user, private key identity,
// and pinned host key all match.
type SSHConnectionPool struct {
	mu             sync.Mutex
	connections    map[sshConnectionKey]*sshConnection
	dial           sshDialFunc
	listWithClient listWithClientFunc
	closed         bool
}

// NewSSHConnectionPool creates an empty SSH connection pool.
func NewSSHConnectionPool() *SSHConnectionPool {
	return &SSHConnectionPool{
		connections:    make(map[sshConnectionKey]*sshConnection),
		dial:           dialSSHClient,
		listWithClient: listReferencesWithClient,
	}
}

// Close closes all shared SSH connections. The pool cannot be reused after it
// has been closed.
func (p *SSHConnectionPool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	connections := make([]*sshConnection, 0, len(p.connections))
	for _, connection := range p.connections {
		connections = append(connections, connection)
	}
	p.connections = nil
	p.mu.Unlock()

	var closeErr error
	for _, connection := range connections {
		closeErr = errors.Join(closeErr, connection.close())
	}
	return closeErr
}

func (p *SSHConnectionPool) listReferences(ctx context.Context, spec sshConnectionSpec, repo string) ([]*plumbing.Reference, error) {
	connection, err := p.connection(spec)
	if err != nil {
		return nil, err
	}

	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		client, err := connection.clientFor(ctx)
		if err != nil {
			lastErr = err
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			continue
		}

		refs, reconnect, err := p.listWithClient(ctx, client.client, repo)
		if err == nil {
			return refs, nil
		}
		lastErr = err
		if !reconnect || ctx.Err() != nil {
			return nil, err
		}
		connection.invalidate(client)
	}

	return nil, fmt.Errorf("SSH operation failed after reconnecting: %w", lastErr)
}

func (p *SSHConnectionPool) connection(spec sshConnectionSpec) (*sshConnection, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, fmt.Errorf("SSH connection pool is closed")
	}
	if connection, ok := p.connections[spec.key]; ok {
		return connection, nil
	}

	connection := &sshConnection{spec: spec, dial: p.dial}
	p.connections[spec.key] = connection
	return connection, nil
}

type sshConnection struct {
	mu     sync.Mutex
	spec   sshConnectionSpec
	dial   sshDialFunc
	client *sharedSSHClient
	closed bool
}

func (c *sshConnection) clientFor(ctx context.Context) (*sharedSSHClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, fmt.Errorf("SSH connection is closed")
	}
	if c.client != nil {
		return c.client, nil
	}

	client, err := c.dial(ctx, c.spec.address, c.spec.config)
	if err != nil {
		return nil, fmt.Errorf("opening SSH connection to %s: %w", c.spec.address, err)
	}
	c.client = &sharedSSHClient{client: client}
	return c.client, nil
}

func (c *sshConnection) invalidate(failed *sharedSSHClient) {
	c.mu.Lock()
	if c.client == failed {
		c.client = nil
	}
	c.mu.Unlock()
	_ = failed.close()
}

func (c *sshConnection) close() error {
	c.mu.Lock()
	client := c.client
	c.client = nil
	c.closed = true
	c.mu.Unlock()
	if client == nil {
		return nil
	}
	return client.close()
}

type sharedSSHClient struct {
	client sshClient
	once   sync.Once
	err    error
}

func (c *sharedSSHClient) close() error {
	c.once.Do(func() {
		c.err = c.client.Close()
	})
	return c.err
}

type sshConnectionKey struct {
	address       string
	user          string
	identity      string
	pinnedHostKey string
}

type sshConnectionSpec struct {
	key     sshConnectionKey
	address string
	config  *cryptossh.ClientConfig
}

func newSSHConnectionSpec(endpoint, privateKey, hostKey string) (sshConnectionSpec, error) {
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return sshConnectionSpec{}, fmt.Errorf("parsing SSH endpoint: %w", err)
	}
	if parsed.Scheme != "ssh" {
		return sshConnectionSpec{}, fmt.Errorf("SSH endpoint must use the ssh scheme")
	}
	if parsed.Hostname() == "" {
		return sshConnectionSpec{}, fmt.Errorf("SSH endpoint must include a host")
	}
	if parsed.User == nil || parsed.User.Username() == "" {
		return sshConnectionSpec{}, fmt.Errorf("SSH endpoint must include a user")
	}
	if _, hasPassword := parsed.User.Password(); hasPassword {
		return sshConnectionSpec{}, fmt.Errorf("SSH endpoint must not include a password")
	}
	if strings.TrimSpace(privateKey) == "" {
		return sshConnectionSpec{}, fmt.Errorf("SSH private key is required")
	}
	if strings.TrimSpace(hostKey) == "" {
		return sshConnectionSpec{}, fmt.Errorf("SSH host key is required")
	}

	signer, err := cryptossh.ParsePrivateKey([]byte(privateKey))
	if err != nil {
		return sshConnectionSpec{}, fmt.Errorf("parsing SSH private key: %w", err)
	}
	pinnedHostKey, _, _, _, err := cryptossh.ParseAuthorizedKey([]byte(strings.TrimSpace(hostKey)))
	if err != nil {
		return sshConnectionSpec{}, fmt.Errorf("parsing SSH host key: %w", err)
	}

	port := 22
	if parsed.Port() != "" {
		port, err = strconv.Atoi(parsed.Port())
		if err != nil || port < 1 || port > 65535 {
			return sshConnectionSpec{}, fmt.Errorf("SSH endpoint has invalid port %q", parsed.Port())
		}
	}
	address := net.JoinHostPort(parsed.Hostname(), strconv.Itoa(port))
	user := parsed.User.Username()

	return sshConnectionSpec{
		key: sshConnectionKey{
			address:       address,
			user:          user,
			identity:      cryptossh.FingerprintSHA256(signer.PublicKey()),
			pinnedHostKey: cryptossh.FingerprintSHA256(pinnedHostKey),
		},
		address: address,
		config: &cryptossh.ClientConfig{
			User:              user,
			Auth:              []cryptossh.AuthMethod{cryptossh.PublicKeys(signer)},
			HostKeyCallback:   cryptossh.FixedHostKey(pinnedHostKey),
			HostKeyAlgorithms: hostKeyAlgorithms(pinnedHostKey),
			Timeout:           defaultSSHDialTimeout,
		},
	}, nil
}

type sshClient interface {
	NewSession() (sshSession, error)
	Close() error
}

type sshSession interface {
	StdinPipe() (io.WriteCloser, error)
	StdoutPipe() (io.Reader, error)
	StderrPipe() (io.Reader, error)
	Start(string) error
	Close() error
}

type cryptoSSHClient struct {
	client *cryptossh.Client
}

func (c *cryptoSSHClient) NewSession() (sshSession, error) {
	return c.client.NewSession()
}

func (c *cryptoSSHClient) Close() error {
	return c.client.Close()
}

type sshDialFunc func(context.Context, string, *cryptossh.ClientConfig) (sshClient, error)

func dialSSHClient(ctx context.Context, address string, config *cryptossh.ClientConfig) (sshClient, error) {
	timeout := config.Timeout
	if timeout <= 0 {
		timeout = defaultSSHDialTimeout
	}
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	connection, err := (&net.Dialer{}).DialContext(dialCtx, "tcp", address)
	if err != nil {
		return nil, err
	}

	connectionClosed := make(chan struct{})
	go func() {
		select {
		case <-dialCtx.Done():
			_ = connection.Close()
		case <-connectionClosed:
		}
	}()

	clientConnection, channels, requests, err := cryptossh.NewClientConn(connection, address, config)
	close(connectionClosed)
	if err != nil {
		_ = connection.Close()
		return nil, err
	}
	if err := dialCtx.Err(); err != nil {
		_ = clientConnection.Close()
		return nil, err
	}

	return &cryptoSSHClient{client: cryptossh.NewClient(clientConnection, channels, requests)}, nil
}

type listWithClientFunc func(context.Context, sshClient, string) ([]*plumbing.Reference, bool, error)

func listReferencesWithClient(ctx context.Context, client sshClient, repo string) ([]*plumbing.Reference, bool, error) {
	session, err := client.NewSession()
	if err != nil {
		return nil, true, fmt.Errorf("opening SSH session: %w", err)
	}
	defer func() { _ = session.Close() }()

	stdin, err := session.StdinPipe()
	if err != nil {
		return nil, true, fmt.Errorf("opening Git upload-pack stdin: %w", err)
	}
	stdout, err := session.StdoutPipe()
	if err != nil {
		return nil, true, fmt.Errorf("opening Git upload-pack stdout: %w", err)
	}
	stderr, err := session.StderrPipe()
	if err != nil {
		return nil, true, fmt.Errorf("opening Git upload-pack stderr: %w", err)
	}

	stderrResult := make(chan string, 1)
	go func() {
		data, _ := io.ReadAll(stderr)
		stderrResult <- strings.TrimSpace(string(data))
	}()

	if err := session.Start(uploadPackCommand(repo)); err != nil {
		_ = session.Close()
		return nil, true, fmt.Errorf("starting Git upload-pack: %w", err)
	}

	type decodeResult struct {
		refs []*plumbing.Reference
		err  error
	}
	decoded := make(chan decodeResult, 1)
	go func() {
		refs, err := decodeAdvertisedReferences(stdout)
		decoded <- decodeResult{refs: refs, err: err}
	}()

	select {
	case <-ctx.Done():
		_ = session.Close()
		return nil, false, ctx.Err()
	case result := <-decoded:
		_ = stdin.Close()
		_ = session.Close()
		serverError := <-stderrResult
		if result.err == nil {
			return result.refs, false, nil
		}
		if serverError != "" {
			return nil, false, fmt.Errorf("Git server: %s: %w", serverError, result.err)
		}
		return nil, isSSHConnectionError(result.err), result.err
	}
}

func decodeAdvertisedReferences(reader io.Reader) ([]*plumbing.Reference, error) {
	advertised := packp.NewAdvRefs()
	if err := advertised.Decode(reader); err != nil {
		return nil, err
	}

	allReferences, err := advertised.AllReferences()
	if err != nil {
		return nil, err
	}
	iterator, err := allReferences.IterReferences()
	if err != nil {
		return nil, err
	}
	defer iterator.Close()

	refs := make([]*plumbing.Reference, 0)
	if err := iterator.ForEach(func(ref *plumbing.Reference) error {
		refs = append(refs, ref)
		return nil
	}); err != nil {
		return nil, err
	}
	for name, hash := range advertised.Peeled {
		refs = append(refs, plumbing.NewReferenceFromStrings(name+"^{}", hash.String()))
	}
	return refs, nil
}

func uploadPackCommand(repo string) string {
	return transport.UploadPackServiceName + " " + quoteSSHPath(repo)
}

// quoteSSHPath follows Git's sq_quote_buf behavior for an SSH exec command.
func quoteSSHPath(repo string) string {
	var quoted strings.Builder
	quoted.Grow(len(repo) + 2)
	quoted.WriteByte('\'')
	for i := 0; i < len(repo); i++ {
		if repo[i] == '\'' || repo[i] == '!' {
			quoted.WriteString(`'\`)
			quoted.WriteByte(repo[i])
			quoted.WriteByte('\'')
			continue
		}
		quoted.WriteByte(repo[i])
	}
	quoted.WriteByte('\'')
	return quoted.String()
}

func isSSHConnectionError(err error) bool {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) || errors.Is(err, packp.ErrEmptyInput) {
		return true
	}
	message := strings.ToLower(err.Error())
	for _, fragment := range []string{
		"broken pipe",
		"connection lost",
		"connection reset",
		"use of closed network connection",
	} {
		if strings.Contains(message, fragment) {
			return true
		}
	}
	return false
}

func makeSSHURL(endpoint, repo string) (string, error) {
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return "", err
	}
	parsed.Path = "/" + strings.TrimPrefix(repo, "/")
	parsed.RawPath = ""
	return parsed.String(), nil
}

type resolvedReference struct {
	name plumbing.ReferenceName
	hash plumbing.Hash
}

func resolveReference(requested string, refs []*plumbing.Reference) (resolvedReference, error) {
	byName := make(map[plumbing.ReferenceName]*plumbing.Reference, len(refs))
	for _, ref := range refs {
		byName[ref.Name()] = ref
	}

	candidates := []plumbing.ReferenceName{plumbing.ReferenceName(requested)}
	if requested != "HEAD" && !strings.HasPrefix(requested, "refs/") {
		candidates = []plumbing.ReferenceName{
			plumbing.NewBranchReferenceName(requested),
			plumbing.NewTagReferenceName(requested),
		}
	}

	for _, candidate := range candidates {
		if _, ok := byName[candidate]; !ok {
			continue
		}
		hash, err := resolveReferenceHash(candidate, byName, make(map[plumbing.ReferenceName]bool))
		if err != nil {
			return resolvedReference{}, fmt.Errorf("resolving Git reference %q: %w", requested, err)
		}
		return resolvedReference{name: candidate, hash: hash}, nil
	}

	return resolvedReference{}, fmt.Errorf("Git reference %q not found", requested)
}

func resolveReferenceHash(name plumbing.ReferenceName, refs map[plumbing.ReferenceName]*plumbing.Reference, seen map[plumbing.ReferenceName]bool) (plumbing.Hash, error) {
	if seen[name] {
		return plumbing.ZeroHash, fmt.Errorf("symbolic reference cycle at %q", name)
	}
	seen[name] = true

	ref, ok := refs[name]
	if !ok {
		return plumbing.ZeroHash, fmt.Errorf("reference %q not found", name)
	}
	if ref.Type() == plumbing.SymbolicReference {
		return resolveReferenceHash(ref.Target(), refs, seen)
	}

	if name.IsTag() {
		peeledName := plumbing.ReferenceName(name.String() + "^{}")
		if peeled, ok := refs[peeledName]; ok {
			return peeled.Hash(), nil
		}
	}

	return ref.Hash(), nil
}

func hostKeyAlgorithms(key cryptossh.PublicKey) []string {
	if key.Type() == cryptossh.KeyAlgoRSA {
		return []string{
			cryptossh.KeyAlgoRSASHA512,
			cryptossh.KeyAlgoRSASHA256,
			cryptossh.KeyAlgoRSA,
		}
	}
	return []string{key.Type()}
}
