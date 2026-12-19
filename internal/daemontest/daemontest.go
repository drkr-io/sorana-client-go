// Package daemontest runs a Sorana daemon built from the engine checkout
// next to this repository, with fake providers and the fake transport,
// for integration tests.
package daemontest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	soranav1 "drkr.io/sorana/api/sorana/v1"
)

var (
	buildOnce sync.Once
	buildDir  string
	binary    string
	buildErr  error
)

// Engine returns the engine checkout next to this repository.
func Engine() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..", "..", "sorana")
}

// Binary builds the daemon once per test binary and returns its path.
func Binary(t testing.TB) string {
	t.Helper()
	buildOnce.Do(func() {
		buildDir, buildErr = os.MkdirTemp("", "sorana-bin")
		if buildErr != nil {
			return
		}
		binary = filepath.Join(buildDir, "sorana")
		cmd := exec.Command("go", "build", "-o", binary, "./cmd/sorana")
		cmd.Dir = Engine()
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
		if out, err := cmd.CombinedOutput(); err != nil {
			buildErr = fmt.Errorf("building the daemon in %s: %w\n%s", cmd.Dir, err, out)
		}
	})
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	return binary
}

// Cleanup removes the built daemon; call it from TestMain after the
// tests ran.
func Cleanup() {
	if buildDir != "" {
		_ = os.RemoveAll(buildDir)
	}
}

// TempDir returns a directory short enough for a Unix socket path,
// removed when t ends.
func TempDir(t testing.TB) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "sorana")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// Config configures a daemon.
type Config struct {
	// Script is what the user says in every fake:// Session, one Turn
	// per entry.
	Script []string
	// Principals is the YAML list of Principals. Empty makes the Unix
	// user the Principal "agent" with the agent and call-control scopes.
	Principals string
	// Agent is the Principal served as the Agent; "agent" when empty.
	Agent string
	// Remote is the YAML of the remote mTLS listener; none when empty.
	Remote string
}

// Daemon is a running daemon.
type Daemon struct {
	// Socket is the Unix socket path.
	Socket string
	// Dir is the daemon's scratch directory.
	Dir string
	cmd *exec.Cmd
	log *syncBuffer
}

// Start runs a daemon with c and stops it when t ends.
func Start(t testing.TB, c Config) *Daemon {
	t.Helper()
	bin := Binary(t)
	dir := TempDir(t)
	d := &Daemon{Socket: filepath.Join(dir, "run", "agent.sock"), Dir: dir, log: &syncBuffer{}}
	principals, agent := c.Principals, c.Agent
	if principals == "" {
		principals = fmt.Sprintf("  - {name: agent, unix_uid: %d, scopes: [agent, call-control]}", os.Getuid())
	}
	if agent == "" {
		agent = "agent"
	}
	script := make([]string, len(c.Script))
	for i, s := range c.Script {
		script[i] = fmt.Sprintf("%q", s)
	}
	cfg := fmt.Sprintf(`socket: {path: %s}
sessions: {grace: 30s}
agent: %s
principals:
%s
providers:
  asr: {kind: fake, script: [%s]}
  tts: {kind: fake, sample_rate: 48000}
models: {cache_dir: %s, offline: true}
telemetry: {salt_file: %s}
%s`, d.Socket, agent, principals, strings.Join(script, ", "),
		filepath.Join(dir, "models"), filepath.Join(dir, "log-salt"), c.Remote)
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	d.cmd = exec.Command(bin, "serve", "-config", path)
	d.cmd.Stderr = d.log
	if err := d.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	var exitErr error
	go func() {
		exitErr = d.cmd.Wait()
		close(exited)
	}()
	t.Cleanup(func() {
		_ = d.cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-exited:
			if exitErr != nil {
				t.Errorf("daemon exited: %v", exitErr)
			}
		case <-time.After(10 * time.Second):
			t.Error("daemon did not stop within 10s of SIGTERM")
			_ = d.cmd.Process.Kill()
			<-exited
		}
		if t.Failed() {
			t.Logf("daemon log:\n%s", d.log.String())
		}
	})
	deadline := time.Now().Add(20 * time.Second)
	ready := func() bool {
		l := d.log.String()
		return strings.Contains(l, `"msg":"sorana serving"`) &&
			(c.Remote == "" || strings.Contains(l, `"msg":"serving remote callers over mTLS"`))
	}
	for !ready() {
		select {
		case <-exited:
			t.Fatalf("daemon exited: %v\n%s", exitErr, d.log.String())
		case <-time.After(20 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatalf("daemon not serving after 20s:\n%s", d.log.String())
		}
	}
	return d
}

// Log returns the daemon's log so far.
func (d *Daemon) Log() string { return d.log.String() }

// RemoteAddr returns the address of the remote mTLS listener, from the
// daemon's log.
func (d *Daemon) RemoteAddr(t testing.TB) string {
	t.Helper()
	for line := range strings.Lines(d.log.String()) {
		var rec struct {
			Msg     string `json:"msg"`
			Address string `json:"address"`
		}
		if json.Unmarshal([]byte(line), &rec) == nil && rec.Msg == "serving remote callers over mTLS" {
			return rec.Address
		}
	}
	t.Fatalf("daemon logged no remote address:\n%s", d.log.String())
	return ""
}

// FakeJoin is a Join descriptor for the fake transport.
func FakeJoin() *soranav1.JoinDescriptor {
	return &soranav1.JoinDescriptor{
		Endpoints: []*soranav1.Endpoint{
			{Url: "fake://sfu", Credentials: "token", Purpose: soranav1.EndpointPurpose_ENDPOINT_PURPOSE_PUBLISH},
			{Url: "fake://sfu", Credentials: "token", Purpose: soranav1.EndpointPurpose_ENDPOINT_PURPOSE_SUBSCRIBE},
		},
		EncryptionMode: soranav1.EncryptionMode_ENCRYPTION_MODE_NONE,
	}
}

// Context returns a context for one test step.
func Context(t testing.TB, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), d)
	t.Cleanup(cancel)
	return ctx
}

// syncBuffer is a log sink safe for concurrent writers.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
