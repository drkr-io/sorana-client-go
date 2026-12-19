package sorana_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	sorana "drkr.io/sorana-client-go"
	"drkr.io/sorana-client-go/internal/daemontest"
	soranav1 "drkr.io/sorana/api/sorana/v1"
)

func TestMain(m *testing.M) {
	code := m.Run()
	daemontest.Cleanup()
	os.Exit(code)
}

// An Agent connects over mTLS with a certificate from LoadMTLS and gets
// the Sessions an Integration attaches over the Unix socket; Detach ends
// them.
func TestMTLSAgentAndCallControl(t *testing.T) {
	dir := daemontest.TempDir(t)
	ca := newCA(t)
	ca.write(t, filepath.Join(dir, "ca.pem"), nil, ca.der)
	ca.leaf(t, dir, "server", &x509.Certificate{
		DNSNames:    []string{"localhost"},
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	san, _ := url.Parse("spiffe://sorana.test/agent")
	ca.leaf(t, dir, "agent", &x509.Certificate{URIs: []*url.URL{san}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})

	d := daemontest.Start(t, daemontest.Config{
		Agent: "agent",
		Principals: fmt.Sprintf(`  - {name: local, unix_uid: %d, scopes: [call-control]}
  - {name: agent, mtls_uri_san: "%s", scopes: [agent]}`, os.Getuid(), san),
		Remote: fmt.Sprintf("remote: {address: 127.0.0.1:0, tls: {cert_file: %s, key_file: %s, client_ca_file: %s}}\n",
			filepath.Join(dir, "server.pem"), filepath.Join(dir, "server-key.pem"), filepath.Join(dir, "ca.pem")),
	})

	cfg, err := sorana.LoadMTLS(filepath.Join(dir, "agent.pem"), filepath.Join(dir, "agent-key.pem"), filepath.Join(dir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	conn, err := sorana.DialMTLS(d.RemoteAddr(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	acks := make(chan *soranav1.HelloAck, 1)
	started := make(chan string, 1)
	runAgent(t, &sorana.Agent{
		Conn:      conn,
		OnConnect: func(ack *soranav1.HelloAck) { acks <- ack },
		OpenSession: func(s *sorana.Session) sorana.SessionHandler {
			return sorana.SessionHandlerFunc(func(_ context.Context, m *soranav1.EngineMessage) {
				if m.GetSessionStarted() != nil {
					started <- s.ID()
				}
			})
		},
	})
	select {
	case ack := <-acks:
		if ack.GetServerVersion() == "" {
			t.Errorf("HelloAck %v lacks the server version", ack)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no HelloAck over mTLS")
	}

	local, err := sorana.DialUnix(d.Socket)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = local.Close() }()
	calls := sorana.NewCallControl(local)
	ctx := daemontest.Context(t, 10*time.Second)
	id, err := calls.Attach(ctx, daemontest.FakeJoin(), map[string]string{"room": "test"})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-started:
		if got != id {
			t.Errorf("session.started for %q, want %q", got, id)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no session.started")
	}
	// The fake transport carries no media keys.
	if err := calls.UpdateKeys(ctx, id, []*soranav1.MediaKey{{ParticipantIdentity: "caller", Key: make([]byte, 16)}}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("UpdateKeys = %v, want FailedPrecondition", err)
	}
	if err := calls.Detach(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := calls.Detach(ctx, id); status.Code(err) != codes.NotFound {
		t.Errorf("second Detach = %v, want NotFound", err)
	}
}

// A Session ended by Detach or by the Agent's Hangup reports ending with
// that reason, and the Store forgets it.
func TestEndingForgetsSession(t *testing.T) {
	d := daemontest.Start(t, daemontest.Config{})
	conn, err := sorana.DialUnix(d.Socket)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	store, err := sorana.NewFileStore(filepath.Join(d.Dir, "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	connected := make(chan struct{}, 1)
	sessions := make(chan *sorana.Session, 2)
	endings := make(chan *soranav1.EngineMessage, 2)
	runAgent(t, &sorana.Agent{
		Conn:      conn,
		Store:     store,
		OnConnect: func(*soranav1.HelloAck) { connected <- struct{}{} },
		OpenSession: func(s *sorana.Session) sorana.SessionHandler {
			return sorana.SessionHandlerFunc(func(_ context.Context, m *soranav1.EngineMessage) {
				switch {
				case m.GetSessionStarted() != nil:
					sessions <- s
				case m.GetSessionState().GetState() == soranav1.SessionStateKind_SESSION_STATE_KIND_ENDING:
					endings <- m
				}
			})
		},
	})
	select {
	case <-connected:
	case <-time.After(10 * time.Second):
		t.Fatal("the Agent did not connect")
	}
	calls := sorana.NewCallControl(conn)
	ctx := daemontest.Context(t, 30*time.Second)

	for _, tc := range []struct {
		name   string
		end    func(s *sorana.Session) error
		reason soranav1.SessionStateReason
	}{
		{"detach", func(s *sorana.Session) error { return calls.Detach(ctx, s.ID()) }, soranav1.SessionStateReason_SESSION_STATE_REASON_DETACHED},
		{"hangup", (*sorana.Session).Hangup, soranav1.SessionStateReason_SESSION_STATE_REASON_AGENT_HANGUP},
	} {
		id, err := calls.Attach(ctx, daemontest.FakeJoin(), nil)
		if err != nil {
			t.Fatal(err)
		}
		var s *sorana.Session
		select {
		case s = <-sessions:
		case <-ctx.Done():
			t.Fatalf("%s: no session.started", tc.name)
		}
		if s.ID() != id {
			t.Fatalf("%s: session.started for %s, want %s", tc.name, s.ID(), id)
		}
		// session.started was handled, so its seq is being saved.
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			seqs, _ := store.Load()
			if seqs[id] != 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: store %v lacks %s", tc.name, seqs, id)
			}
		}
		if err := tc.end(s); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		select {
		case m := <-endings:
			if m.GetSessionId() != id || m.GetSeq() == 0 || m.GetSessionState().GetReason() != tc.reason {
				t.Errorf("%s: ending %v, want session %s with a seq and reason %v", tc.name, m, id, tc.reason)
			}
		case <-ctx.Done():
			t.Fatalf("%s: no session.state ending", tc.name)
		}
		waitStore(t, store, map[string]uint64{})
	}
}

// testCA is a throwaway certificate authority.
type testCA struct {
	cert *x509.Certificate
	der  []byte
	key  *ecdsa.PrivateKey
}

func newCA(t *testing.T) *testCA {
	t.Helper()
	key := newKey(t)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "sorana-client-go test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &testCA{cert: cert, der: der, key: key}
}

func newKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// leaf signs tmpl and writes name.pem and name-key.pem into dir.
func (ca *testCA) leaf(t *testing.T, dir, name string, tmpl *x509.Certificate) {
	t.Helper()
	key := newKey(t)
	tmpl.SerialNumber = big.NewInt(time.Now().UnixNano())
	tmpl.Subject = pkix.Name{CommonName: name}
	tmpl.NotBefore = time.Now().Add(-time.Hour)
	tmpl.NotAfter = time.Now().Add(time.Hour)
	tmpl.KeyUsage = x509.KeyUsageDigitalSignature
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	kder, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	ca.write(t, filepath.Join(dir, name+".pem"), nil, der)
	ca.write(t, filepath.Join(dir, name+"-key.pem"), kder, nil)
}

func (ca *testCA) write(t *testing.T, path string, key, cert []byte) {
	t.Helper()
	b := &pem.Block{Type: "CERTIFICATE", Bytes: cert}
	if key != nil {
		b = &pem.Block{Type: "EC PRIVATE KEY", Bytes: key}
	}
	if err := os.WriteFile(path, pem.EncodeToMemory(b), 0o600); err != nil {
		t.Fatal(err)
	}
}
