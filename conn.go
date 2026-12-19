package sorana

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// DialUnix returns a connection to the daemon's Unix socket at path. The
// daemon authenticates the caller by its Unix user, so the connection
// carries no transport credentials. opts are appended to the defaults.
func DialUnix(path string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	if path == "" {
		return nil, errors.New("sorana: empty socket path")
	}
	opts = append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, opts...)
	return grpc.NewClient("unix:"+path, opts...)
}

// DialMTLS returns a connection to the daemon's remote listener at
// address ("host:port") with mutual TLS. cfg holds the client certificate
// and the CA that signed the daemon's certificate; see LoadMTLS. The
// daemon accepts only TLS 1.3, so a lower MinVersion is raised. opts are
// appended to the defaults.
func DialMTLS(address string, cfg *tls.Config, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	if cfg == nil {
		return nil, errors.New("sorana: DialMTLS needs a TLS config")
	}
	c := cfg.Clone()
	c.MinVersion = max(c.MinVersion, tls.VersionTLS13)
	opts = append([]grpc.DialOption{grpc.WithTransportCredentials(credentials.NewTLS(c))}, opts...)
	return grpc.NewClient(address, opts...)
}

// LoadMTLS reads a PEM client certificate and key, and the PEM CA bundle
// that verifies the daemon, into a TLS 1.3 client config for DialMTLS.
func LoadMTLS(certFile, keyFile, caFile string) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("sorana: client certificate: %w", err)
	}
	ca, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("sorana: CA bundle: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("sorana: CA bundle %s holds no PEM certificate", caFile)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      pool,
		MinVersion:   tls.VersionTLS13,
	}, nil
}
