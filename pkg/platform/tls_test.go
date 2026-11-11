package platform

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
)

type testPKI struct {
	caFile     string
	caPool     *x509.CertPool
	serverCert string
	serverKey  string
	clientCert string
	clientKey  string
}

func generateTestPKI(t *testing.T, serverDNS string) testPKI {
	t.Helper()
	dir := t.TempDir()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ca key: %v", err)
	}

	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create ca cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse ca cert: %v", err)
	}

	caFile := filepath.Join(dir, "ca.pem")
	writeCertPEM(t, caFile, caDER)

	caPool := x509.NewCertPool()
	caPool.AddCert(caCert)

	serverCert, serverKey := issueSignedCert(t, dir, "server", caCert, caKey,
		[]string{serverDNS}, []net.IP{net.ParseIP("127.0.0.1")},
		[]x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, 2)

	clientCert, clientKey := issueSignedCert(t, dir, "client", caCert, caKey,
		nil, nil,
		[]x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, 3)

	return testPKI{
		caFile:     caFile,
		caPool:     caPool,
		serverCert: serverCert,
		serverKey:  serverKey,
		clientCert: clientCert,
		clientKey:  clientKey,
	}
}

func issueSignedCert(
	t *testing.T,
	dir, name string,
	caCert *x509.Certificate,
	caKey *ecdsa.PrivateKey,
	dnsNames []string,
	ips []net.IP,
	extUsages []x509.ExtKeyUsage,
	serial int64,
) (string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate %s key: %v", name, err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  extUsages,
		DNSNames:     dnsNames,
		IPAddresses:  ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create %s cert: %v", name, err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal %s key: %v", name, err)
	}

	certPath := filepath.Join(dir, name+".crt")
	keyPath := filepath.Join(dir, name+".key")
	writeCertPEM(t, certPath, der)
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatalf("write %s key: %v", name, err)
	}
	return certPath, keyPath
}

func writeCertPEM(t *testing.T, path string, der []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatalf("write cert %s: %v", path, err)
	}
}

func clearTLSEnv(t *testing.T) {
	t.Helper()
	t.Setenv("GRPC_TLS_CERT_FILE", "")
	t.Setenv("GRPC_TLS_KEY_FILE", "")
	t.Setenv("GRPC_TLS_CA_FILE", "")
	t.Setenv("GRPC_TLS_SERVER_NAME", "")
	t.Setenv("ALLOW_INSECURE_GRPC", "")
}

func startTestHealthGRPCServer(t *testing.T, opts ...grpc.ServerOption) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer(opts...)
	hs := health.NewServer()
	hs.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(srv, hs)

	go func() {
		_ = srv.Serve(lis)
	}()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})
	return lis.Addr().String()
}

func checkHealthRPC(ctx context.Context, addr string, dialOpt grpc.DialOption) error {
	conn, err := grpc.NewClient(addr, dialOpt)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	client := grpc_health_v1.NewHealthClient(conn)
	_, err = client.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	return err
}

func TestLoadTLSOptionsFromEnv_FailClosedAndValidation(t *testing.T) {
	t.Run("server fails closed when env vars are empty", func(t *testing.T) {
		clearTLSEnv(t)
		if _, err := LoadServerTLSOptionsFromEnv(testDiscardLogger()); err == nil {
			t.Fatal("expected error when TLS env vars are unset")
		}
	})

	t.Run("client fails closed when CA env var is empty", func(t *testing.T) {
		clearTLSEnv(t)
		if _, err := LoadClientTLSOptionsFromEnv(testDiscardLogger()); err == nil {
			t.Fatal("expected error when GRPC_TLS_CA_FILE is unset")
		}
	})

	t.Run("server errors when only cert is set", func(t *testing.T) {
		clearTLSEnv(t)
		pki := generateTestPKI(t, "localhost")
		t.Setenv("GRPC_TLS_CERT_FILE", pki.serverCert)
		if _, err := LoadServerTLSOptionsFromEnv(testDiscardLogger()); err == nil {
			t.Fatal("expected error when only GRPC_TLS_CERT_FILE is set")
		}
	})

	t.Run("server errors when only key is set", func(t *testing.T) {
		clearTLSEnv(t)
		pki := generateTestPKI(t, "localhost")
		t.Setenv("GRPC_TLS_KEY_FILE", pki.serverKey)
		if _, err := LoadServerTLSOptionsFromEnv(testDiscardLogger()); err == nil {
			t.Fatal("expected error when only GRPC_TLS_KEY_FILE is set")
		}
	})

	t.Run("client errors when only client cert is set", func(t *testing.T) {
		clearTLSEnv(t)
		pki := generateTestPKI(t, "localhost")
		t.Setenv("GRPC_TLS_CA_FILE", pki.caFile)
		t.Setenv("GRPC_TLS_CERT_FILE", pki.clientCert)
		if _, err := LoadClientTLSOptionsFromEnv(testDiscardLogger()); err == nil {
			t.Fatal("expected error when only GRPC_TLS_CERT_FILE is set for client")
		}
	})

	t.Run("client errors on invalid CA PEM", func(t *testing.T) {
		clearTLSEnv(t)
		badCA := filepath.Join(t.TempDir(), "bad-ca.pem")
		if err := os.WriteFile(badCA, []byte("not-a-pem"), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("GRPC_TLS_CA_FILE", badCA)
		if _, err := LoadClientTLSOptionsFromEnv(testDiscardLogger()); err == nil {
			t.Fatal("expected error for invalid CA PEM")
		}
	})

	t.Run("server errors when CA is set without cert and key even when ALLOW_INSECURE_GRPC is true", func(t *testing.T) {
		clearTLSEnv(t)
		pki := generateTestPKI(t, "localhost")
		t.Setenv("ALLOW_INSECURE_GRPC", "true")
		t.Setenv("GRPC_TLS_CA_FILE", pki.caFile)
		if _, err := LoadServerTLSOptionsFromEnv(testDiscardLogger()); err == nil {
			t.Fatal("expected error when GRPC_TLS_CA_FILE is set without GRPC_TLS_CERT_FILE and GRPC_TLS_KEY_FILE")
		}
	})

	t.Run("client errors when cert/key/serverName are set without CA even when ALLOW_INSECURE_GRPC is true", func(t *testing.T) {
		clearTLSEnv(t)
		pki := generateTestPKI(t, "localhost")
		t.Setenv("ALLOW_INSECURE_GRPC", "true")
		t.Setenv("GRPC_TLS_SERVER_NAME", "processing.local")
		if _, err := LoadClientTLSOptionsFromEnv(testDiscardLogger()); err == nil {
			t.Fatal("expected error when GRPC_TLS_SERVER_NAME is set without GRPC_TLS_CA_FILE")
		}

		clearTLSEnv(t)
		t.Setenv("ALLOW_INSECURE_GRPC", "true")
		t.Setenv("GRPC_TLS_CERT_FILE", pki.clientCert)
		t.Setenv("GRPC_TLS_KEY_FILE", pki.clientKey)
		if _, err := LoadClientTLSOptionsFromEnv(testDiscardLogger()); err == nil {
			t.Fatal("expected error when client cert/key are set without GRPC_TLS_CA_FILE")
		}
	})

	t.Run("allows insecure plaintext when ALLOW_INSECURE_GRPC is true", func(t *testing.T) {
		clearTLSEnv(t)
		t.Setenv("ALLOW_INSECURE_GRPC", "true")

		srvOpts, err := LoadServerTLSOptionsFromEnv(testDiscardLogger())
		if err != nil {
			t.Fatalf("unexpected server error: %v", err)
		}
		if srvOpts != nil {
			t.Fatalf("expected nil server options for insecure mode, got %v", srvOpts)
		}

		dialOpt, err := LoadClientTLSOptionsFromEnv(testDiscardLogger())
		if err != nil {
			t.Fatalf("unexpected client error: %v", err)
		}

		addr := startTestHealthGRPCServer(t)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := checkHealthRPC(ctx, addr, dialOpt); err != nil {
			t.Fatalf("expected insecure plaintext RPC to succeed, got %v", err)
		}
	})
}

func TestTLS13AndMTLSHandshakes(t *testing.T) {
	t.Run("TLS 1.3 handshake succeeds and rejects TLS 1.2 client", func(t *testing.T) {
		clearTLSEnv(t)
		pki := generateTestPKI(t, "service.local")

		t.Setenv("GRPC_TLS_CERT_FILE", pki.serverCert)
		t.Setenv("GRPC_TLS_KEY_FILE", pki.serverKey)
		srvOpts, err := LoadServerTLSOptionsFromEnv(testDiscardLogger())
		if err != nil {
			t.Fatalf("load server tls: %v", err)
		}
		addr := startTestHealthGRPCServer(t, srvOpts...)

		t.Setenv("GRPC_TLS_CA_FILE", pki.caFile)
		t.Setenv("GRPC_TLS_SERVER_NAME", "service.local")
		dialOpt, err := LoadClientTLSOptionsFromEnv(testDiscardLogger())
		if err != nil {
			t.Fatalf("load client tls: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := checkHealthRPC(ctx, addr, dialOpt); err != nil {
			t.Fatalf("TLS 1.3 RPC failed: %v", err)
		}

		tls12Opt := grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			RootCAs:    pki.caPool,
			ServerName: "service.local",
			MaxVersion: tls.VersionTLS12,
		}))
		ctx12, cancel12 := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel12()
		if err := checkHealthRPC(ctx12, addr, tls12Opt); err == nil {
			t.Fatal("expected TLS 1.2 client to be rejected by TLS 1.3 server")
		}
	})

	t.Run("mTLS rejects client without cert and accepts client with cert", func(t *testing.T) {
		clearTLSEnv(t)
		pki := generateTestPKI(t, "mtls.local")

		t.Setenv("GRPC_TLS_CERT_FILE", pki.serverCert)
		t.Setenv("GRPC_TLS_KEY_FILE", pki.serverKey)
		t.Setenv("GRPC_TLS_CA_FILE", pki.caFile)
		srvOpts, err := LoadServerTLSOptionsFromEnv(testDiscardLogger())
		if err != nil {
			t.Fatalf("load mTLS server: %v", err)
		}
		addr := startTestHealthGRPCServer(t, srvOpts...)

		// Client without client cert
		t.Setenv("GRPC_TLS_CERT_FILE", "")
		t.Setenv("GRPC_TLS_KEY_FILE", "")
		t.Setenv("GRPC_TLS_CA_FILE", pki.caFile)
		t.Setenv("GRPC_TLS_SERVER_NAME", "mtls.local")
		noCertOpt, err := LoadClientTLSOptionsFromEnv(testDiscardLogger())
		if err != nil {
			t.Fatalf("load client without cert: %v", err)
		}
		ctxNoCert, cancelNoCert := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelNoCert()
		if err := checkHealthRPC(ctxNoCert, addr, noCertOpt); err == nil {
			t.Fatal("expected mTLS server to reject client without certificate")
		}

		// Client with client cert
		t.Setenv("GRPC_TLS_CERT_FILE", pki.clientCert)
		t.Setenv("GRPC_TLS_KEY_FILE", pki.clientKey)
		withCertOpt, err := LoadClientTLSOptionsFromEnv(testDiscardLogger())
		if err != nil {
			t.Fatalf("load client with cert: %v", err)
		}
		ctxWithCert, cancelWithCert := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancelWithCert()
		if err := checkHealthRPC(ctxWithCert, addr, withCertOpt); err != nil {
			t.Fatalf("expected mTLS RPC with valid client cert to succeed, got %v", err)
		}
	})

	t.Run("reloads rotated server and client certificates from disk without restart", func(t *testing.T) {
		clearTLSEnv(t)
		pki1 := generateTestPKI(t, "before.local")
		pki2 := generateTestPKI(t, "after.local")

		t.Setenv("GRPC_TLS_CERT_FILE", pki1.serverCert)
		t.Setenv("GRPC_TLS_KEY_FILE", pki1.serverKey)
		srvOpts, err := LoadServerTLSOptionsFromEnv(testDiscardLogger())
		if err != nil {
			t.Fatalf("load initial server tls: %v", err)
		}
		addr := startTestHealthGRPCServer(t, srvOpts...)

		// Rotate server cert/key files on disk with pki2 (different CA + DNS before/after).
		newCert, err := os.ReadFile(pki2.serverCert)
		if err != nil {
			t.Fatalf("read pki2 server cert: %v", err)
		}
		newKey, err := os.ReadFile(pki2.serverKey)
		if err != nil {
			t.Fatalf("read pki2 server key: %v", err)
		}
		if err := os.WriteFile(pki1.serverCert, newCert, 0o644); err != nil {
			t.Fatalf("overwrite server cert: %v", err)
		}
		if err := os.WriteFile(pki1.serverKey, newKey, 0o600); err != nil {
			t.Fatalf("overwrite server key: %v", err)
		}
		future := time.Now().Add(2 * time.Second)
		_ = os.Chtimes(pki1.serverCert, future, future)
		_ = os.Chtimes(pki1.serverKey, future, future)

		// Dial expecting pki2's CA and DNS "after.local" -> succeeds only if server reloaded.
		t.Setenv("GRPC_TLS_CERT_FILE", "")
		t.Setenv("GRPC_TLS_KEY_FILE", "")
		t.Setenv("GRPC_TLS_CA_FILE", pki2.caFile)
		t.Setenv("GRPC_TLS_SERVER_NAME", "after.local")
		dialOpt, err := LoadClientTLSOptionsFromEnv(testDiscardLogger())
		if err != nil {
			t.Fatalf("load rotated client tls: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := checkHealthRPC(ctx, addr, dialOpt); err != nil {
			t.Fatalf("expected rotated TLS certificate to be served without restart, got %v", err)
		}
	})
}
