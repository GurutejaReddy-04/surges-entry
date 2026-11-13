package main

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
)

func TestGenerateCerts_DefaultsAndTLS13MTLS(t *testing.T) {
	outDir := filepath.Join(t.TempDir(), "certs")

	if err := run([]string{"-out-dir", outDir}); err != nil {
		t.Fatalf("run failed: %v", err)
	}

	caPEM, err := os.ReadFile(filepath.Join(outDir, "ca.crt"))
	if err != nil {
		t.Fatalf("read ca.crt: %v", err)
	}
	certPEM, err := os.ReadFile(filepath.Join(outDir, "tls.crt"))
	if err != nil {
		t.Fatalf("read tls.crt: %v", err)
	}
	keyPath := filepath.Join(outDir, "tls.key")
	keyInfo, err := os.Stat(keyPath)
	if err != nil {
		t.Fatalf("stat tls.key: %v", err)
	}
	if runtime.GOOS != "windows" && keyInfo.Mode().Perm() != 0o600 {
		t.Fatalf("expected tls.key mode 0600, got %o", keyInfo.Mode().Perm())
	}

	caBlock, _ := pem.Decode(caPEM)
	if caBlock == nil || caBlock.Type != "CERTIFICATE" {
		t.Fatalf("expected valid CERTIFICATE PEM for ca.crt")
	}
	caCert, err := x509.ParseCertificate(caBlock.Bytes)
	if err != nil {
		t.Fatalf("parse ca cert: %v", err)
	}
	if !caCert.IsCA || !caCert.BasicConstraintsValid {
		t.Fatalf("expected ca.crt IsCA=true and BasicConstraintsValid=true (got IsCA=%v BasicConstraintsValid=%v)", caCert.IsCA, caCert.BasicConstraintsValid)
	}

	leafBlock, _ := pem.Decode(certPEM)
	if leafBlock == nil || leafBlock.Type != "CERTIFICATE" {
		t.Fatalf("expected valid CERTIFICATE PEM for tls.crt")
	}
	leafCert, err := x509.ParseCertificate(leafBlock.Bytes)
	if err != nil {
		t.Fatalf("parse leaf cert: %v", err)
	}
	if leafCert.IsCA {
		t.Fatalf("expected tls.crt IsCA=false")
	}

	expectedDNS := []string{
		"surges-entry-processing",
		"surges-entry-processing.surges-entry.svc.cluster.local",
		"surges-entry-notification",
		"surges-entry-notification.surges-entry.svc.cluster.local",
		"processing",
		"notification",
		"localhost",
	}
	for _, dns := range expectedDNS {
		if !slices.Contains(leafCert.DNSNames, dns) {
			t.Errorf("expected DNS SAN %q in %v", dns, leafCert.DNSNames)
		}
	}

	expectedIPs := []string{"127.0.0.1", "::1"}
	gotIPs := make([]string, 0, len(leafCert.IPAddresses))
	for _, ip := range leafCert.IPAddresses {
		gotIPs = append(gotIPs, ip.String())
	}
	for _, ip := range expectedIPs {
		if !slices.Contains(gotIPs, ip) {
			t.Errorf("expected IP SAN %q in %v", ip, gotIPs)
		}
	}

	if !slices.Contains(leafCert.ExtKeyUsage, x509.ExtKeyUsageServerAuth) {
		t.Errorf("expected ExtKeyUsageServerAuth in %v", leafCert.ExtKeyUsage)
	}
	if !slices.Contains(leafCert.ExtKeyUsage, x509.ExtKeyUsageClientAuth) {
		t.Errorf("expected ExtKeyUsageClientAuth in %v", leafCert.ExtKeyUsage)
	}

	// Verify real TLS 1.3 mTLS handshake using the generated files.
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatal("append ca.crt to pool failed")
	}
	pair, err := tls.LoadX509KeyPair(filepath.Join(outDir, "tls.crt"), keyPath)
	if err != nil {
		t.Fatalf("LoadX509KeyPair: %v", err)
	}

	serverCfg := &tls.Config{
		Certificates: []tls.Certificate{pair},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
	}

	ln, err := tls.Listen("tcp", "127.0.0.1:0", serverCfg)
	if err != nil {
		t.Fatalf("tls.Listen: %v", err)
	}
	defer ln.Close()

	serverErr := make(chan error, 1)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			tlsConn := conn.(*tls.Conn)
			if err := tlsConn.Handshake(); err != nil {
				_ = conn.Close()
				serverErr <- err
				continue
			}
			_, _ = conn.Write([]byte("ok"))
			_ = conn.Close()
		}
	}()

	clientCfg := &tls.Config{
		Certificates: []tls.Certificate{pair},
		RootCAs:      pool,
		ServerName:   "surges-entry-processing",
		MinVersion:   tls.VersionTLS13,
	}

	conn, err := tls.Dial("tcp", ln.Addr().String(), clientCfg)
	if err != nil {
		t.Fatalf("mTLS dial failed: %v", err)
	}
	state := conn.ConnectionState()
	if state.Version != tls.VersionTLS13 {
		t.Errorf("expected TLS 1.3 (%x), got %x", tls.VersionTLS13, state.Version)
	}
	buf, err := io.ReadAll(conn)
	_ = conn.Close()
	if err != nil || string(buf) != "ok" {
		t.Fatalf("expected 'ok' over mTLS, got %q, err=%v", string(buf), err)
	}

	// Unauthenticated client (no client cert) must be rejected by server mTLS.
	noClientCertCfg := &tls.Config{
		RootCAs:    pool,
		ServerName: "surges-entry-notification.surges-entry.svc.cluster.local",
		MinVersion: tls.VersionTLS13,
	}
	unauthConn, err := tls.Dial("tcp", ln.Addr().String(), noClientCertCfg)
	if err == nil {
		// In TLS 1.3, server alert may arrive on first Read.
		_, readErr := io.ReadAll(unauthConn)
		_ = unauthConn.Close()
		if readErr == nil {
			t.Fatal("expected unauthenticated client without client cert to be rejected")
		}
	}

	select {
	case err := <-serverErr:
		// An error on the unauthenticated client handshake is expected; ensure no panic/unexpected state.
		_ = err
	default:
	}
}

func TestGenerateCerts_CustomHostsAndErrors(t *testing.T) {
	outDir := t.TempDir()
	if err := run([]string{"-out-dir", outDir, "-hosts", "example.internal, 10.0.0.5"}); err != nil {
		t.Fatalf("run custom hosts failed: %v", err)
	}

	// Overwriting an existing tls.key with looser permissions must tighten to 0o600 atomically.
	keyPath := filepath.Join(outDir, "tls.key")
	if runtime.GOOS != "windows" {
		if err := os.Chmod(keyPath, 0o644); err != nil {
			t.Fatalf("loosen tls.key mode: %v", err)
		}
	}
	if err := run([]string{"-out-dir", outDir, "-hosts", "example.internal, 10.0.0.5"}); err != nil {
		t.Fatalf("re-run overwrite failed: %v", err)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(keyPath)
		if err != nil {
			t.Fatalf("stat overwritten tls.key: %v", err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("expected overwritten tls.key mode 0600, got %o", info.Mode().Perm())
		}
	}

	certPEM, err := os.ReadFile(filepath.Join(outDir, "tls.crt"))
	if err != nil {
		t.Fatalf("read tls.crt: %v", err)
	}
	block, _ := pem.Decode(certPEM)
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parse tls.crt: %v", err)
	}
	if !slices.Equal(cert.DNSNames, []string{"example.internal"}) {
		t.Errorf("expected DNSNames [example.internal], got %v", cert.DNSNames)
	}
	if len(cert.IPAddresses) != 1 || !cert.IPAddresses[0].Equal(net.ParseIP("10.0.0.5")) {
		t.Errorf("expected IPAddresses [10.0.0.5], got %v", cert.IPAddresses)
	}

	if err := run([]string{"-out-dir", t.TempDir(), "-hosts", " , "}); err == nil {
		t.Fatal("expected error for empty hosts")
	}

	// File in place of out-dir should fail.
	blockingFile := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blockingFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("write blocking file: %v", err)
	}
	if err := run([]string{"-out-dir", blockingFile}); err == nil {
		t.Fatal("expected error when out-dir is an existing file")
	}
}
