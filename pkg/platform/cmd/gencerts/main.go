package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const defaultHosts = "surges-entry-processing,surges-entry-processing.surges-entry.svc.cluster.local,surges-entry-notification,surges-entry-notification.surges-entry.svc.cluster.local,processing,notification,localhost,127.0.0.1,::1"

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "gencerts: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("gencerts", flag.ContinueOnError)
	outDir := fs.String("out-dir", ".", "output directory for ca.crt, tls.crt, and tls.key")
	hosts := fs.String("hosts", defaultHosts, "comma-separated DNS names and IP addresses for certificate SANs")
	if err := fs.Parse(args); err != nil {
		return err
	}

	dnsNames, ipAddrs, err := parseHosts(*hosts)
	if err != nil {
		return err
	}

	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		return fmt.Errorf("create output directory %q: %w", *outDir, err)
	}

	now := time.Now().UTC()
	caKey, caCert, caDER, err := createCA(now)
	if err != nil {
		return fmt.Errorf("generate CA: %w", err)
	}

	leafKeyDER, leafCertDER, err := createLeafCert(now, caCert, caKey, dnsNames, ipAddrs)
	if err != nil {
		return fmt.Errorf("generate leaf certificate: %w", err)
	}

	if err := writePEM(filepath.Join(*outDir, "ca.crt"), "CERTIFICATE", caDER, 0o644); err != nil {
		return err
	}
	if err := writePEM(filepath.Join(*outDir, "tls.crt"), "CERTIFICATE", leafCertDER, 0o644); err != nil {
		return err
	}
	if err := writePEM(filepath.Join(*outDir, "tls.key"), "EC PRIVATE KEY", leafKeyDER, 0o600); err != nil {
		return err
	}

	return nil
}

func parseHosts(raw string) ([]string, []net.IP, error) {
	var dnsNames []string
	var ipAddrs []net.IP

	for _, part := range strings.Split(raw, ",") {
		host := strings.TrimSpace(part)
		if host == "" {
			continue
		}
		if ip := net.ParseIP(host); ip != nil {
			ipAddrs = append(ipAddrs, ip)
		} else {
			dnsNames = append(dnsNames, host)
		}
	}

	if len(dnsNames) == 0 && len(ipAddrs) == 0 {
		return nil, nil, errors.New("at least one host or IP must be specified via -hosts")
	}
	return dnsNames, ipAddrs, nil
}

func randomSerial() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	serial, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return nil, err
	}
	if serial.Sign() == 0 {
		return big.NewInt(1), nil
	}
	return serial, nil
}

func createCA(now time.Time) (*ecdsa.PrivateKey, *x509.Certificate, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, nil, err
	}
	serial, err := randomSerial()
	if err != nil {
		return nil, nil, nil, err
	}

	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   "surges-entry-ca",
			Organization: []string{"SurgesEntry"},
		},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(10 * 365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, nil, nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, nil, err
	}
	return key, cert, der, nil
}

func createLeafCert(now time.Time, caCert *x509.Certificate, caKey *ecdsa.PrivateKey, dnsNames []string, ipAddrs []net.IP) ([]byte, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	serial, err := randomSerial()
	if err != nil {
		return nil, nil, err
	}

	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   "surges-entry-service",
			Organization: []string{"SurgesEntry"},
		},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  false,
		DNSNames:              dnsNames,
		IPAddresses:           ipAddrs,
	}

	certDER, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
	if err != nil {
		return nil, nil, err
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, nil, err
	}
	return keyDER, certDER, nil
}

func writePEM(path, blockType string, der []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".tmp-pem-*")
	if err != nil {
		return fmt.Errorf("create temp PEM in %q: %w", dir, err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := pem.Encode(tmp, &pem.Block{Type: blockType, Bytes: der}); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("encode PEM %q: %w", path, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync PEM %q: %w", path, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close PEM %q: %w", path, err)
	}
	if err := os.Chmod(tmpPath, mode); err != nil {
		return fmt.Errorf("chmod PEM %q: %w", path, err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("rename PEM %q: %w", path, err)
	}
	cleanup = false
	return nil
}
