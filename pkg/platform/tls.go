package platform

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

func loadCertPool(caFile string) (*x509.CertPool, error) {
	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read CA certificate %q: %w", caFile, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("parse CA certificate %q: no valid PEM certificates found", caFile)
	}
	return pool, nil
}

type certReloader struct {
	certFile string
	keyFile  string
	logger   *slog.Logger

	mu       sync.RWMutex
	cert     *tls.Certificate
	certMod  time.Time
	certSize int64
	keyMod   time.Time
	keySize  int64
}

func newCertReloader(certFile, keyFile string, logger *slog.Logger) (*certReloader, error) {
	r := &certReloader{
		certFile: certFile,
		keyFile:  keyFile,
		logger:   logger,
	}
	if err := r.reloadLocked(); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *certReloader) reloadLocked() error {
	certStat, err := os.Stat(r.certFile)
	if err != nil {
		return err
	}
	keyStat, err := os.Stat(r.keyFile)
	if err != nil {
		return err
	}
	pair, err := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if err != nil {
		return err
	}
	r.cert = &pair
	r.certMod = certStat.ModTime()
	r.certSize = certStat.Size()
	r.keyMod = keyStat.ModTime()
	r.keySize = keyStat.Size()
	return nil
}

func (r *certReloader) currentCert() (*tls.Certificate, error) {
	certStat, certErr := os.Stat(r.certFile)
	keyStat, keyErr := os.Stat(r.keyFile)

	r.mu.RLock()
	cached := r.cert
	unchanged := certErr == nil && keyErr == nil &&
		certStat.ModTime().Equal(r.certMod) && certStat.Size() == r.certSize &&
		keyStat.ModTime().Equal(r.keyMod) && keyStat.Size() == r.keySize
	r.mu.RUnlock()

	if unchanged && cached != nil {
		return cached, nil
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.reloadLocked(); err != nil {
		if r.cert != nil {
			if r.logger != nil {
				r.logger.Warn("failed to reload TLS key pair; continuing with cached certificate", "error", err)
			}
			return r.cert, nil
		}
		return nil, err
	}
	return r.cert, nil
}

func (r *certReloader) getCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	return r.currentCert()
}

func (r *certReloader) getClientCertificate(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
	return r.currentCert()
}

// LoadServerTLSOptionsFromEnv loads TLS 1.3 (and optional mTLS) server options from env.
// It fails closed unless ALLOW_INSECURE_GRPC=true is set with no cert/key configured.
func LoadServerTLSOptionsFromEnv(logger *slog.Logger) ([]grpc.ServerOption, error) {
	certFile := strings.TrimSpace(os.Getenv("GRPC_TLS_CERT_FILE"))
	keyFile := strings.TrimSpace(os.Getenv("GRPC_TLS_KEY_FILE"))
	caFile := strings.TrimSpace(os.Getenv("GRPC_TLS_CA_FILE"))
	allowInsecure := os.Getenv("ALLOW_INSECURE_GRPC") == "true"

	if (certFile == "") != (keyFile == "") {
		return nil, errors.New("both GRPC_TLS_CERT_FILE and GRPC_TLS_KEY_FILE must be set together")
	}
	if certFile == "" {
		if caFile != "" {
			return nil, errors.New("GRPC_TLS_CA_FILE cannot be set without GRPC_TLS_CERT_FILE and GRPC_TLS_KEY_FILE")
		}
		if allowInsecure {
			if logger != nil {
				logger.Warn("ALLOW_INSECURE_GRPC=true: running gRPC server without TLS")
			}
			return nil, nil
		}
		return nil, errors.New("GRPC_TLS_CERT_FILE and GRPC_TLS_KEY_FILE must be set unless ALLOW_INSECURE_GRPC=true")
	}

	reloader, err := newCertReloader(certFile, keyFile, logger)
	if err != nil {
		return nil, fmt.Errorf("load server TLS key pair: %w", err)
	}

	tlsCfg := &tls.Config{
		GetCertificate: reloader.getCertificate,
		MinVersion:     tls.VersionTLS13,
	}

	if caFile != "" {
		pool, err := loadCertPool(caFile)
		if err != nil {
			return nil, err
		}
		tlsCfg.ClientCAs = pool
		tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
	}

	return []grpc.ServerOption{grpc.Creds(credentials.NewTLS(tlsCfg))}, nil
}

// LoadClientTLSOptionsFromEnv loads TLS 1.3 (and optional mTLS) client dial credentials from env.
// It fails closed unless ALLOW_INSECURE_GRPC=true is set with GRPC_TLS_CA_FILE unset.
func LoadClientTLSOptionsFromEnv(logger *slog.Logger) (grpc.DialOption, error) {
	caFile := strings.TrimSpace(os.Getenv("GRPC_TLS_CA_FILE"))
	certFile := strings.TrimSpace(os.Getenv("GRPC_TLS_CERT_FILE"))
	keyFile := strings.TrimSpace(os.Getenv("GRPC_TLS_KEY_FILE"))
	serverName := strings.TrimSpace(os.Getenv("GRPC_TLS_SERVER_NAME"))
	allowInsecure := os.Getenv("ALLOW_INSECURE_GRPC") == "true"

	if (certFile == "") != (keyFile == "") {
		return nil, errors.New("both GRPC_TLS_CERT_FILE and GRPC_TLS_KEY_FILE must be set together")
	}

	if caFile == "" {
		if certFile != "" || keyFile != "" || serverName != "" {
			return nil, errors.New("GRPC_TLS_CA_FILE must be set when GRPC_TLS_CERT_FILE, GRPC_TLS_KEY_FILE, or GRPC_TLS_SERVER_NAME is configured")
		}
		if allowInsecure {
			if logger != nil {
				logger.Warn("ALLOW_INSECURE_GRPC=true: dialing gRPC server without TLS")
			}
			return grpc.WithTransportCredentials(insecure.NewCredentials()), nil
		}
		return nil, errors.New("GRPC_TLS_CA_FILE must be set unless ALLOW_INSECURE_GRPC=true")
	}

	pool, err := loadCertPool(caFile)
	if err != nil {
		return nil, err
	}

	tlsCfg := &tls.Config{
		RootCAs:    pool,
		MinVersion: tls.VersionTLS13,
		ServerName: serverName,
	}

	if certFile != "" && keyFile != "" {
		reloader, err := newCertReloader(certFile, keyFile, logger)
		if err != nil {
			return nil, fmt.Errorf("load client TLS key pair: %w", err)
		}
		tlsCfg.GetClientCertificate = reloader.getClientCertificate
	}

	return grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)), nil
}
