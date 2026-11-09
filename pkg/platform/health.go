package platform

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"
)

// NewHealthServer creates an HTTP server exposing /livez and /readyz probe endpoints
// with bounded read/write/idle timeouts.
func NewHealthServer(port string, liveFn func() bool, readyFn func(context.Context) error) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/livez", func(w http.ResponseWriter, _ *http.Request) {
		if liveFn != nil && !liveFn() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("unhealthy"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if readyFn != nil && readyFn(r.Context()) != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("not ready"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	return &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
}

// StartHealthServer binds srv.Addr synchronously so port conflicts fail fast,
// updates srv.Addr with the bound address, and serves HTTP probes in the background.
// Runtime serve errors other than http.ErrServerClosed are reported to errCh.
func StartHealthServer(srv *http.Server, errCh chan<- error, logger *slog.Logger) error {
	if srv == nil {
		return errors.New("health http server is nil")
	}
	ln, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		return fmt.Errorf("bind health probe address %q: %w", srv.Addr, err)
	}
	srv.Addr = ln.Addr().String()

	go func() {
		if serveErr := srv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			if logger != nil {
				logger.Error("http health check server error", "error", serveErr)
			}
			if errCh != nil {
				select {
				case errCh <- serveErr:
				default:
				}
			}
		}
	}()
	return nil
}

// ShutdownHealthServer gracefully stops srv within timeout and forces Close on timeout/error.
func ShutdownHealthServer(srv *http.Server, timeout time.Duration, logger *slog.Logger) {
	if srv == nil {
		return
	}
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		if logger != nil {
			logger.Warn("graceful health server shutdown timed out; forcing close", "error", err)
		}
		_ = srv.Close()
	}
}
