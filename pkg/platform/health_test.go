package platform

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestNewHealthServer(t *testing.T) {
	t.Run("configures expected address and timeouts", func(t *testing.T) {
		srv := NewHealthServer("8081", nil, nil)
		if srv.Addr != ":8081" {
			t.Fatalf("expected Addr :8081, got %q", srv.Addr)
		}
		if srv.ReadHeaderTimeout != 3*time.Second {
			t.Fatalf("expected ReadHeaderTimeout 3s, got %v", srv.ReadHeaderTimeout)
		}
		if srv.ReadTimeout != 5*time.Second {
			t.Fatalf("expected ReadTimeout 5s, got %v", srv.ReadTimeout)
		}
		if srv.WriteTimeout != 5*time.Second {
			t.Fatalf("expected WriteTimeout 5s, got %v", srv.WriteTimeout)
		}
		if srv.IdleTimeout != 30*time.Second {
			t.Fatalf("expected IdleTimeout 30s, got %v", srv.IdleTimeout)
		}
	})

	t.Run("livez and readyz endpoints", func(t *testing.T) {
		live := true
		var readyErr error
		var gotReadyCtx context.Context

		srv := NewHealthServer("8080",
			func() bool { return live },
			func(ctx context.Context) error {
				gotReadyCtx = ctx
				return readyErr
			},
		)

		// /livez ok
		req := httptest.NewRequest(http.MethodGet, "/livez", nil)
		rec := httptest.NewRecorder()
		srv.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
			t.Fatalf("expected 200 ok for /livez, got %d %q", rec.Code, rec.Body.String())
		}

		// /livez unhealthy
		live = false
		rec = httptest.NewRecorder()
		srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/livez", nil))
		if rec.Code != http.StatusServiceUnavailable || rec.Body.String() != "unhealthy" {
			t.Fatalf("expected 503 unhealthy for /livez, got %d %q", rec.Code, rec.Body.String())
		}

		// /readyz ok
		rec = httptest.NewRecorder()
		srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
			t.Fatalf("expected 200 ok for /readyz, got %d %q", rec.Code, rec.Body.String())
		}
		if gotReadyCtx == nil {
			t.Fatal("expected request context passed to readyFn")
		}

		// /readyz not ready
		readyErr = errors.New("dependency down")
		rec = httptest.NewRecorder()
		srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if rec.Code != http.StatusServiceUnavailable || rec.Body.String() != "not ready" {
			t.Fatalf("expected 503 not ready for /readyz, got %d %q", rec.Code, rec.Body.String())
		}
	})

	t.Run("nil callbacks default to healthy and do not expose /healthz", func(t *testing.T) {
		srv := NewHealthServer("8080", nil, nil)

		for _, path := range []string{"/livez", "/readyz"} {
			rec := httptest.NewRecorder()
			srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
			if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
				t.Fatalf("%s: expected 200 ok, got %d %q", path, rec.Code, rec.Body.String())
			}
		}

		rec := httptest.NewRecorder()
		srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		if rec.Code != http.StatusNotFound {
			t.Fatalf("expected 404 for /healthz, got %d", rec.Code)
		}
	})
}

func TestStartAndShutdownHealthServer(t *testing.T) {
	t.Run("binds synchronously, serves probes, and shuts down cleanly", func(t *testing.T) {
		srv := NewHealthServer("0", func() bool { return true }, nil)
		srv.Addr = "127.0.0.1:0"
		errCh := make(chan error, 1)
		if err := StartHealthServer(srv, errCh, testDiscardLogger()); err != nil {
			t.Fatalf("StartHealthServer failed: %v", err)
		}
		defer ShutdownHealthServer(srv, time.Second, testDiscardLogger())

		resp, err := http.Get("http://" + srv.Addr + "/livez")
		if err != nil {
			t.Fatalf("GET /livez failed: %v", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200, got %d", resp.StatusCode)
		}

		select {
		case err := <-errCh:
			t.Fatalf("unexpected background serve error: %v", err)
		default:
		}
	})

	t.Run("fails synchronously on port conflict", func(t *testing.T) {
		occupied, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer occupied.Close()

		srv := NewHealthServer("0", nil, nil)
		srv.Addr = occupied.Addr().String()
		if err := StartHealthServer(srv, make(chan error, 1), testDiscardLogger()); err == nil {
			ShutdownHealthServer(srv, time.Second, testDiscardLogger())
			t.Fatal("expected StartHealthServer to fail synchronously on occupied port")
		}
	})
}
