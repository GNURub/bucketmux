package httpserver

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/gnurub/bucketmux/internal/admin"
	"github.com/gnurub/bucketmux/internal/app"
	"github.com/gnurub/bucketmux/internal/gateway"
)

func NewHTTPHandler(svc *app.Service) http.Handler {
	health := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "time": time.Now().UTC().Format(time.RFC3339)})
	}
	ready := func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		report, err := svc.Readiness(ctx)
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(report)
	}
	metrics := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write([]byte(svc.PrometheusMetrics(r.Context())))
	}
	uppy := gateway.NewUppyHandler(svc)
	s3 := gateway.NewHandler(svc)
	var adminHandler http.Handler
	if svc.Config.Admin.Enabled {
		adminHandler = admin.NewHandler(svc)
	}
	// http.ServeMux is not used: it redirects paths holding "//", "." or "..",
	// which are ordinary characters of an object key. Service routes match
	// literally, every handler authenticates its own requests, and everything
	// else is S3.
	return securityHeaders(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch path := r.URL.Path; {
		case path == "/healthz":
			health(w, r)
		case path == "/readyz":
			ready(w, r)
		case path == "/metrics":
			metrics(w, r)
		case path == "/uppy/s3":
			http.Redirect(w, r, "/uppy/s3/", http.StatusTemporaryRedirect)
		case strings.HasPrefix(path, "/uppy/s3/"):
			uppy.ServeHTTP(w, r)
		case adminHandler != nil && (path == "/admin" || strings.HasPrefix(path, "/admin/")):
			adminHandler.ServeHTTP(w, r)
		default:
			s3.ServeHTTP(w, r)
		}
	}))
}

func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Permissions-Policy", "camera=(), microphone=(), geolocation=()")
		// The admin UI also loads htmx, pinned to one file and checked by the
		// integrity attribute of its tag. S3 responses replace this policy with a
		// sandbox.
		scripts := "'self' 'unsafe-inline'"
		if r.URL.Path == "/admin" || strings.HasPrefix(r.URL.Path, "/admin/") {
			scripts += " " + admin.HTMXScriptURL
		}
		w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src "+scripts+"; style-src 'self' 'unsafe-inline'; img-src 'self' data: https://cdn.jsdelivr.net; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'")
		if r.TLS != nil || r.Header.Get("X-Forwarded-Proto") == "https" {
			w.Header().Set("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
		}
		next.ServeHTTP(w, r)
	})
}
