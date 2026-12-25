package gateway

import (
	"net/http"
	"strconv"
	"strings"
)

// Default CORS policy values.
const (
	DefaultCORSMaxAge = 600
)

var (
	defaultCORSMethods = []string{http.MethodGet, http.MethodPost, http.MethodOptions}
	defaultCORSHeaders = []string{"Content-Type", "Authorization", "X-API-Key", "Idempotency-Key", "X-Request-Id"}
)

func (g *Gateway) corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		isPreflight := r.Method == http.MethodOptions &&
			origin != "" &&
			r.Header.Get("Access-Control-Request-Method") != ""

		if isPreflight {
			w.Header().Add("Vary", "Access-Control-Request-Method")
			w.Header().Add("Vary", "Access-Control-Request-Headers")
			if !g.originAllowed(origin) {
				writeError(w, http.StatusForbidden, "origin not allowed")
				return
			}
			reqMethod := r.Header.Get("Access-Control-Request-Method")
			if !g.methodAllowed(reqMethod) {
				w.Header().Set("Allow", strings.Join(g.cfg.AllowedMethods, ", "))
				writeError(w, http.StatusMethodNotAllowed, "method not allowed")
				return
			}
			g.setCORSHeaders(w, origin, true)
			w.WriteHeader(http.StatusNoContent)
			return
		}

		if origin != "" && g.originAllowed(origin) {
			g.setCORSHeaders(w, origin, false)
		}
		next.ServeHTTP(w, r)
	})
}

func (g *Gateway) originAllowed(origin string) bool {
	for _, allowed := range g.cfg.AllowedOrigins {
		if allowed == "*" || allowed == origin {
			return true
		}
	}
	return false
}

func (g *Gateway) methodAllowed(method string) bool {
	for _, m := range g.cfg.AllowedMethods {
		if strings.EqualFold(m, method) {
			return true
		}
	}
	return false
}

func (g *Gateway) setCORSHeaders(w http.ResponseWriter, origin string, preflight bool) {
	allowOrigin := origin
	for _, allowed := range g.cfg.AllowedOrigins {
		if allowed == "*" {
			allowOrigin = "*"
			break
		}
	}
	w.Header().Set("Access-Control-Allow-Origin", allowOrigin)
	w.Header().Add("Vary", "Origin")
	w.Header().Set("Access-Control-Allow-Methods", strings.Join(g.cfg.AllowedMethods, ", "))
	w.Header().Set("Access-Control-Allow-Headers", strings.Join(g.cfg.AllowedHeaders, ", "))
	if preflight && g.cfg.MaxAge > 0 {
		w.Header().Set("Access-Control-Max-Age", strconv.Itoa(g.cfg.MaxAge))
	}
}
