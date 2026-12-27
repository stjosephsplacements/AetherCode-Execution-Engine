package gateway

import (
	"net/http"
	"net/url"
	"sort"
	"strings"
)

type CORSMiddleware struct {
	allowedOrigins map[string]bool
}

func NewCORS(origins string) *CORSMiddleware {
	allowed := map[string]bool{}
	for _, o := range strings.Split(origins, ",") {
		o = strings.TrimSpace(o)
		if o != "" {
			allowed[o] = true
		}
	}
	return &CORSMiddleware{allowedOrigins: allowed}
}

// OriginPatterns returns each allowed origin as scheme://host[:port], the form
// the WebSocket handshake matches an Origin header against. It lets the
// /api/v1/ws upgrade accept exactly the browser origins that
// AC_CORS_ALLOWED_ORIGINS already allows over HTTP, instead of the handshake
// library's same-origin default. The scheme is part of the pattern on purpose:
// the handshake matches a bare host whatever its scheme, so http:// would be
// accepted where only https:// is configured.
//
// Entries that are not absolute origins (no scheme or no host, such as the bare
// "*" this middleware already treats as a literal origin) contribute no pattern.
// Neither do hosts with wildcards: over HTTP they match nothing, here they would match every site.
func (c *CORSMiddleware) OriginPatterns() []string {
	patterns := make([]string, 0, len(c.allowedOrigins))
	for origin := range c.allowedOrigins {
		u, err := url.Parse(origin)
		if err != nil || u.Scheme == "" || u.Host == "" || strings.ContainsAny(u.Host, `*?[\`) {
			continue
		}
		patterns = append(patterns, u.Scheme+"://"+u.Host)
	}
	sort.Strings(patterns) // map order is random; keep the handshake's allowlist stable
	return patterns
}

func (c *CORSMiddleware) Wrap(next http.Handler) http.Handler {
	if len(c.allowedOrigins) == 0 {
		return next
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		allowed := origin != "" && c.allowedOrigins[origin]

		if allowed {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
			w.Header().Set("Access-Control-Max-Age", "86400")
			w.Header().Set("Vary", "Origin")
		}

		if r.Method == http.MethodOptions && allowed {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		next.ServeHTTP(w, r)
	})
}
