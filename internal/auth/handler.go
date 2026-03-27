// internal/auth/handler.go
package auth

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/rs/zerolog/log"
)

// Handler provides HTTP handlers for authentication endpoints.
type Handler struct {
	jwt   *JWTService
	users *UserStore
}

// NewHandler creates a new auth handler.
func NewHandler(jwt *JWTService, users *UserStore) *Handler {
	return &Handler{jwt: jwt, users: users}
}

// RegisterRoutes registers auth routes on the given mux.
func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/auth/login", h.handleLogin)
	mux.HandleFunc("/auth/validate", h.handleValidate)
}

// handleLogin processes POST /auth/login
func (h *Handler) handleLogin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}

	var req LoginRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request body"})
		return
	}

	user, err := h.users.Authenticate(req.Username, req.Password)
	if err != nil {
		log.Warn().Str("username", req.Username).Msg("Failed login attempt")
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid credentials"})
		return
	}

	token, err := h.jwt.GenerateToken(user)
	if err != nil {
		log.Error().Err(err).Msg("Failed to generate token")
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "token generation failed"})
		return
	}

	log.Info().Str("username", user.Username).Str("role", user.Role).Msg("User logged in")

	writeJSON(w, http.StatusOK, TokenResponse{
		Token:     token,
		ExpiresIn: int64(h.jwt.ExpiryMinutes()) * 60,
		Username:  user.Username,
		Role:      user.Role,
	})
}

// handleValidate processes GET /auth/validate (checks Bearer token)
func (h *Handler) handleValidate(w http.ResponseWriter, r *http.Request) {
	token := extractBearerToken(r)
	if token == "" {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "missing token"})
		return
	}

	claims, err := h.jwt.ValidateToken(token)
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": err.Error()})
		return
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"valid":    true,
		"username": claims.Sub,
		"role":     claims.Role,
		"exp":      claims.Exp,
	})
}

// ============================================================================
// Auth Middleware
// ============================================================================

// Middleware returns an HTTP middleware that requires a valid JWT.
func (h *Handler) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		
		// Exempt public routes and static assets
		if isPublicRoute(path) {
			next.ServeHTTP(w, r)
			return
		}

		token := extractBearerToken(r)
		// Check cookie if header is missing (for page navigations)
		if token == "" {
			if cookie, err := r.Cookie("sf_token"); err == nil {
				token = cookie.Value
			}
		}

		// Also check query param (for WebSocket connections)
		if token == "" {
			token = r.URL.Query().Get("token")
		}

		if token == "" {
			// If requesting a protected route without a token, return 401
			// Frontend will handle redirect to /login
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "authentication required"})
			return
		}

		claims, err := h.jwt.ValidateToken(token)
		if err != nil {
			// Invalid/expired token
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": err.Error()})
			return
		}

		// Set claims in header for downstream handlers
		r.Header.Set("X-Auth-User", claims.Sub)
		r.Header.Set("X-Auth-Role", claims.Role)

		next.ServeHTTP(w, r)
	})
}

// ============================================================================
// Helpers
// ============================================================================

func isPublicRoute(path string) bool {
	// Auth endpoints
	if strings.HasPrefix(path, "/auth/") {
		return true
	}
	
	// Health checks
	if path == "/health" || strings.HasPrefix(path, "/health/") {
		return true
	}
	
	// Login page
	if path == "/login" || path == "/login.html" {
		return true
	}
	
	// Static assets (CSS, JS, images, fonts, etc)
	staticExts := []string{".css", ".js", ".png", ".jpg", ".jpeg", ".gif", ".svg", ".ico", ".woff", ".woff2", ".ttf", ".eot", ".json"}
	for _, ext := range staticExts {
		if strings.HasSuffix(path, ext) {
			return true
		}
	}
	
	return false
}

func extractBearerToken(r *http.Request) string {
	auth := r.Header.Get("Authorization")
	if strings.HasPrefix(auth, "Bearer ") {
		return strings.TrimPrefix(auth, "Bearer ")
	}
	return ""
}

func writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}
