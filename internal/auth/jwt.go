// internal/auth/jwt.go
package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// ============================================================================
// Errors
// ============================================================================

var (
	ErrInvalidCredentials = errors.New("invalid username or password")
	ErrTokenExpired       = errors.New("token has expired")
	ErrInvalidToken       = errors.New("invalid token")
	ErrMissingToken       = errors.New("missing authorization token")
)

// ============================================================================
// JWT Types
// ============================================================================

// Header represents a JWT header.
type Header struct {
	Alg string `json:"alg"`
	Typ string `json:"typ"`
}

// Claims represents JWT claims.
type Claims struct {
	Sub      string `json:"sub"`                 // Subject (username)
	Role     string `json:"role"`                // User role
	Iat      int64  `json:"iat"`                 // Issued at
	Exp      int64  `json:"exp"`                 // Expiration
	Iss      string `json:"iss,omitempty"`       // Issuer
}

// TokenResponse is sent back to the client after successful login.
type TokenResponse struct {
	Token     string `json:"token"`
	ExpiresIn int64  `json:"expires_in"`
	Username  string `json:"username"`
	Role      string `json:"role"`
}

// LoginRequest represents the login payload.
type LoginRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

// ============================================================================
// User Store (in-memory, hardcoded for demo)
// ============================================================================

// User represents a registered user.
type User struct {
	Username string
	Password string // plain-text for demo only
	Role     string
}

// UserStore holds registered users.
type UserStore struct {
	mu    sync.RWMutex
	users map[string]*User
}

// NewUserStore creates a store pre-loaded with demo users.
func NewUserStore() *UserStore {
	return &UserStore{
		users: map[string]*User{
			"admin": {Username: "admin", Password: "admin123", Role: "admin"},
			"user":  {Username: "user", Password: "user123", Role: "viewer"},
		},
	}
}

// Authenticate checks credentials and returns the user if valid.
func (s *UserStore) Authenticate(username, password string) (*User, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	u, ok := s.users[username]
	if !ok || u.Password != password {
		return nil, ErrInvalidCredentials
	}
	return u, nil
}

// ============================================================================
// JWT Service
// ============================================================================

// JWTService handles token creation and validation.
type JWTService struct {
	secret     []byte
	issuer     string
	expiryMins int
}

// NewJWTService creates a new JWT service.
func NewJWTService(secret, issuer string, expiryMins int) *JWTService {
	if expiryMins <= 0 {
		expiryMins = 60
	}
	return &JWTService{
		secret:     []byte(secret),
		issuer:     issuer,
		expiryMins: expiryMins,
	}
}

// GenerateToken creates a signed JWT for the given user.
func (j *JWTService) GenerateToken(user *User) (string, error) {
	now := time.Now()

	header := Header{Alg: "HS256", Typ: "JWT"}
	claims := Claims{
		Sub:  user.Username,
		Role: user.Role,
		Iat:  now.Unix(),
		Exp:  now.Add(time.Duration(j.expiryMins) * time.Minute).Unix(),
		Iss:  j.issuer,
	}

	headerJSON, _ := json.Marshal(header)
	claimsJSON, _ := json.Marshal(claims)

	headerB64 := base64.RawURLEncoding.EncodeToString(headerJSON)
	claimsB64 := base64.RawURLEncoding.EncodeToString(claimsJSON)

	signingInput := headerB64 + "." + claimsB64
	signature := j.sign(signingInput)

	return signingInput + "." + signature, nil
}

// ValidateToken parses and validates a JWT, returning its claims.
func (j *JWTService) ValidateToken(tokenStr string) (*Claims, error) {
	parts := strings.SplitN(tokenStr, ".", 3)
	if len(parts) != 3 {
		return nil, ErrInvalidToken
	}

	// Verify signature
	signingInput := parts[0] + "." + parts[1]
	expectedSig := j.sign(signingInput)
	if !hmac.Equal([]byte(parts[2]), []byte(expectedSig)) {
		return nil, ErrInvalidToken
	}

	// Decode claims
	claimsJSON, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, fmt.Errorf("failed to decode claims: %w", err)
	}

	var claims Claims
	if err := json.Unmarshal(claimsJSON, &claims); err != nil {
		return nil, fmt.Errorf("failed to parse claims: %w", err)
	}

	// Check expiry
	if time.Now().Unix() > claims.Exp {
		return nil, ErrTokenExpired
	}

	return &claims, nil
}

// ExpiryMinutes returns the configured token expiry in minutes.
func (j *JWTService) ExpiryMinutes() int {
	return j.expiryMins
}

// sign produces an HMAC-SHA256 signature encoded as base64 URL-safe.
func (j *JWTService) sign(input string) string {
	mac := hmac.New(sha256.New, j.secret)
	mac.Write([]byte(input))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}
