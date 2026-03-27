// internal/auth/jwt_test.go
package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"testing"
	"time"
)

func TestGenerateAndValidateToken(t *testing.T) {
	svc := NewJWTService("test-secret-key", "streamflow", 60)
	user := &User{Username: "admin", Password: "admin123", Role: "admin"}

	token, err := svc.GenerateToken(user)
	if err != nil {
		t.Fatalf("GenerateToken: %v", err)
	}
	if token == "" {
		t.Fatal("empty token")
	}

	claims, err := svc.ValidateToken(token)
	if err != nil {
		t.Fatalf("ValidateToken: %v", err)
	}
	if claims.Sub != "admin" {
		t.Errorf("Sub = %q, want admin", claims.Sub)
	}
	if claims.Role != "admin" {
		t.Errorf("Role = %q, want admin", claims.Role)
	}
}

func TestExpiredToken(t *testing.T) {
	svc := NewJWTService("secret", "test", 60)

	// Manually create an expired token by crafting claims with past expiry
	header := Header{Alg: "HS256", Typ: "JWT"}
	claims := Claims{
		Sub:  "u",
		Role: "viewer",
		Iat:  time.Now().Add(-2 * time.Hour).Unix(),
		Exp:  time.Now().Add(-1 * time.Hour).Unix(), // expired 1 hour ago
		Iss:  "test",
	}

	headerJSON, _ := json.Marshal(header)
	claimsJSON, _ := json.Marshal(claims)

	headerB64 := base64.RawURLEncoding.EncodeToString(headerJSON)
	claimsB64 := base64.RawURLEncoding.EncodeToString(claimsJSON)

	signingInput := headerB64 + "." + claimsB64

	// Use the same signing method
	mac := hmac.New(sha256.New, []byte("secret"))
	mac.Write([]byte(signingInput))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))

	token := signingInput + "." + sig

	_, err := svc.ValidateToken(token)
	if err != ErrTokenExpired {
		t.Errorf("expected ErrTokenExpired, got %v", err)
	}
}

func TestInvalidToken(t *testing.T) {
	svc := NewJWTService("secret", "test", 60)

	_, err := svc.ValidateToken("not.a.valid.token")
	if err == nil {
		t.Error("expected error for invalid token")
	}

	_, err = svc.ValidateToken("aaa.bbb.ccc")
	if err == nil {
		t.Error("expected error for tampered token")
	}
}

func TestUserStoreAuthenticate(t *testing.T) {
	store := NewUserStore()

	u, err := store.Authenticate("admin", "admin123")
	if err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	if u.Role != "admin" {
		t.Errorf("Role = %q", u.Role)
	}

	_, err = store.Authenticate("admin", "wrong")
	if err != ErrInvalidCredentials {
		t.Errorf("expected ErrInvalidCredentials, got %v", err)
	}

	_, err = store.Authenticate("nonexistent", "pass")
	if err != ErrInvalidCredentials {
		t.Errorf("expected ErrInvalidCredentials, got %v", err)
	}
}
