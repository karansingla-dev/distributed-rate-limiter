// internal/middleware/auth.go
package middleware

import (
    "context"
    "net/http"
    "strings"
    
    "github.com/golang-jwt/jwt/v5"
)

type contextKey string

const (
    UserContextKey contextKey = "user"
)

// AuthMiddleware handles JWT authentication
type AuthMiddleware struct {
    secretKey []byte
    skipper   func(r *http.Request) bool
}

// NewAuthMiddleware creates new auth middleware
func NewAuthMiddleware(secret string) *AuthMiddleware {
    return &AuthMiddleware{
        secretKey: []byte(secret),
        skipper: func(r *http.Request) bool {
            // Skip auth for health and metrics endpoints
            path := r.URL.Path
            return path == "/health" || path == "/metrics"
        },
    }
}

// Middleware wraps HTTP handler with authentication
func (am *AuthMiddleware) Middleware(next http.HandlerFunc) http.HandlerFunc {
    return func(w http.ResponseWriter, r *http.Request) {
        // Skip authentication if configured
        if am.skipper != nil && am.skipper(r) {
            next(w, r)
            return
        }
        
        // Extract token from Authorization header
        authHeader := r.Header.Get("Authorization")
        if authHeader == "" {
            http.Error(w, "missing authorization header", http.StatusUnauthorized)
            return
        }
        
        // Parse Bearer token
        parts := strings.Split(authHeader, " ")
        if len(parts) != 2 || parts[0] != "Bearer" {
            http.Error(w, "invalid authorization header", http.StatusUnauthorized)
            return
        }
        
        tokenString := parts[1]
        
        // Parse and validate JWT
        token, err := jwt.Parse(tokenString, func(token *jwt.Token) (interface{}, error) {
            // Verify signing method
            if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok {
                return nil, jwt.ErrSignatureInvalid
            }
            return am.secretKey, nil
        })
        
        if err != nil || !token.Valid {
            http.Error(w, "invalid token", http.StatusUnauthorized)
            return
        }
        
        // Extract claims
        claims, ok := token.Claims.(jwt.MapClaims)
        if !ok {
            http.Error(w, "invalid token claims", http.StatusUnauthorized)
            return
        }
        
        // Add user info to context
        userID, _ := claims["sub"].(string)
        ctx := context.WithValue(r.Context(), UserContextKey, userID)
        
        next(w, r.WithContext(ctx))
    }
}

// GetUserID extracts user ID from context
func GetUserID(ctx context.Context) string {
    userID, _ := ctx.Value(UserContextKey).(string)
    return userID
}