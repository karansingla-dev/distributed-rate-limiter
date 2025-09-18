// internal/handlers/handlers.go
package handlers

import (
    "encoding/json"
    "net/http"
    "time"
    
    "github.com/yourusername/distributed-rate-limiter/internal/middleware"
    "github.com/yourusername/distributed-rate-limiter/internal/ratelimiter"
    "github.com/yourusername/distributed-rate-limiter/pkg/models"
)

// Handler manages HTTP endpoints
type Handler struct {
    limiter ratelimiter.RateLimiter
    config  map[string]*models.RateLimitConfig
}

// NewHandler creates a new handler
func NewHandler(limiter ratelimiter.RateLimiter) *Handler {
    return &Handler{
        limiter: limiter,
        config:  make(map[string]*models.RateLimitConfig),
    }
}

// HandleAcquire handles token acquisition requests
func (h *Handler) HandleAcquire(w http.ResponseWriter, r *http.Request) {
    if r.Method != http.MethodPost {
        http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
        return
    }
    
    // Parse request
    var req models.AcquireRequest
    if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
        http.Error(w, "invalid request body", http.StatusBadRequest)
        return
    }
    
    // Use user ID from context if key not provided
    if req.Key == "" {
        userID := middleware.GetUserID(r.Context())
        if userID == "" {
            http.Error(w, "key required", http.StatusBadRequest)
            return
        }
        req.Key = userID
    }
    
    // Set defaults
    if req.Tokens <= 0 {
        req.Tokens = 1
    }
    
    // Acquire tokens
    resp, err := h.limiter.Acquire(r.Context(), &req)
    if err != nil {
        if err == models.ErrRateLimitExceeded {
            w.Header().Set("X-RateLimit-Limit", "1000")
            w.Header().Set("X-RateLimit-Remaining", "0")
            w.Header().Set("X-RateLimit-Reset", resp.RefillTime.Format(time.RFC3339))
            w.Header().Set("Retry-After", resp.RetryAfter.String())
            
            w.WriteHeader(http.StatusTooManyRequests)
            json.NewEncoder(w).Encode(map[string]interface{}{
                "error":       "rate limit exceeded",
                "retry_after": resp.RetryAfter.Seconds(),
            })
            return
        }
        
        http.Error(w, err.Error(), http.StatusInternalServerError)
        return
    }
    
    // Set rate limit headers
    w.Header().Set("X-RateLimit-Limit", "1000")
    w.Header().Set("X-RateLimit-Remaining", fmt.Sprintf("%d", resp.TokensLeft))
    w.Header().Set("X-RateLimit-Reset", resp.RefillTime.Format(time.RFC3339))
    
    // Return response
    w.Header().Set("Content-Type", "application/json")
    json.NewEncoder(w).Encode(resp)
}

// HandleStatus returns rate limit status
func (h *Handler) HandleStatus(w http.ResponseWriter, r *http.Request) {
    if r.Method != http.MethodGet {
        http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
        return
    }
    
    key := r.URL.Query().Get("key")
    if key == "" {
        userID := middleware.GetUserID(r.Context())
        if userID == "" {
            http.Error(w, "key required", http.StatusBadRequest)
            return
        }
        key = userID
    }
    
    status, err := h.limiter.Status(r.Context(), key)
    if err != nil {
        http.Error(w, err.Error(), http.StatusInternalServerError)
        return
    }
    
    w.Header().Set("Content-Type", "application/json")
    json.NewEncoder(w).Encode(status)
}

// HandleHealth returns service health status
func (h *Handler) HandleHealth(w http.ResponseWriter, r *http.Request) {
    // TODO: Check Redis connectivity
    w.Header().Set("Content-Type", "application/json")
    json.NewEncoder(w).Encode(map[string]string{
        "status": "healthy",
        "time":   time.Now().Format(time.RFC3339),
    })
}