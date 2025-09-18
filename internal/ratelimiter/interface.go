// internal/ratelimiter/interface.go
package ratelimiter

import (
    "context"
    "github.com/yourusername/distributed-rate-limiter/pkg/models"
)

// RateLimiter defines the core rate limiting interface
type RateLimiter interface {
    // Acquire attempts to acquire tokens
    Acquire(ctx context.Context, req *models.AcquireRequest) (*models.AcquireResponse, error)
    
    // Status returns current rate limit status
    Status(ctx context.Context, key string) (*models.RateLimitStatus, error)
    
    // Reset resets the rate limit for a key
    Reset(ctx context.Context, key string) error
    
    // Configure updates configuration for a key
    Configure(ctx context.Context, config *models.RateLimitConfig) error
}

// Storage defines the storage backend interface
type Storage interface {
    // Get retrieves current state for a key
    Get(ctx context.Context, key string) (map[string]interface{}, error)
    
    // Set updates state for a key
    Set(ctx context.Context, key string, data map[string]interface{}) error
    
    // Increment atomically increments a counter
    Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error)
    
    // Delete removes a key
    Delete(ctx context.Context, key string) error
    
    // ExecuteLuaScript executes a Lua script (for Redis)
    ExecuteLuaScript(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error)
    
    // Ping checks if storage is available
    Ping(ctx context.Context) error
}