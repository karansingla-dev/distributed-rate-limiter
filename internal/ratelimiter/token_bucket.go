// internal/ratelimiter/token_bucket.go
package ratelimiter

import (
    "context"
    "fmt"
    "sync"
    "time"
    
    "github.com/yourusername/distributed-rate-limiter/pkg/models"
)

// TokenBucket implements the token bucket algorithm
type TokenBucket struct {
    mu         sync.RWMutex
    buckets    map[string]*bucket
    defaultCap int64
    defaultRate int64
}

type bucket struct {
    capacity   int64
    tokens     int64
    rate       int64      // tokens per second
    lastRefill time.Time
    mu         sync.Mutex
}

// NewTokenBucket creates a new token bucket rate limiter
func NewTokenBucket(defaultCapacity, defaultRate int64) *TokenBucket {
    return &TokenBucket{
        buckets:     make(map[string]*bucket),
        defaultCap:  defaultCapacity,
        defaultRate: defaultRate,
    }
}

// Acquire attempts to acquire tokens from the bucket
func (tb *TokenBucket) Acquire(ctx context.Context, req *models.AcquireRequest) (*models.AcquireResponse, error) {
    // Validate request
    if req.Key == "" {
        return nil, models.ErrInvalidKey
    }
    if req.Tokens <= 0 {
        req.Tokens = 1
    }
    
    // Get or create bucket
    b := tb.getBucket(req.Key)
    
    // Lock for modification
    b.mu.Lock()
    defer b.mu.Unlock()
    
    // Refill tokens based on time elapsed
    now := time.Now()
    b.refill(now)
    
    // Check if we have enough tokens
    if b.tokens >= req.Tokens {
        b.tokens -= req.Tokens
        return &models.AcquireResponse{
            Allowed:    true,
            TokensLeft: b.tokens,
            RefillTime: b.nextRefillTime(),
        }, nil
    }
    
    // Not enough tokens
    if req.Strict {
        // Calculate when tokens will be available
        tokensNeeded := req.Tokens - b.tokens
        timeToWait := time.Duration(float64(tokensNeeded)/float64(b.rate)) * time.Second
        
        return &models.AcquireResponse{
            Allowed:    false,
            TokensLeft: b.tokens,
            RefillTime: b.nextRefillTime(),
            RetryAfter: timeToWait,
        }, models.ErrRateLimitExceeded
    }
    
    // Partial acquisition (take what's available)
    availableTokens := b.tokens
    b.tokens = 0
    
    return &models.AcquireResponse{
        Allowed:    availableTokens > 0,
        TokensLeft: 0,
        RefillTime: b.nextRefillTime(),
        RetryAfter: time.Duration(float64(req.Tokens)/float64(b.rate)) * time.Second,
    }, nil
}

// refill adds tokens based on time elapsed
func (b *bucket) refill(now time.Time) {
    elapsed := now.Sub(b.lastRefill)
    tokensToAdd := int64(elapsed.Seconds() * float64(b.rate))
    
    if tokensToAdd > 0 {
        b.tokens = min(b.capacity, b.tokens+tokensToAdd)
        b.lastRefill = now
    }
}

// nextRefillTime calculates when the next refill will occur
func (b *bucket) nextRefillTime() time.Time {
    return b.lastRefill.Add(time.Second / time.Duration(b.rate))
}

// getBucket retrieves or creates a bucket for a key
func (tb *TokenBucket) getBucket(key string) *bucket {
    tb.mu.RLock()
    b, exists := tb.buckets[key]
    tb.mu.RUnlock()
    
    if exists {
        return b
    }
    
    // Create new bucket
    tb.mu.Lock()
    defer tb.mu.Unlock()
    
    // Double-check after acquiring write lock
    if b, exists := tb.buckets[key]; exists {
        return b
    }
    
    b = &bucket{
        capacity:   tb.defaultCap,
        tokens:     tb.defaultCap, // Start with full bucket
        rate:       tb.defaultRate,
        lastRefill: time.Now(),
    }
    tb.buckets[key] = b
    
    return b
}

// Status returns the current status of a rate limit
func (tb *TokenBucket) Status(ctx context.Context, key string) (*models.RateLimitStatus, error) {
    b := tb.getBucket(key)
    
    b.mu.Lock()
    defer b.mu.Unlock()
    
    // Refill before checking status
    now := time.Now()
    b.refill(now)
    
    return &models.RateLimitStatus{
        Key:        key,
        Algorithm:  models.TokenBucketAlgorithm,
        Capacity:   b.capacity,
        Available:  b.tokens,
        Rate:       b.rate,
        LastRefill: b.lastRefill,
        NextRefill: b.nextRefillTime(),
    }, nil
}

// Helper function
func min(a, b int64) int64 {
    if a < b {
        return a
    }
    return b
}