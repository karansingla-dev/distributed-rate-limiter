// pkg/models/types.go
package models

import (
    "context"
    "errors"
    "time"
)

// Common errors
var (
    ErrRateLimitExceeded = errors.New("rate limit exceeded")
    ErrInvalidKey        = errors.New("invalid key")
    ErrStorageFailure    = errors.New("storage failure")
)

// Algorithm represents the rate limiting algorithm type
type Algorithm string

const (
    TokenBucketAlgorithm Algorithm = "token_bucket"
    LeakyBucketAlgorithm Algorithm = "leaky_bucket"
)

// RateLimitConfig defines configuration for rate limiting
type RateLimitConfig struct {
    Key        string        `json:"key"`
    Algorithm  Algorithm     `json:"algorithm"`
    Capacity   int64         `json:"capacity"`    // Max tokens/requests
    Rate       int64         `json:"rate"`        // Refill/leak rate per second
    BurstSize  int64         `json:"burst_size"`  // Max burst allowed
    TTL        time.Duration `json:"ttl"`         // Key expiration
}

// AcquireRequest represents a request to acquire tokens
type AcquireRequest struct {
    Key       string        `json:"key"`
    Tokens    int64         `json:"tokens"`
    Strict    bool          `json:"strict"`     // If true, all or nothing
    WaitTime  time.Duration `json:"wait_time"`  // Max time to wait
}

// AcquireResponse represents the response from acquire operation
type AcquireResponse struct {
    Allowed      bool          `json:"allowed"`
    TokensLeft   int64         `json:"tokens_left"`
    RefillTime   time.Time     `json:"refill_time"`
    RetryAfter   time.Duration `json:"retry_after,omitempty"`
    WaitTime     time.Duration `json:"wait_time,omitempty"`
}

// RateLimitStatus represents current status of rate limiter
type RateLimitStatus struct {
    Key          string        `json:"key"`
    Algorithm    Algorithm     `json:"algorithm"`
    Capacity     int64         `json:"capacity"`
    Available    int64         `json:"available"`
    Rate         int64         `json:"rate"`
    LastRefill   time.Time     `json:"last_refill"`
    NextRefill   time.Time     `json:"next_refill"`
}