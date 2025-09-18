// internal/storage/hybrid.go
package storage

import (
    "context"
    "fmt"
    "sync"
    "time"
    
    "github.com/yourusername/distributed-rate-limiter/pkg/models"
)

// HybridStorage combines Redis and memory storage with failover
type HybridStorage struct {
    primary      *RedisStorage
    fallback     *MemoryStorage
    breaker      *CircuitBreaker
    syncInterval time.Duration
    
    mu           sync.RWMutex
    isHealthy    bool
    lastSync     time.Time
}

// MemoryStorage implements in-memory storage
type MemoryStorage struct {
    mu    sync.RWMutex
    data  map[string]*memoryBucket
    ttl   map[string]time.Time
}

type memoryBucket struct {
    tokens     int64
    capacity   int64
    rate       int64
    lastRefill time.Time
}

// NewHybridStorage creates a hybrid storage with failover
func NewHybridStorage(redis *RedisStorage) *HybridStorage {
    hs := &HybridStorage{
        primary:      redis,
        fallback:     NewMemoryStorage(),
        breaker:      NewCircuitBreaker(5, 30*time.Second),
        syncInterval: 5 * time.Second,
        isHealthy:    true,
    }
    
    // Set circuit breaker callback
    hs.breaker.onStateChange = func(from, to CircuitState) {
        hs.mu.Lock()
        hs.isHealthy = to != StateOpen
        hs.mu.Unlock()
        
        fmt.Printf("Circuit breaker state changed from %v to %v\n", from, to)
    }
    
    // Start background sync
    go hs.backgroundSync()
    
    // Start health check
    go hs.healthCheck()
    
    return hs
}

// AcquireTokens attempts to acquire tokens with failover
func (hs *HybridStorage) AcquireTokens(ctx context.Context, config *models.RateLimitConfig, requested int64, strict bool) (*models.AcquireResponse, error) {
    // Try primary storage first
    var primaryErr error
    
    err := hs.breaker.Execute(func() error {
        resp, err := hs.primary.AcquireTokens(ctx, config, requested, strict)
        if err != nil {
            primaryErr = err
            return err
        }
        
        // Update fallback cache on successful primary operation
        go hs.updateFallbackCache(config.Key, resp)
        
        return nil
    })
    
    if err == nil && primaryErr == nil {
        // Primary succeeded
        return hs.primary.AcquireTokens(ctx, config, requested, strict)
    }
    
    // Primary failed, use fallback
    fmt.Printf("Primary storage failed, using fallback: %v\n", primaryErr)
    return hs.fallback.AcquireTokens(ctx, config, requested, strict)
}

// backgroundSync periodically syncs data between primary and fallback
func (hs *HybridStorage) backgroundSync() {
    ticker := time.NewTicker(hs.syncInterval)
    defer ticker.Stop()
    
    for range ticker.C {
        hs.mu.RLock()
        healthy := hs.isHealthy
        hs.mu.RUnlock()
        
        if healthy {
            hs.syncToFallback()
        } else {
            hs.syncToPrimary()
        }
    }
}

// healthCheck monitors primary storage health
func (hs *HybridStorage) healthCheck() {
    ticker := time.NewTicker(5 * time.Second)
    defer ticker.Stop()
    
    for range ticker.C {
        ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
        err := hs.primary.Ping(ctx)
        cancel()
        
        hs.mu.Lock()
        if err != nil {
            if hs.isHealthy {
                fmt.Printf("Primary storage health check failed: %v\n", err)
            }
            hs.isHealthy = false
        } else {
            if !hs.isHealthy {
                fmt.Println("Primary storage recovered")
            }
            hs.isHealthy = true
        }
        hs.mu.Unlock()
    }
}

// NewMemoryStorage creates in-memory storage
func NewMemoryStorage() *MemoryStorage {
    ms := &MemoryStorage{
        data: make(map[string]*memoryBucket),
        ttl:  make(map[string]time.Time),
    }
    
    // Start cleanup routine
    go ms.cleanup()
    
    return ms
}

// AcquireTokens for memory storage
func (ms *MemoryStorage) AcquireTokens(ctx context.Context, config *models.RateLimitConfig, requested int64, strict bool) (*models.AcquireResponse, error) {
    ms.mu.Lock()
    defer ms.mu.Unlock()
    
    // Get or create bucket
    bucket, exists := ms.data[config.Key]
    if !exists {
        bucket = &memoryBucket{
            tokens:     config.Capacity,
            capacity:   config.Capacity,
            rate:       config.Rate,
            lastRefill: time.Now(),
        }
        ms.data[config.Key] = bucket
        ms.ttl[config.Key] = time.Now().Add(time.Hour)
    }
    
    // Refill tokens
    now := time.Now()
    elapsed := now.Sub(bucket.lastRefill).Seconds()
    tokensToAdd := int64(elapsed * float64(bucket.rate))
    
    if tokensToAdd > 0 {
        bucket.tokens = min(bucket.capacity, bucket.tokens+tokensToAdd)
        bucket.lastRefill = now
    }
    
    // Attempt acquisition
    if bucket.tokens >= requested {
        bucket.tokens -= requested
        return &models.AcquireResponse{
            Allowed:    true,
            TokensLeft: bucket.tokens,
            RefillTime: now.Add(time.Second / time.Duration(bucket.rate)),
        }, nil
    }
    
    // Not enough tokens
    if strict {
        tokensNeeded := requested - bucket.tokens
        waitTime := time.Duration(float64(tokensNeeded)/float64(bucket.rate)) * time.Second
        
        return &models.AcquireResponse{
            Allowed:    false,
            TokensLeft: bucket.tokens,
            RetryAfter: waitTime,
        }, models.ErrRateLimitExceeded
    }
    
    // Partial acquisition
    acquired := bucket.tokens
    bucket.tokens = 0
    
    return &models.AcquireResponse{
        Allowed:    acquired > 0,
        TokensLeft: 0,
        RetryAfter: time.Duration(float64(requested-acquired)/float64(bucket.rate)) * time.Second,
    }, nil
}

// cleanup removes expired entries
func (ms *MemoryStorage) cleanup() {
    ticker := time.NewTicker(time.Minute)
    defer ticker.Stop()
    
    for range ticker.C {
        ms.mu.Lock()
        now := time.Now()
        
        for key, expiry := range ms.ttl {
            if now.After(expiry) {
                delete(ms.data, key)
                delete(ms.ttl, key)
            }
        }
        ms.mu.Unlock()
    }
}