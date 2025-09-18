// internal/ratelimiter/leaky_bucket.go
package ratelimiter

import (
    "container/list"
    "context"
    "sync"
    "time"
    
    "github.com/yourusername/distributed-rate-limiter/pkg/models"
)

// LeakyBucket implements the leaky bucket algorithm
type LeakyBucket struct {
    mu          sync.RWMutex
    buckets     map[string]*leakyBucketState
    defaultCap  int64
    defaultRate int64
}

type leakyBucketState struct {
    capacity    int64           // Max requests in bucket
    leakRate    int64           // Requests leaked per second
    queue       *list.List      // Queue of request timestamps
    lastLeak    time.Time       // Last time we leaked requests
    mu          sync.Mutex
    processing  chan struct{}   // Channel to signal leak processing
    stopLeaking chan struct{}   // Channel to stop leak goroutine
}

type requestEntry struct {
    timestamp time.Time
    tokens    int64
}

// NewLeakyBucket creates a new leaky bucket rate limiter
func NewLeakyBucket(defaultCapacity, defaultLeakRate int64) *LeakyBucket {
    return &LeakyBucket{
        buckets:     make(map[string]*leakyBucketState),
        defaultCap:  defaultCapacity,
        defaultRate: defaultLeakRate,
    }
}

// Acquire attempts to add a request to the leaky bucket
func (lb *LeakyBucket) Acquire(ctx context.Context, req *models.AcquireRequest) (*models.AcquireResponse, error) {
    if req.Key == "" {
        return nil, models.ErrInvalidKey
    }
    if req.Tokens <= 0 {
        req.Tokens = 1
    }
    
    bucket := lb.getBucket(req.Key)
    
    bucket.mu.Lock()
    defer bucket.mu.Unlock()
    
    // Leak requests based on time elapsed
    bucket.leak()
    
    // Calculate current bucket size
    currentSize := lb.calculateBucketSize(bucket)
    
    // Check if adding this request would overflow
    if currentSize+req.Tokens > bucket.capacity {
        // Calculate wait time
        overflow := (currentSize + req.Tokens) - bucket.capacity
        waitTime := time.Duration(float64(overflow)/float64(bucket.leakRate)) * time.Second
        
        if req.Strict || req.WaitTime == 0 {
            return &models.AcquireResponse{
                Allowed:    false,
                TokensLeft: bucket.capacity - currentSize,
                RefillTime: bucket.nextLeakTime(),
                RetryAfter: waitTime,
            }, models.ErrRateLimitExceeded
        }
        
        // If wait time is specified and request can be processed within that time
        if req.WaitTime > 0 && waitTime <= req.WaitTime {
            // Wait for bucket to have space
            timer := time.NewTimer(waitTime)
            defer timer.Stop()
            
            select {
            case <-ctx.Done():
                return nil, ctx.Err()
            case <-timer.C:
                // Re-acquire lock and try again
                bucket.leak()
                currentSize = lb.calculateBucketSize(bucket)
            }
        } else {
            return &models.AcquireResponse{
                Allowed:    false,
                TokensLeft: bucket.capacity - currentSize,
                RefillTime: bucket.nextLeakTime(),
                RetryAfter: waitTime,
            }, models.ErrRateLimitExceeded
        }
    }
    
    // Add request to bucket
    entry := &requestEntry{
        timestamp: time.Now(),
        tokens:    req.Tokens,
    }
    bucket.queue.PushBack(entry)
    
    // Signal leak processor if needed
    select {
    case bucket.processing <- struct{}{}:
    default:
    }
    
    return &models.AcquireResponse{
        Allowed:    true,
        TokensLeft: bucket.capacity - (currentSize + req.Tokens),
        RefillTime: bucket.nextLeakTime(),
    }, nil
}

// leak removes requests from the bucket based on leak rate
func (bucket *leakyBucketState) leak() {
    now := time.Now()
    elapsed := now.Sub(bucket.lastLeak)
    
    // Calculate how many requests to leak
    requestsToLeak := int64(elapsed.Seconds() * float64(bucket.leakRate))
    if requestsToLeak <= 0 {
        return
    }
    
    leaked := int64(0)
    
    // Remove requests from front of queue
    for bucket.queue.Len() > 0 && leaked < requestsToLeak {
        front := bucket.queue.Front()
        entry := front.Value.(*requestEntry)
        
        if leaked+entry.tokens <= requestsToLeak {
            // Remove entire request
            bucket.queue.Remove(front)
            leaked += entry.tokens
        } else {
            // Partial leak
            entry.tokens -= (requestsToLeak - leaked)
            leaked = requestsToLeak
            break
        }
    }
    
    bucket.lastLeak = now
}

// calculateBucketSize returns the current number of tokens in bucket
func (lb *LeakyBucket) calculateBucketSize(bucket *leakyBucketState) int64 {
    size := int64(0)
    for elem := bucket.queue.Front(); elem != nil; elem = elem.Next() {
        entry := elem.Value.(*requestEntry)
        size += entry.tokens
    }
    return size
}

// nextLeakTime calculates when the next leak will occur
func (bucket *leakyBucketState) nextLeakTime() time.Time {
    return bucket.lastLeak.Add(time.Second / time.Duration(bucket.leakRate))
}

// getBucket retrieves or creates a bucket for a key
func (lb *LeakyBucket) getBucket(key string) *leakyBucketState {
    lb.mu.RLock()
    bucket, exists := lb.buckets[key]
    lb.mu.RUnlock()
    
    if exists {
        return bucket
    }
    
    lb.mu.Lock()
    defer lb.mu.Unlock()
    
    // Double-check after acquiring write lock
    if bucket, exists := lb.buckets[key]; exists {
        return bucket
    }
    
    // Create new bucket
    bucket = &leakyBucketState{
        capacity:    lb.defaultCap,
        leakRate:    lb.defaultRate,
        queue:       list.New(),
        lastLeak:    time.Now(),
        processing:  make(chan struct{}, 1),
        stopLeaking: make(chan struct{}),
    }
    
    // Start background leak processor
    go lb.startLeakProcessor(bucket)
    
    lb.buckets[key] = bucket
    return bucket
}

// startLeakProcessor runs a background goroutine to continuously leak requests
func (lb *LeakyBucket) startLeakProcessor(bucket *leakyBucketState) {
    ticker := time.NewTicker(100 * time.Millisecond) // Leak every 100ms
    defer ticker.Stop()
    
    for {
        select {
        case <-bucket.stopLeaking:
            return
        case <-ticker.C:
            bucket.mu.Lock()
            bucket.leak()
            bucket.mu.Unlock()
        case <-bucket.processing:
            // Process immediately when signaled
            bucket.mu.Lock()
            bucket.leak()
            bucket.mu.Unlock()
        }
    }
}

// Status returns the current status of a leaky bucket
func (lb *LeakyBucket) Status(ctx context.Context, key string) (*models.RateLimitStatus, error) {
    bucket := lb.getBucket(key)
    
    bucket.mu.Lock()
    defer bucket.mu.Unlock()
    
    // Leak before checking status
    bucket.leak()
    currentSize := lb.calculateBucketSize(bucket)
    
    return &models.RateLimitStatus{
        Key:        key,
        Algorithm:  models.LeakyBucketAlgorithm,
        Capacity:   bucket.capacity,
        Available:  bucket.capacity - currentSize,
        Rate:       bucket.leakRate,
        LastRefill: bucket.lastLeak,
        NextRefill: bucket.nextLeakTime(),
    }, nil
}

// Reset clears the bucket for a key
func (lb *LeakyBucket) Reset(ctx context.Context, key string) error {
    lb.mu.Lock()
    defer lb.mu.Unlock()
    
    if bucket, exists := lb.buckets[key]; exists {
        bucket.mu.Lock()
        bucket.queue = list.New()
        bucket.lastLeak = time.Now()
        bucket.mu.Unlock()
    }
    
    return nil
}

// Configure updates configuration for a key
func (lb *LeakyBucket) Configure(ctx context.Context, config *models.RateLimitConfig) error {
    if config.Algorithm != models.LeakyBucketAlgorithm {
        return models.ErrInvalidKey
    }
    
    bucket := lb.getBucket(config.Key)
    
    bucket.mu.Lock()
    defer bucket.mu.Unlock()
    
    bucket.capacity = config.Capacity
    bucket.leakRate = config.Rate
    
    return nil
}

// Cleanup stops all leak processors
func (lb *LeakyBucket) Cleanup() {
    lb.mu.Lock()
    defer lb.mu.Unlock()
    
    for _, bucket := range lb.buckets {
        close(bucket.stopLeaking)
    }
}