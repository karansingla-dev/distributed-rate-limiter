// internal/ratelimiter/token_bucket_test.go
package ratelimiter

import (
    "context"
    "testing"
    "time"
    
    "github.com/stretchr/testify/assert"
    "github.com/yourusername/distributed-rate-limiter/pkg/models"
)

func TestTokenBucket_Acquire(t *testing.T) {
    tests := []struct {
        name      string
        capacity  int64
        rate      int64
        requests  []int64
        delays    []time.Duration
        expected  []bool
    }{
        {
            name:     "simple acquisition",
            capacity: 10,
            rate:     1,
            requests: []int64{5, 3, 2, 1},
            delays:   []time.Duration{0, 0, 0, 0},
            expected: []bool{true, true, true, false},
        },
        {
            name:     "with refill",
            capacity: 10,
            rate:     10,
            requests: []int64{10, 5},
            delays:   []time.Duration{0, time.Second},
            expected: []bool{true, true},
        },
    }
    
    for _, tt := range tests {
        t.Run(tt.name, func(t *testing.T) {
            tb := NewTokenBucket(tt.capacity, tt.rate)
            ctx := context.Background()
            
            for i, tokens := range tt.requests {
                if tt.delays[i] > 0 {
                    time.Sleep(tt.delays[i])
                }
                
                req := &models.AcquireRequest{
                    Key:    "test",
                    Tokens: tokens,
                    Strict: true,
                }
                
                resp, err := tb.Acquire(ctx, req)
                
                if tt.expected[i] {
                    assert.NoError(t, err)
                    assert.True(t, resp.Allowed)
                } else {
                    assert.Error(t, err)
                    assert.False(t, resp.Allowed)
                }
            }
        })
    }
}

func TestTokenBucket_Concurrency(t *testing.T) {
    tb := NewTokenBucket(1000, 100)
    ctx := context.Background()
    
    // Run 100 goroutines acquiring tokens
    done := make(chan bool, 100)
    
    for i := 0; i < 100; i++ {
        go func(id int) {
            req := &models.AcquireRequest{
                Key:    "concurrent-test",
                Tokens: 1,
                Strict: true,
            }
            
            _, _ = tb.Acquire(ctx, req)
            done <- true
        }(i)
    }
    
    // Wait for all goroutines
    for i := 0; i < 100; i++ {
        <-done
    }
    
    // Check status
    status, err := tb.Status(ctx, "concurrent-test")
    assert.NoError(t, err)
    assert.Equal(t, int64(900), status.Available)
}