// internal/storage/redis.go
package storage

import (
    "context"
    "encoding/json"
    "fmt"
    "time"
    
    "github.com/go-redis/redis/v8"
    "github.com/yourusername/distributed-rate-limiter/pkg/models"
)

// RedisStorage implements storage using Redis
type RedisStorage struct {
    client       *redis.Client
    keyPrefix    string
    scriptSHA    map[string]string // Cached script SHAs
    retryAttempts int
}

// Lua script for atomic token bucket operations
const tokenBucketScript = `
    local key = KEYS[1]
    local capacity = tonumber(ARGV[1])
    local rate = tonumber(ARGV[2])
    local now = tonumber(ARGV[3])
    local requested = tonumber(ARGV[4])
    local strict = ARGV[5] == "true"
    
    -- Get current bucket state
    local bucket = redis.call('HMGET', key, 'tokens', 'last_refill')
    local tokens = tonumber(bucket[1]) or capacity
    local last_refill = tonumber(bucket[2]) or now
    
    -- Calculate tokens to add based on time elapsed
    local elapsed = math.max(0, now - last_refill)
    local tokens_to_add = math.floor(elapsed * rate)
    tokens = math.min(capacity, tokens + tokens_to_add)
    
    -- Attempt to acquire tokens
    local allowed = 0
    local acquired = 0
    
    if strict then
        if tokens >= requested then
            tokens = tokens - requested
            allowed = 1
            acquired = requested
        end
    else
        acquired = math.min(tokens, requested)
        tokens = tokens - acquired
        allowed = acquired > 0 and 1 or 0
    end
    
    -- Update bucket state
    redis.call('HMSET', key, 
        'tokens', tokens, 
        'last_refill', now,
        'capacity', capacity,
        'rate', rate
    )
    redis.call('EXPIRE', key, 3600) -- 1 hour TTL
    
    -- Return results
    return {allowed, tokens, acquired, capacity, rate}
`

// NewRedisStorage creates a new Redis storage
func NewRedisStorage(client *redis.Client, keyPrefix string) (*RedisStorage, error) {
    rs := &RedisStorage{
        client:        client,
        keyPrefix:     keyPrefix,
        scriptSHA:     make(map[string]string),
        retryAttempts: 3,
    }
    
    // Load scripts
    ctx := context.Background()
    if err := rs.loadScripts(ctx); err != nil {
        return nil, fmt.Errorf("failed to load scripts: %w", err)
    }
    
    return rs, nil
}

// loadScripts loads Lua scripts into Redis
func (rs *RedisStorage) loadScripts(ctx context.Context) error {
    sha, err := rs.client.ScriptLoad(ctx, tokenBucketScript).Result()
    if err != nil {
        return err
    }
    rs.scriptSHA["token_bucket"] = sha
    
    return nil
}

// AcquireTokens performs atomic token acquisition
func (rs *RedisStorage) AcquireTokens(ctx context.Context, config *models.RateLimitConfig, requested int64, strict bool) (*models.AcquireResponse, error) {
    key := rs.keyPrefix + config.Key
    now := time.Now().Unix()
    
    // Execute Lua script with retry
    var result []interface{}
    var err error
    
    for attempt := 0; attempt < rs.retryAttempts; attempt++ {
        result, err = rs.client.EvalSHA(ctx, 
            rs.scriptSHA["token_bucket"],
            []string{key},
            config.Capacity,
            config.Rate,
            now,
            requested,
            strict,
        ).Result()
        
        if err == nil {
            break
        }
        
        // If script doesn't exist, reload and retry
        if redis.HasErrorPrefix(err, "NOSCRIPT") {
            if loadErr := rs.loadScripts(ctx); loadErr != nil {
                return nil, fmt.Errorf("failed to reload scripts: %w", loadErr)
            }
            continue
        }
        
        // For other errors, apply exponential backoff
        if attempt < rs.retryAttempts-1 {
            time.Sleep(time.Duration(attempt+1) * 100 * time.Millisecond)
        }
    }
    
    if err != nil {
        return nil, fmt.Errorf("redis error: %w", err)
    }
    
    // Parse results
    values := result.([]interface{})
    allowed := values[0].(int64) == 1
    tokensLeft := values[1].(int64)
    acquired := values[2].(int64)
    
    resp := &models.AcquireResponse{
        Allowed:    allowed,
        TokensLeft: tokensLeft,
        RefillTime: time.Now().Add(time.Second / time.Duration(config.Rate)),
    }
    
    if !allowed && requested > 0 {
        tokensNeeded := requested - tokensLeft
        waitTime := time.Duration(float64(tokensNeeded)/float64(config.Rate)) * time.Second
        resp.RetryAfter = waitTime
    }
    
    return resp, nil
}

// Ping checks Redis connectivity
func (rs *RedisStorage) Ping(ctx context.Context) error {
    return rs.client.Ping(ctx).Err()
}

// Get retrieves data for a key
func (rs *RedisStorage) Get(ctx context.Context, key string) (map[string]interface{}, error) {
    fullKey := rs.keyPrefix + key
    result, err := rs.client.HGetAll(ctx, fullKey).Result()
    if err != nil {
        return nil, err
    }
    
    data := make(map[string]interface{})
    for k, v := range result {
        data[k] = v
    }
    
    return data, nil
}