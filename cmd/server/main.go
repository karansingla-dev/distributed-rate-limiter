// cmd/server/main.go
package main

import (
    "context"
    "fmt"
    "log"
    "net/http"
    "os"
    "os/signal"
    "runtime"
    "syscall"
    "time"
    
    "github.com/go-redis/redis/v8"
    "github.com/yourusername/distributed-rate-limiter/internal/handlers"
    "github.com/yourusername/distributed-rate-limiter/internal/metrics"
    "github.com/yourusername/distributed-rate-limiter/internal/middleware"
    "github.com/yourusername/distributed-rate-limiter/internal/ratelimiter"
    "github.com/yourusername/distributed-rate-limiter/internal/storage"
    "github.com/yourusername/distributed-rate-limiter/pkg/config"
)

func main() {
    // Load configuration
    cfg, err := config.LoadConfig()
    if err != nil {
        log.Fatalf("Failed to load config: %v", err)
    }
    
    // Setup Redis client
    redisClient := redis.NewClient(&redis.Options{
        Addr:         cfg.Redis.Addr,
        Password:     cfg.Redis.Password,
        DB:           cfg.Redis.DB,
        PoolSize:     cfg.Redis.PoolSize,
        MinIdleConns: cfg.Redis.MinIdleConns,
        MaxRetries:   cfg.Redis.MaxRetries,
    })
    
    // Test Redis connection
    ctx := context.Background()
    if err := redisClient.Ping(ctx).Err(); err != nil {
        log.Printf("Warning: Redis not available: %v", err)
    }
    
    // Create storage
    redisStorage, err := storage.NewRedisStorage(redisClient, "ratelimit:")
    if err != nil {
        log.Fatalf("Failed to create Redis storage: %v", err)
    }
    
    var limiterStorage storage.Storage
    if cfg.Limiter.EnableFallback {
        limiterStorage = storage.NewHybridStorage(redisStorage)
        log.Println("Using hybrid storage with fallback")
    } else {
        limiterStorage = redisStorage
        log.Println("Using Redis storage only")
    }
    
    // Create rate limiter
    var limiter ratelimiter.RateLimiter
    
    switch cfg.Limiter.Algorithm {
    case "token_bucket":
        limiter = ratelimiter.NewDistributedTokenBucket(
            limiterStorage,
            cfg.Limiter.DefaultCapacity,
            cfg.Limiter.DefaultRate,
        )
    case "leaky_bucket":
        limiter = ratelimiter.NewDistributedLeakyBucket(
            limiterStorage,
            cfg.Limiter.DefaultCapacity,
            cfg.Limiter.DefaultRate,
        )
    default:
        log.Fatalf("Unknown algorithm: %s", cfg.Limiter.Algorithm)
    }
    
    // Create handlers
    handler := handlers.NewHandler(limiter)
    
    // Setup metrics
    metricsCollector := metrics.NewMetrics()
    
    // Update goroutine count
    go func() {
        ticker := time.NewTicker(10 * time.Second)
        defer ticker.Stop()
        
        for range ticker.C {
            metricsCollector.ActiveGoroutines.Set(float64(runtime.NumGoroutine()))
        }
    }()
    
    // Setup middleware
    authMiddleware := middleware.NewAuthMiddleware(cfg.Auth.SecretKey)
    
    // Setup HTTP mux
    mux := http.NewServeMux()
    
    // Register endpoints with middleware chain
    mux.HandleFunc("/acquire", 
        metricsCollector.MetricsMiddleware(
            authMiddleware.Middleware(
                handler.HandleAcquire,
            ),
        ),
    )
    
    mux.HandleFunc("/status",
        metricsCollector.MetricsMiddleware(
            authMiddleware.Middleware(
                handler.HandleStatus,
            ),
        ),
    )
    
    mux.HandleFunc("/health", 
        metricsCollector.MetricsMiddleware(
            handler.HandleHealth,
        ),
    )
    
    // Start metrics server
    if cfg.Metrics.Enabled {
        go func() {
            metricsMux := http.NewServeMux()
            metricsMux.Handle("/metrics", metricsCollector.Handler())
            
            log.Printf("Starting metrics server on %s", cfg.Metrics.Port)
            if err := http.ListenAndServe(cfg.Metrics.Port, metricsMux); err != nil {
                log.Printf("Metrics server error: %v", err)
            }
        }()
    }
    
    // Create main server
    server := &http.Server{
        Addr:         cfg.Server.Port,
        Handler:      mux,
        ReadTimeout:  cfg.Server.ReadTimeout,
        WriteTimeout: cfg.Server.WriteTimeout,
        IdleTimeout:  cfg.Server.IdleTimeout,
    }
    
    // Start server in goroutine
    go func() {
        log.Printf("Starting rate limiter server on %s", cfg.Server.Port)
        if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
            log.Fatalf("Server error: %v", err)
        }
    }()
    
    // Wait for interrupt signal
    quit := make(chan os.Signal, 1)
    signal.Notify(quit, os.Interrupt, syscall.SIGTERM)
    <-quit
    
    log.Println("Shutting down server...")
    
    // Graceful shutdown with timeout
    shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()
    
    if err := server.Shutdown(shutdownCtx); err != nil {
        log.Printf("Server shutdown error: %v", err)
    }
    
    // Close Redis connection
    if err := redisClient.Close(); err != nil {
        log.Printf("Redis close error: %v", err)
    }
    
    log.Println("Server stopped")
}