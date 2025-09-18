// internal/metrics/prometheus.go
package metrics

import (
    "net/http"
    "time"
    
    "github.com/prometheus/client_golang/prometheus"
    "github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds all prometheus metrics
type Metrics struct {
    RequestsTotal    *prometheus.CounterVec
    RequestDuration  *prometheus.HistogramVec
    TokensAcquired   *prometheus.CounterVec
    RateLimitHits    *prometheus.CounterVec
    RedisLatency     *prometheus.HistogramVec
    ActiveGoroutines prometheus.Gauge
    StorageErrors    *prometheus.CounterVec
    CircuitState     *prometheus.GaugeVec
}

// NewMetrics creates and registers metrics
func NewMetrics() *Metrics {
    m := &Metrics{
        RequestsTotal: prometheus.NewCounterVec(
            prometheus.CounterOpts{
                Name: "ratelimiter_requests_total",
                Help: "Total number of requests",
            },
            []string{"method", "endpoint", "status"},
        ),
        
        RequestDuration: prometheus.NewHistogramVec(
            prometheus.HistogramOpts{
                Name:    "ratelimiter_request_duration_seconds",
                Help:    "Request duration in seconds",
                Buckets: prometheus.DefBuckets,
            },
            []string{"method", "endpoint"},
        ),
        
        TokensAcquired: prometheus.NewCounterVec(
            prometheus.CounterOpts{
                Name: "ratelimiter_tokens_acquired_total",
                Help: "Total tokens acquired",
            },
            []string{"key", "algorithm"},
        ),
        
        RateLimitHits: prometheus.NewCounterVec(
            prometheus.CounterOpts{
                Name: "ratelimiter_limit_hits_total",
                Help: "Number of rate limit hits",
            },
            []string{"key", "algorithm"},
        ),
        
        RedisLatency: prometheus.NewHistogramVec(
            prometheus.HistogramOpts{
                Name:    "redis_operation_duration_seconds",
                Help:    "Redis operation latency",
                Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1},
            },
            []string{"operation"},
        ),
        
        ActiveGoroutines: prometheus.NewGauge(
            prometheus.GaugeOpts{
                Name: "ratelimiter_goroutines_active",
                Help: "Number of active goroutines",
            },
        ),
        
        StorageErrors: prometheus.NewCounterVec(
            prometheus.CounterOpts{
                Name: "ratelimiter_storage_errors_total",
                Help: "Storage errors by type",
            },
            []string{"storage", "error_type"},
        ),
        
        CircuitState: prometheus.NewGaugeVec(
            prometheus.GaugeOpts{
                Name: "ratelimiter_circuit_breaker_state",
                Help: "Circuit breaker state (0=closed, 1=open, 2=half-open)",
            },
            []string{"storage"},
        ),
    }
    
    // Register metrics
    prometheus.MustRegister(
        m.RequestsTotal,
        m.RequestDuration,
        m.TokensAcquired,
        m.RateLimitHits,
        m.RedisLatency,
        m.ActiveGoroutines,
        m.StorageErrors,
        m.CircuitState,
    )
    
    return m
}

// MetricsMiddleware adds metrics to HTTP handlers
func (m *Metrics) MetricsMiddleware(next http.HandlerFunc) http.HandlerFunc {
    return func(w http.ResponseWriter, r *http.Request) {
        start := time.Now()
        
        // Wrap response writer to capture status
        wrapped := &responseWriter{
            ResponseWriter: w,
            statusCode:     http.StatusOK,
        }
        
        // Call next handler
        next(wrapped, r)
        
        // Record metrics
        duration := time.Since(start).Seconds()
        
        m.RequestDuration.WithLabelValues(
            r.Method,
            r.URL.Path,
        ).Observe(duration)
        
        m.RequestsTotal.WithLabelValues(
            r.Method,
            r.URL.Path,
            http.StatusText(wrapped.statusCode),
        ).Inc()
    }
}

// responseWriter wraps http.ResponseWriter to capture status code
type responseWriter struct {
    http.ResponseWriter
    statusCode int
}

func (rw *responseWriter) WriteHeader(code int) {
    rw.statusCode = code
    rw.ResponseWriter.WriteHeader(code)
}

// Handler returns the Prometheus HTTP handler
func (m *Metrics) Handler() http.Handler {
    return promhttp.Handler()
}