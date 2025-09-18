// pkg/config/config.go
package config

import (
    "encoding/json"
    "os"
    "time"
)

// Config holds application configuration
type Config struct {
    Server   ServerConfig   `json:"server"`
    Redis    RedisConfig    `json:"redis"`
    Limiter  LimiterConfig  `json:"limiter"`
    Auth     AuthConfig     `json:"auth"`
    Metrics  MetricsConfig  `json:"metrics"`
}

type ServerConfig struct {
    Port            string        `json:"port"`
    ReadTimeout     time.Duration `json:"read_timeout"`
    WriteTimeout    time.Duration `json:"write_timeout"`
    IdleTimeout     time.Duration `json:"idle_timeout"`
    MaxConnections  int           `json:"max_connections"`
}

type RedisConfig struct {
    Addr            string        `json:"addr"`
    Password        string        `json:"password"`
    DB              int           `json:"db"`
    PoolSize        int           `json:"pool_size"`
    MinIdleConns    int           `json:"min_idle_conns"`
    MaxRetries      int           `json:"max_retries"`
    RetryInterval   time.Duration `json:"retry_interval"`
}

type LimiterConfig struct {
    DefaultCapacity int64         `json:"default_capacity"`
    DefaultRate     int64         `json:"default_rate"`
    Algorithm       string        `json:"algorithm"`
    EnableFallback  bool          `json:"enable_fallback"`
    SyncInterval    time.Duration `json:"sync_interval"`
}

type AuthConfig struct {
    Enabled   bool   `json:"enabled"`
    SecretKey string `json:"secret_key"`
}

type MetricsConfig struct {
    Enabled bool   `json:"enabled"`
    Port    string `json:"port"`
}

// LoadConfig loads configuration from file or environment
func LoadConfig() (*Config, error) {
    // Default configuration
    cfg := &Config{
        Server: ServerConfig{
            Port:           getEnv("SERVER_PORT", ":8080"),
            ReadTimeout:    15 * time.Second,
            WriteTimeout:   15 * time.Second,
            IdleTimeout:    60 * time.Second,
            MaxConnections: 100000,
        },
        Redis: RedisConfig{
            Addr:          getEnv("REDIS_ADDR", "localhost:6379"),
            Password:      getEnv("REDIS_PASSWORD", ""),
            DB:            0,
            PoolSize:      1000,
            MinIdleConns:  100,
            MaxRetries:    3,
            RetryInterval: 100 * time.Millisecond,
        },
        Limiter: LimiterConfig{
            DefaultCapacity: 1000,
            DefaultRate:     100,
            Algorithm:       "token_bucket",
            EnableFallback:  true,
            SyncInterval:    5 * time.Second,
        },
        Auth: AuthConfig{
            Enabled:   true,
            SecretKey: getEnv("JWT_SECRET", "your-secret-key"),
        },
        Metrics: MetricsConfig{
            Enabled: true,
            Port:    ":9090",
        },
    }
    
    // Load from config file if exists
    if configFile := getEnv("CONFIG_FILE", ""); configFile != "" {
        data, err := os.ReadFile(configFile)
        if err != nil {
            return nil, err
        }
        
        if err := json.Unmarshal(data, cfg); err != nil {
            return nil, err
        }
    }
    
    return cfg, nil
}

func getEnv(key, defaultValue string) string {
    if value := os.Getenv(key); value != "" {
        return value
    }
    return defaultValue
}