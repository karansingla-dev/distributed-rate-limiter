// go.mod
module github.com/karansingla-dev/distributed-rate-limiter

go 1.21

require (
    github.com/go-redis/redis/v8 v8.11.5
    github.com/golang-jwt/jwt/v5 v5.0.0
    github.com/prometheus/client_golang v1.17.0
    github.com/cespare/xxhash/v2 v2.2.0  // For consistent hashing
    github.com/stretchr/testify v1.8.4   // For testing
)