// internal/storage/circuit_breaker.go
package storage

import (
    "context"
    "sync"
    "time"
)

// CircuitState represents the state of circuit breaker
type CircuitState int

const (
    StateClosed CircuitState = iota  // Normal operation
    StateOpen                         // Failure state, requests blocked
    StateHalfOpen                     // Testing if service recovered
)

// CircuitBreaker implements the circuit breaker pattern
type CircuitBreaker struct {
    mu               sync.RWMutex
    state            CircuitState
    failureCount     int
    successCount     int
    lastFailureTime  time.Time
    lastAttemptTime  time.Time
    
    // Configuration
    failureThreshold int
    successThreshold int
    timeout          time.Duration
    halfOpenMaxCalls int
    
    // Callbacks
    onStateChange    func(from, to CircuitState)
}

// NewCircuitBreaker creates a new circuit breaker
func NewCircuitBreaker(failureThreshold int, timeout time.Duration) *CircuitBreaker {
    return &CircuitBreaker{
        state:            StateClosed,
        failureThreshold: failureThreshold,
        successThreshold: 2,
        timeout:          timeout,
        halfOpenMaxCalls: 3,
    }
}

// Execute runs a function with circuit breaker protection
func (cb *CircuitBreaker) Execute(fn func() error) error {
    if !cb.canExecute() {
        return models.ErrStorageFailure
    }
    
    err := fn()
    cb.recordResult(err)
    return err
}

// canExecute checks if request can be executed
func (cb *CircuitBreaker) canExecute() bool {
    cb.mu.RLock()
    defer cb.mu.RUnlock()
    
    switch cb.state {
    case StateClosed:
        return true
    case StateOpen:
        // Check if timeout has passed
        if time.Since(cb.lastFailureTime) > cb.timeout {
            cb.mu.RUnlock()
            cb.mu.Lock()
            if cb.state == StateOpen {
                cb.transition(StateHalfOpen)
            }
            cb.mu.Unlock()
            cb.mu.RLock()
            return true
        }
        return false
    case StateHalfOpen:
        // Allow limited requests
        return cb.successCount+cb.failureCount < cb.halfOpenMaxCalls
    default:
        return false
    }
}

// recordResult records the result of an execution
func (cb *CircuitBreaker) recordResult(err error) {
    cb.mu.Lock()
    defer cb.mu.Unlock()
    
    cb.lastAttemptTime = time.Now()
    
    if err != nil {
        cb.failureCount++
        cb.lastFailureTime = time.Now()
        
        switch cb.state {
        case StateClosed:
            if cb.failureCount >= cb.failureThreshold {
                cb.transition(StateOpen)
            }
        case StateHalfOpen:
            cb.transition(StateOpen)
        }
    } else {
        cb.successCount++
        
        switch cb.state {
        case StateHalfOpen:
            if cb.successCount >= cb.successThreshold {
                cb.transition(StateClosed)
            }
        }
        
        // Reset failure count on success in closed state
        if cb.state == StateClosed {
            cb.failureCount = 0
        }
    }
}

// transition changes circuit breaker state
func (cb *CircuitBreaker) transition(to CircuitState) {
    from := cb.state
    cb.state = to
    cb.failureCount = 0
    cb.successCount = 0
    
    if cb.onStateChange != nil {
        cb.onStateChange(from, to)
    }
}