// tests/integration/integration_test.go
package integration

import (
    "bytes"
    "encoding/json"
    "net/http"
    "testing"
    "time"
    
    "github.com/stretchr/testify/assert"
)

func TestAcquireEndpoint(t *testing.T) {
    // Assumes server is running on localhost:8080
    baseURL := "http://localhost:8080"
    
    // Get JWT token (implement based on your auth)
    token := getTestToken()
    
    // Test successful acquisition
    t.Run("successful acquisition", func(t *testing.T) {
        payload := map[string]interface{}{
            "key":    "test-user",
            "tokens": 1,
        }
        
        body, _ := json.Marshal(payload)
        req, _ := http.NewRequest("POST", baseURL+"/acquire", bytes.NewBuffer(body))
        req.Header.Set("Authorization", "Bearer "+token)
        req.Header.Set("Content-Type", "application/json")
        
        client := &http.Client{}
        resp, err := client.Do(req)
        
        assert.NoError(t, err)
        assert.Equal(t, http.StatusOK, resp.StatusCode)
        
        var result map[string]interface{}
        json.NewDecoder(resp.Body).Decode(&result)
        
        assert.True(t, result["allowed"].(bool))
    })
    
    // Test rate limit exceeded
    t.Run("rate limit exceeded", func(t *testing.T) {
        // Make many requests to exceed limit
        for i := 0; i < 1001; i++ {
            payload := map[string]interface{}{
                "key":    "test-user-limit",
                "tokens": 1,
            }
            
            body, _ := json.Marshal(payload)
            req, _ := http.NewRequest("POST", baseURL+"/acquire", bytes.NewBuffer(body))
            req.Header.Set("Authorization", "Bearer "+token)
            req.Header.Set("Content-Type", "application/json")
            
            client := &http.Client{}
            resp, _ := client.Do(req)
            
            if resp.StatusCode == http.StatusTooManyRequests {
                // Check headers
                assert.NotEmpty(t, resp.Header.Get("X-RateLimit-Limit"))
                assert.NotEmpty(t, resp.Header.Get("Retry-After"))
                return
            }
        }
        
        t.Fatal("Expected rate limit to be exceeded")
    })
}