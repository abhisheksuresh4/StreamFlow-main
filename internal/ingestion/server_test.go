package ingestion

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"streaming-platform-go/internal/config"
	"streaming-platform-go/internal/models"
)

func TestNewServer(t *testing.T) {
	cfg := &config.ServerConfig{
		Port:           8080,
		ReadTimeout:    10,
		WriteTimeout:   10,
		MaxRequestSize: 1048576,
	}
	eventChan := make(chan *models.Event, 10)

	server := NewServer(cfg, eventChan)

	if server == nil {
		t.Fatal("Expected server to be created, got nil")
	}

	if server.config != cfg {
		t.Error("Server config not set correctly")
	}

	if server.eventChan == nil {
		t.Error("Event channel not set")
	}

	if server.httpServer == nil {
		t.Error("HTTP server not initialized")
	}
}

func TestServer_Name(t *testing.T) {
	cfg := &config.ServerConfig{}
	server := NewServer(cfg, nil)

	name := server.Name()
	expected := "HTTPServer"

	if name != expected {
		t.Errorf("Expected name '%s', got '%s'", expected, name)
	}
}

func TestServer_StartAndShutdown(t *testing.T) {
	// Use a random available port
	cfg := &config.ServerConfig{
		Port:           8081, // Different from default to avoid conflicts
		ReadTimeout:    5,
		WriteTimeout:   5,
		MaxRequestSize: 1048576,
	}
	eventChan := make(chan *models.Event, 10)

	server := NewServer(cfg, eventChan)

	// Start server in goroutine
	go func() {
		if err := server.Start(); err != nil && err != http.ErrServerClosed {
			t.Errorf("Server start failed: %v", err)
		}
	}()

	// Wait for server to start
	time.Sleep(100 * time.Millisecond)

	// Try to connect to server
	url := fmt.Sprintf("http://localhost:%d/health", cfg.Port)
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("Failed to connect to server: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("Expected status OK, got %d", resp.StatusCode)
	}

	// Test graceful shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		t.Errorf("Server shutdown failed: %v", err)
	}

	// Verify server is shut down
	time.Sleep(100 * time.Millisecond)
	_, err = http.Get(url)
	if err == nil {
		t.Error("Expected server to be shut down, but it's still responding")
	}
}

func TestServer_ShutdownTimeout(t *testing.T) {
	cfg := &config.ServerConfig{
		Port:           8082,
		ReadTimeout:    5,
		WriteTimeout:   5,
		MaxRequestSize: 1048576,
	}
	eventChan := make(chan *models.Event, 10)

	server := NewServer(cfg, eventChan)

	// Start server
	go func() {
		server.Start()
	}()

	// Wait for server to start
	time.Sleep(100 * time.Millisecond)

	// Create a context that times out immediately
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Nanosecond)
	defer cancel()

	// Shutdown should handle timeout gracefully
	err := server.Shutdown(ctx)
	if err == nil {
		t.Log("Shutdown completed (may or may not timeout depending on timing)")
	}
}

func TestServer_RouteRegistration(t *testing.T) {
	cfg := &config.ServerConfig{
		Port:           8083,
		ReadTimeout:    5,
		WriteTimeout:   5,
		MaxRequestSize: 1048576,
	}
	eventChan := make(chan *models.Event, 10)

	server := NewServer(cfg, eventChan)

	// Start server
	go func() {
		server.Start()
	}()

	// Wait for server to start
	time.Sleep(100 * time.Millisecond)

	baseURL := fmt.Sprintf("http://localhost:%d", cfg.Port)

	// Test /health endpoint
	resp, err := http.Get(baseURL + "/health")
	if err != nil {
		t.Fatalf("Failed to reach /health: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("Expected /health to return 200, got %d", resp.StatusCode)
	}

	// Test /events endpoint (should require POST)
	resp, err = http.Get(baseURL + "/events")
	if err != nil {
		t.Fatalf("Failed to reach /events: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("Expected /events to return 405 for GET, got %d", resp.StatusCode)
	}

	// Test unknown route
	resp, err = http.Get(baseURL + "/unknown")
	if err != nil {
		t.Fatalf("Failed to reach unknown route: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("Expected unknown route to return 404, got %d", resp.StatusCode)
	}

	// Cleanup
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	server.Shutdown(ctx)
}

func TestServer_MiddlewareChain(t *testing.T) {
	cfg := &config.ServerConfig{
		Port:           8084,
		ReadTimeout:    5,
		WriteTimeout:   5,
		MaxRequestSize: 1048576,
	}
	eventChan := make(chan *models.Event, 10)

	server := NewServer(cfg, eventChan)

	// Start server
	go func() {
		server.Start()
	}()

	// Wait for server to start
	time.Sleep(100 * time.Millisecond)

	baseURL := fmt.Sprintf("http://localhost:%d", cfg.Port)

	// Test CORS headers
	req, _ := http.NewRequest(http.MethodOptions, baseURL+"/events", nil)
	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("Failed to send OPTIONS request: %v", err)
	}
	defer resp.Body.Close()

	// Check CORS headers are present
	if resp.Header.Get("Access-Control-Allow-Origin") != "*" {
		t.Error("CORS headers not set correctly")
	}

	// Cleanup
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	server.Shutdown(ctx)
}

func TestServer_ConcurrentRequests(t *testing.T) {
	cfg := &config.ServerConfig{
		Port:           8085,
		ReadTimeout:    5,
		WriteTimeout:   5,
		MaxRequestSize: 1048576,
	}
	eventChan := make(chan *models.Event, 100)

	server := NewServer(cfg, eventChan)

	// Start server
	go func() {
		server.Start()
	}()

	// Wait for server to start
	time.Sleep(100 * time.Millisecond)

	baseURL := fmt.Sprintf("http://localhost:%d/health", cfg.Port)

	// Send concurrent requests
	numRequests := 50
	done := make(chan bool, numRequests)

	for i := 0; i < numRequests; i++ {
		go func() {
			resp, err := http.Get(baseURL)
			if err != nil {
				t.Errorf("Request failed: %v", err)
			} else {
				resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					t.Errorf("Expected status OK, got %d", resp.StatusCode)
				}
			}
			done <- true
		}()
	}

	// Wait for all requests to complete
	for i := 0; i < numRequests; i++ {
		<-done
	}

	// Cleanup
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	server.Shutdown(ctx)
}  