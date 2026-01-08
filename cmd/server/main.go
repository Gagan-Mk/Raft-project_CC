package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	// "path/filepath" // Ensure this is removed/commented out
	"strings"
	"syscall"
	"time"

	"github.com/devadigapratham/raft3d/api"
	"github.com/devadigapratham/raft3d/config"
	"github.com/devadigapratham/raft3d/raft"
	"github.com/gin-gonic/gin"
)

// Function to perform the join request
func joinCluster(joinAddr, nodeID, raftAddr string) error {
	// Prepare request body
	reqBody := map[string]string{
		"node_id":   nodeID,
		"node_addr": raftAddr,
	}
	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		return fmt.Errorf("failed to marshal join request: %v", err)
	}

	// Ensure joinAddr has http:// prefix
	if !strings.HasPrefix(joinAddr, "http://") {
		joinAddr = "http://" + joinAddr
	}

	// Send the POST request to the join endpoint
	joinURL := fmt.Sprintf("%s/join", strings.TrimSuffix(joinAddr, "/"))
	log.Printf("Attempting to join cluster via POST to %s", joinURL)

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Post(joinURL, "application/json", bytes.NewReader(bodyBytes))
	if err != nil {
		return fmt.Errorf("failed to send join request: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		// Read body for potential error message
		var respBody bytes.Buffer
		_, _ = respBody.ReadFrom(resp.Body)
		return fmt.Errorf("join request failed with status %d: %s", resp.StatusCode, respBody.String())
	}

	log.Printf("Successfully joined cluster via %s", joinAddr)
	return nil
}

func main() {
	// Parse command line flags
	cfg := config.ParseFlags()

	// Create Raft data directory if it doesn't exist
	if err := os.MkdirAll(cfg.RaftDir, 0755); err != nil {
		log.Fatalf("Failed to create Raft directory: %v", err)
	}

	// Create Raft node
	raftConfig := &raft.Config{
		NodeID:    cfg.NodeID,
		RaftAddr:  cfg.RaftAddr,
		RaftDir:   cfg.RaftDir,
		Bootstrap: cfg.Bootstrap,
		Peers:     cfg.Peers,
	}

	node, err := raft.NewNode(raftConfig)
	if err != nil {
		log.Fatalf("Failed to create Raft node: %v", err)
	}

	// Create transport
	transport := raft.NewTransport(node)

	// Setup Gin router for API endpoints
	gin.SetMode(gin.ReleaseMode)
	router := api.SetupRouter(node)

	// Add debug logging middleware
	router.Use(gin.LoggerWithConfig(gin.LoggerConfig{
		Output: os.Stdout,
	}))

	// Register the Raft handler under the /raft/ prefix
	raftHandler := transport.RaftHandler()
	router.POST("/join", gin.WrapH(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raftHandler.ServeHTTP(w, r)
	})))
	router.POST("/leave", gin.WrapH(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raftHandler.ServeHTTP(w, r)
	})))

	// Start the server in a goroutine
	go func() {
		log.Printf("Starting HTTP server on %s", cfg.HTTPAddr)
		server := &http.Server{
			Addr:    cfg.HTTPAddr,
			Handler: router,
		}
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Failed to start HTTP server: %v", err)
		}
	}()

	// Join the cluster if a join address was provided
	if cfg.JoinAddr != "" {
		maxRetries := 5
		retryDelay := 3 * time.Second

		for i := 0; i < maxRetries; i++ {
			err := joinCluster(cfg.JoinAddr, cfg.NodeID, cfg.RaftAddr)
			if err == nil {
				log.Printf("Successfully joined cluster")
				break
			}
			if i < maxRetries-1 {
				log.Printf("Failed to join cluster (attempt %d/%d): %v", i+1, maxRetries, err)
				log.Printf("Retrying in %v...", retryDelay)
				time.Sleep(retryDelay)
			} else {
				log.Printf("Failed to join cluster after %d attempts: %v", maxRetries, err)
			}
		}
	}

	// Handle shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down...")

	// Shutdown Raft node
	if err := node.Shutdown(); err != nil {
		log.Printf("Error shutting down Raft node: %v", err)
	}

	log.Println("Shutdown complete")
}
