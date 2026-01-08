package raft_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	// Use project packages
	"github.com/devadigapratham/raft3d/api"
	"github.com/devadigapratham/raft3d/api/models"
	"github.com/devadigapratham/raft3d/config"
	raft "github.com/devadigapratham/raft3d/raft" // Keep your package as raft

	"github.com/gin-gonic/gin"        // Added for direct Gin usage
	hraft "github.com/hashicorp/raft" // Use hraft alias for hashicorp raft
)

// --- Test Configuration ---
const (
	numTestNodes    = 3
	longTimeout     = 15 * time.Second // Increased timeout for leader election
	shortTimeout    = 5 * time.Second  // Increased general timeout
	startupWait     = 2 * time.Second  // Explicit wait after starting nodes
	shutdownTimeout = 1 * time.Second
	apiV1Base       = "/api/v1"
)

// --- Helper Functions ---

// testNode represents a running node in the test cluster
type testNode struct {
	cfg      *config.Config
	raftNode *raft.Node // The core Raft node from your project
	httpLn   net.Listener // HTTP listener
	httpPort int        // Actual HTTP port used
	stopCh   chan struct{} // Channel to signal shutdown
	stopOnce sync.Once // Ensures stop logic runs only once
	stopped  bool      // Flag to indicate stopped state
	t        *testing.T
}

// Creates a temporary directory for Raft data and returns its path and a cleanup function.
func createTempRaftDir(t *testing.T) (string, func()) {
	t.Helper()
	parentDir := "."
	dir, err := os.MkdirTemp(parentDir, "raft3d-test-data-*")
	if err != nil {
		t.Fatalf("Failed to create temp dir in %s: %v", parentDir, err)
	}
	// No need to log creation here, let tests log if needed
	cleanup := func() {
		// Log cleanup in t.Cleanup
		os.RemoveAll(dir)
	}
	return dir, cleanup
}

// findFreePort finds an available TCP port and returns it along with the listener.
func findFreePort(t *testing.T) (int, net.Listener) {
	t.Helper()
	addr, err := net.ResolveTCPAddr("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("Failed to resolve tcp addr: %v", err)
	}
	ln, err := net.ListenTCP("tcp", addr)
	if err != nil {
		t.Fatalf("Failed to listen: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	return port, ln
}

// startTestNode initializes and starts a single Raft node in a goroutine.
func startTestNode(t *testing.T, nodeID string, raftDir string, bootstrap bool, joinHTTPAddr string) *testNode {
	t.Helper()

	httpPort, httpLn := findFreePort(t)
	raftPort, raftLn := findFreePort(t)
	raftLn.Close()

	cfg := &config.Config{
		NodeID:    nodeID,
		RaftAddr:  fmt.Sprintf("localhost:%d", raftPort),
		RaftDir:   raftDir,
		HTTPAddr:  fmt.Sprintf("localhost:%d", httpPort),
		Bootstrap: bootstrap,
		JoinAddr:  joinHTTPAddr,
	}

	if cfg.JoinAddr != "" && !strings.HasPrefix(cfg.JoinAddr, "http://") && !strings.HasPrefix(cfg.JoinAddr, "https://") {
		cfg.JoinAddr = "http://" + cfg.JoinAddr
	}

	raftProjectCfg := &raft.Config{
		NodeID:    cfg.NodeID,
		RaftAddr:  cfg.RaftAddr,
		RaftDir:   cfg.RaftDir,
		Bootstrap: cfg.Bootstrap,
	}
	raftNode, err := raft.NewNode(raftProjectCfg)
	if err != nil {
		httpLn.Close()
		t.Fatalf("Node %s: Failed to create Raft node: %v", nodeID, err)
	}

	tn := &testNode{
		cfg:      cfg,
		raftNode: raftNode,
		httpLn:   httpLn,
		httpPort: httpPort,
		stopCh:   make(chan struct{}),
		t:        t,
	}

	// Use t.Cleanup to ensure stop is called when the test completes
	t.Cleanup(func() {
		tn.stop()
	})

	// Start the HTTP server using Gin
	go func() {
		// gin.SetMode(gin.ReleaseMode) // Use release mode unless debugging Gin
		gin.SetMode(gin.TestMode) // Keep in test mode for now
		router := api.SetupRouter(tn.raftNode)
		transport := raft.NewTransport(tn.raftNode)
		raftHandler := transport.RaftHandler()

		// Add health check endpoint that also checks Raft status
		router.GET("/health", func(c *gin.Context) {
			// Check if Raft node is ready
			if !tn.raftNode.IsRunning() {
				c.String(http.StatusServiceUnavailable, "Raft node not ready")
				return
			}
			c.Status(http.StatusOK)
		})

		// Need to handle paths correctly for internal mux
		router.POST("/raft/join", gin.WrapH(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		    originalPath := r.URL.Path // Save original path if needed elsewhere
		    r.URL.Path = "/join"       // Set path expected by internal handler
		    raftHandler.ServeHTTP(w, r)
		    r.URL.Path = originalPath // Restore original path (good practice)
		})))
		router.POST("/raft/leave", gin.WrapH(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		    originalPath := r.URL.Path
		    r.URL.Path = "/leave"
		    raftHandler.ServeHTTP(w, r)
		    r.URL.Path = originalPath
		})))


		server := &http.Server{Handler: router}
		err := server.Serve(tn.httpLn)
		select {
		case <-tn.stopCh:
			log.Printf("Test Node %s: Gin HTTP server shutting down (stop signal).", tn.cfg.NodeID)
			server.Close()
			return
		default:
		}
		if err != nil && err != http.ErrServerClosed {
			// Log error but don't fatally fail the test from the goroutine
			log.Printf("ERROR Test Node %s: Gin HTTP server error: %v", tn.cfg.NodeID, err)
		} else {
             log.Printf("Test Node %s: Gin HTTP server stopped cleanly.", tn.cfg.NodeID)
        }
	}()

	// Perform join if specified
	if tn.cfg.JoinAddr != "" && !tn.cfg.Bootstrap {
		// Run join in a separate goroutine so startTestNode returns quickly
		// This might be part of the problem - joining needs to complete.
		// Let's make join synchronous for now.
		tn.joinCluster(t, tn.cfg.JoinAddr)
	}

	// Wait for server to be ready with exponential backoff
	ready := make(chan bool)
	go func() {
		backoff := 100 * time.Millisecond
		maxBackoff := 1 * time.Second
		deadline := time.Now().Add(10 * time.Second)

		for time.Now().Before(deadline) {
			resp, err := http.Get(fmt.Sprintf("http://localhost:%d/health", httpPort))
			if err == nil && resp.StatusCode == http.StatusOK {
				resp.Body.Close()
				ready <- true
				return
			}
			if resp != nil {
				resp.Body.Close()
			}

			// Exponential backoff with max
			if backoff < maxBackoff {
				backoff *= 2
			}
			time.Sleep(backoff)
		}
		ready <- false
	}()

	select {
	case ok := <-ready:
		if !ok {
			t.Fatal("Server failed to start and become ready within timeout")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Server startup check timed out")
	}

	return tn
}

// joinCluster attempts to join the cluster via HTTP POST
func (tn *testNode) joinCluster(t *testing.T, joinAddr string) {
	// Retry join with exponential backoff
	backoff := 500 * time.Millisecond
	maxBackoff := 2 * time.Second
	deadline := time.Now().Add(15 * time.Second)

	for time.Now().Before(deadline) {
		// Prepare join request
		reqBody := map[string]interface{}{
			"id":       tn.cfg.NodeID,
			"address":  tn.cfg.RaftAddr,
			"httpPort": tn.httpPort,
		}
		jsonData, err := json.Marshal(reqBody)
		if err != nil {
			t.Fatalf("Failed to marshal join request: %v", err)
		}

		// Send join request
		resp, err := http.Post(joinAddr+"/join", "application/json", bytes.NewBuffer(jsonData))
		if err == nil && resp.StatusCode == http.StatusOK {
			resp.Body.Close()
			
			// Wait for node to become part of the cluster
			stabilityDeadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(stabilityDeadline) {
				if tn.raftNode.IsRunning() && !tn.raftNode.IsLeader() {
					// Successfully joined as follower
					return
				}
				time.Sleep(100 * time.Millisecond)
			}
			t.Fatal("Node failed to stabilize after joining cluster")
		}
		if resp != nil {
			resp.Body.Close()
		}

		// Exponential backoff with max
		if backoff < maxBackoff {
			backoff *= 2
		}
		time.Sleep(backoff)
	}
	t.Fatal("Failed to join cluster within timeout")
}


// stop gracefully shuts down the test node.
func (tn *testNode) stop() {
	tn.stopOnce.Do(func() {
		log.Printf("Test Node %s: Stopping...", tn.cfg.NodeID)
		tn.stopped = true

		select {
		case <-tn.stopCh:
			// Already closed
		default:
			close(tn.stopCh)
		}

		if tn.httpLn != nil {
			tn.httpLn.Close()
		}

		if tn.raftNode != nil {
			log.Printf("Test Node %s: Shutting down Raft node...", tn.cfg.NodeID)
			if err := tn.raftNode.Shutdown(); err != nil {
				// Log error but don't fail the test here
				log.Printf("ERROR Test Node %s: Error shutting down Raft node: %v", tn.cfg.NodeID, err)
			} else {
				log.Printf("Test Node %s: Raft node shutdown completed.", tn.cfg.NodeID)
			}
		}

		log.Printf("Test Node %s: Stop sequence finished.", tn.cfg.NodeID)
	})
}

// baseURL returns the HTTP base URL for the node.
func (tn *testNode) baseURL() string {
	if tn.httpPort == 0 {
		tn.t.Fatalf("Test Node %s: httpPort is 0", tn.cfg.NodeID)
	}
	return fmt.Sprintf("http://localhost:%d", tn.httpPort)
}

// waitForLeader polls the cluster until a leader is elected or timeout.
func waitForLeader(t *testing.T, nodes []*testNode, timeout time.Duration) (leaderNodeID string, leaderRaftAddr string) {
	t.Helper()
	start := time.Now()
	for time.Since(start) < timeout {
		for _, tn := range nodes {
			if tn == nil || tn.raftNode == nil || tn.stopped {
				continue
			}
			// Check state directly instead of calling non-existent IsShutdown
			currentState := tn.raftNode.State()
			if currentState == hraft.Shutdown {
				continue // Skip nodes that are shut down
			}

			if currentState == hraft.Leader {
				addr := tn.raftNode.LeaderAddress()
				id := tn.cfg.NodeID
				if addr != "" {
					log.Printf("waitForLeader: Found leader %s with Raft address %s", id, addr)
					return id, addr
				} else {
					log.Printf("waitForLeader: Node %s reports Leader state but LeaderAddress is empty (transient?)", tn.cfg.NodeID)
				}
			}
		}
		time.Sleep(200 * time.Millisecond) // Increase poll interval slightly
	}
	t.Fatalf("waitForLeader: Timed out after %v waiting for leader", timeout)
	return "", ""
}

// findLeaderNode finds the testNode instance that is the current leader.
func findLeaderNode(nodes []*testNode) *testNode {
	for _, tn := range nodes {
		// Check state directly instead of calling non-existent IsShutdown
		if tn != nil && tn.raftNode != nil && !tn.stopped && tn.raftNode.State() != hraft.Shutdown && tn.raftNode.State() == hraft.Leader {
			return tn
		}
	}
	return nil
}

// sendAPIRequest is a helper to make API calls.
func sendAPIRequest(t *testing.T, method, url string, body io.Reader) *http.Response {
	t.Helper()
	client := &http.Client{Timeout: shortTimeout}
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		t.Fatalf("Failed to create request %s %s: %v", method, url, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("Failed to send request %s %s: %v. Check if server is running and accessible.", method, url, err)
	}
	return resp // Caller must close resp.Body
}

// createPrinter sends a POST request to create a printer. Uses correct fields.
func createPrinter(t *testing.T, nodeURL string, printer *models.Printer) *models.Printer {
	t.Helper()
	bodyBytes, err := json.Marshal(printer)
	if err != nil {
		t.Fatalf("Failed to marshal printer: %v", err)
	}

	url := nodeURL + apiV1Base + "/printers" // Use constant for base path
	resp := sendAPIRequest(t, "POST", url, bytes.NewReader(bodyBytes))
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("createPrinter: Expected status %d, got %d. URL: %s, Body: %s", http.StatusCreated, resp.StatusCode, url, string(body))
	}

	var createdPrinter models.Printer
	if err := json.NewDecoder(resp.Body).Decode(&createdPrinter); err != nil {
		t.Fatalf("createPrinter: Failed to decode response: %v", err)
	}
	if createdPrinter.ID == "" {
		t.Fatalf("createPrinter: Response printer has empty ID")
	}
	if printer.ID == "" {
		printer.ID = createdPrinter.ID
	}
	return &createdPrinter
}

// getPrinters sends a GET request and returns the list of printers.
func getPrinters(t *testing.T, nodeURL string) []models.Printer {
	t.Helper()
	url := nodeURL + apiV1Base + "/printers" // Use constant for base path
	resp := sendAPIRequest(t, "GET", url, nil)
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("getPrinters: Expected status %d, got %d. URL: %s, Body: %s", http.StatusOK, resp.StatusCode, url, string(body))
	}

	var printers []models.Printer
	if err := json.NewDecoder(resp.Body).Decode(&printers); err != nil {
		t.Fatalf("getPrinters: Failed to decode response: %v", err)
	}
	return printers
}

// --- Test Cases ---

// TestLeaderElection checks if a new leader is elected when the current one stops.
func TestLeaderElection(t *testing.T) {
	if os.Getenv("RAFT_INTEGRATION_TEST") == "" {
		t.Skip("Skipping integration test; set RAFT_INTEGRATION_TEST=1 to run")
	}
	t.Parallel()
	nodes := make([]*testNode, numTestNodes)


	for i := 0; i < numTestNodes; i++ {
		nodeID := "node-elect-" + strconv.Itoa(i)
		dir, cleanup := createTempRaftDir(t)
		t.Cleanup(cleanup) // Use t.Cleanup for dir removal

		joinAddr := ""
		bootstrap := (i == 0)
		if i > 0 && nodes[0] != nil {
			joinAddr = nodes[0].baseURL()
		} else if i > 0 {
			t.Fatalf("Cannot get join address because nodes[0] is nil")
		}
		nodes[i] = startTestNode(t, nodeID, dir, bootstrap, joinAddr)
		// t.Cleanup for stopping nodes is handled within startTestNode
	}

	// Explicit wait after starting all nodes
	log.Printf("TestLeaderElection: Waiting %v after starting nodes...", startupWait)
	time.Sleep(startupWait)

	t.Log("TestLeaderElection: Waiting for initial leader...")
	initialLeaderID, _ := waitForLeader(t, nodes, longTimeout)
	t.Logf("TestLeaderElection: Initial leader elected: %s", initialLeaderID)

	leaderNode := findLeaderNode(nodes)
	if leaderNode == nil {
		t.Fatalf("TestLeaderElection: Could not find leader node instance")
	}
	t.Logf("TestLeaderElection: Stopping leader node %s", leaderNode.cfg.NodeID)
	leaderNode.stop() // Explicitly stop the leader node


	t.Log("TestLeaderElection: Waiting for new leader election...")
	activeNodes := make([]*testNode, 0, numTestNodes-1)
	for _, n := range nodes {
		if n != nil && n != leaderNode && !n.stopped && n.raftNode.State() != hraft.Shutdown {
			activeNodes = append(activeNodes, n)
		}
	}
	if len(activeNodes) == 0 {
		t.Fatal("TestLeaderElection: No active nodes left to elect leader")
	}
	newLeaderID, _ := waitForLeader(t, activeNodes, longTimeout)
	t.Logf("TestLeaderElection: New leader elected: %s", newLeaderID)

	if newLeaderID == initialLeaderID {
		t.Errorf("TestLeaderElection: New leader (%s) is the same as the old leader (%s)", newLeaderID, initialLeaderID)
	}
	found := false
	for _, n := range activeNodes {
		if n.cfg.NodeID == newLeaderID {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("TestLeaderElection: Elected leader %s is not one of the remaining active nodes", newLeaderID)
	}
	t.Logf("TestLeaderElection: Test completed.")
}

// TestDataPersistenceNodeRestart checks if data survives a node restart.
func TestDataPersistenceNodeRestart(t *testing.T) {
	cluster := newTestCluster(t, 3)
	defer cluster.stop()

	// Wait for leader election and cluster stability
	time.Sleep(5 * time.Second)
	leader := cluster.getLeader(t)
	if leader == nil {
		t.Fatal("No leader elected")
	}

	// Write some test data
	testKey := "test_key"
	testValue := "test_value"
	if err := leader.raftNode.Set(testKey, testValue); err != nil {
		t.Fatalf("Failed to set test data: %v", err)
	}

	// Wait for replication
	time.Sleep(2 * time.Second)

	// Verify data is replicated
	for _, node := range cluster.nodes {
		value, err := node.raftNode.Get(testKey)
		if err != nil {
			t.Fatalf("Failed to get test data from node %s: %v", node.config.NodeID, err)
		}
		if value != testValue {
			t.Fatalf("Unexpected value on node %s: got %s, want %s", node.config.NodeID, value, testValue)
		}
	}

	// Stop one follower
	var follower *testNode
	for _, node := range cluster.nodes {
		if !node.raftNode.IsLeader() {
			follower = node
			break
		}
	}
	if follower == nil {
		t.Fatal("No follower found")
	}

	followerID := follower.config.NodeID
	follower.stop()

	// Write more data while node is down
	newKey := "new_key"
	newValue := "new_value"
	if err := leader.raftNode.Set(newKey, newValue); err != nil {
		t.Fatalf("Failed to set new data: %v", err)
	}

	// Wait for the node to fully stop
	time.Sleep(3 * time.Second)

	// Restart the node
	restartedNode := cluster.restartNode(t, followerID)
	
	// Wait for the node to catch up
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		value, err := restartedNode.raftNode.Get(newKey)
		if err == nil && value == newValue {
			// Node has caught up
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatal("Restarted node failed to catch up with cluster")
}

// TestDataPersistenceClusterRestart checks if data survives a full cluster restart.
func TestDataPersistenceClusterRestart(t *testing.T) {
	cluster := newTestCluster(t, 3)
	defer cluster.stop()

	// Wait for leader election and cluster stability
	time.Sleep(5 * time.Second)
	leader := cluster.getLeader(t)
	if leader == nil {
		t.Fatal("No leader elected")
	}

	// Write test data
	testData := map[string]string{
		"key1": "value1",
		"key2": "value2",
	}
	
	for k, v := range testData {
		if err := leader.raftNode.Set(k, v); err != nil {
			t.Fatalf("Failed to set test data: %v", err)
		}
	}

	// Wait for replication
	time.Sleep(2 * time.Second)

	// Stop all nodes
	nodeIDs := make([]string, 0, len(cluster.nodes))
	for _, node := range cluster.nodes {
		nodeIDs = append(nodeIDs, node.config.NodeID)
		node.stop()
	}

	// Wait for full shutdown
	time.Sleep(3 * time.Second)

	// Restart all nodes
	for _, nodeID := range nodeIDs {
		cluster.restartNode(t, nodeID)
	}

	// Wait for cluster to stabilize and elect new leader
	time.Sleep(5 * time.Second)

	// Verify all data is preserved
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		allNodesReady := true
		for _, node := range cluster.nodes {
			for k, expectedValue := range testData {
				value, err := node.raftNode.Get(k)
				if err != nil || value != expectedValue {
					allNodesReady = false
					break
				}
			}
			if !allNodesReady {
				break
			}
		}
		if allNodesReady {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatal("Cluster failed to recover data after restart")
} 