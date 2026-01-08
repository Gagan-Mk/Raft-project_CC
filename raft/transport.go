package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/hashicorp/raft"
)

// Transport provides methods for forwarding requests to the Raft leader
type Transport struct {
	node *Node
}

// NewTransport creates a new Transport
func NewTransport(node *Node) *Transport {
	return &Transport{
		node: node,
	}
}

// ForwardToLeader forwards a request to the Raft leader
func (t *Transport) ForwardToLeader(req *http.Request) (*http.Response, error) {
	leaderAddr := t.node.LeaderAddress()
	if leaderAddr == "" {
		return nil, fmt.Errorf("no leader available")
	}

	// Parse the leader address
	host, port, err := net.SplitHostPort(leaderAddr)
	if err != nil {
		return nil, fmt.Errorf("invalid leader address: %v", err)
	}

	// Construct the URL using the leader's address
	url := fmt.Sprintf("http://%s:%s%s", host, port, req.URL.Path)

	var lastErr error
	maxRetries := 3
	retryDelay := 100 * time.Millisecond

	for i := 0; i < maxRetries; i++ {
		// Create new request
		newReq, err := http.NewRequest(req.Method, url, req.Body)
		if err != nil {
			lastErr = fmt.Errorf("failed to create request: %v", err)
			time.Sleep(retryDelay)
			continue
		}

		// Copy headers
		for k, v := range req.Header {
			newReq.Header[k] = v
		}

		// Send request
		client := &http.Client{
			Timeout: 5 * time.Second,
		}
		resp, err := client.Do(newReq)
		if err != nil {
			lastErr = err
			time.Sleep(retryDelay)
			continue
		}

		return resp, nil
	}

	return nil, fmt.Errorf("failed to forward request after %d retries: %v", maxRetries, lastErr)
}

// JoinCluster joins a node to the Raft cluster
func (t *Transport) JoinCluster(nodeID, nodeAddr string) error {
	// Get current leader
	leaderAddr := t.node.LeaderAddress()
	if leaderAddr == "" {
		return fmt.Errorf("no leader available")
	}

	// Parse leader address
	leaderParts := strings.Split(leaderAddr, ":")
	if len(leaderParts) != 2 {
		return fmt.Errorf("invalid leader address format: %s", leaderAddr)
	}

	// Get leader's HTTP port
	leaderPort, err := strconv.Atoi(leaderParts[1])
	if err != nil {
		return fmt.Errorf("invalid leader port: %v", err)
	}

	// Calculate HTTP port (leaderPort + 1000)
	httpPort := leaderPort + 1000

	// Prepare the request body
	body, err := json.Marshal(map[string]string{
		"node_id":   nodeID,
		"node_addr": nodeAddr,
	})
	if err != nil {
		return err
	}

	// Create request
	req, err := http.NewRequest("POST", fmt.Sprintf("http://localhost:%d/join", httpPort), bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("failed to create request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	// Send request directly to leader
	client := &http.Client{
		Timeout: 5 * time.Second,
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("join request failed with status %d", resp.StatusCode)
	}

	return nil
}

// LeaveCluster removes a node from the Raft cluster
func (t *Transport) LeaveCluster(nodeID string) error {
	// Prepare the request body
	body, err := json.Marshal(map[string]string{
		"node_id": nodeID,
	})
	if err != nil {
		return err
	}

	// Create request
	req, err := http.NewRequest("POST", "/leave", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("failed to create request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	// Forward to leader
	resp, err := t.ForwardToLeader(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("leave request failed with status %d", resp.StatusCode)
	}

	return nil
}

// RaftHandler returns an HTTP handler for Raft-related operations
func (t *Transport) RaftHandler() http.Handler {
	mux := http.NewServeMux()

	// Handler for joining the cluster
	mux.HandleFunc("/join", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		// Only the leader can add nodes
		if !t.node.Leader() {
			http.Error(w, "Not the leader", http.StatusConflict)
			return
		}

		// Parse the request
		var req struct {
			NodeID   string `json:"node_id"`
			NodeAddr string `json:"node_addr"`
		}

		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, fmt.Sprintf("Failed to decode request: %v", err), http.StatusBadRequest)
			return
		}

		// Add the node to the Raft cluster
		future := t.node.raft.AddVoter(
			raft.ServerID(req.NodeID),
			raft.ServerAddress(req.NodeAddr),
			0,
			0,
		)

		if err := future.Error(); err != nil {
			http.Error(w, fmt.Sprintf("Failed to add node: %v", err), http.StatusInternalServerError)
			return
		}

		w.WriteHeader(http.StatusOK)
	})

	// Handler for leaving the cluster
	mux.HandleFunc("/leave", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		// Only the leader can remove nodes
		if !t.node.Leader() {
			http.Error(w, "Not the leader", http.StatusConflict)
			return
		}

		// Parse the request
		var req struct {
			NodeID string `json:"node_id"`
		}

		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, fmt.Sprintf("Failed to decode request: %v", err), http.StatusBadRequest)
			return
		}

		// Remove the node from the Raft cluster
		future := t.node.raft.RemoveServer(raft.ServerID(req.NodeID), 0, 0)
		if err := future.Error(); err != nil {
			http.Error(w, fmt.Sprintf("Failed to remove node: %v", err), http.StatusInternalServerError)
			return
		}

		w.WriteHeader(http.StatusOK)
	})

	return mux
}
