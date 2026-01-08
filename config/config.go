package config

import (
	"flag"
	"fmt"
	"os"
	"strings"
)

// Config represents the application configuration
type Config struct {
	// Node configuration
	NodeID    string
	RaftAddr  string
	RaftDir   string
	HTTPAddr  string
	Bootstrap bool
	JoinAddr  string // Now expects HTTP address
	Peers     []string
}

// ParseFlags parses command line flags and returns a Config
func ParseFlags() *Config {
	config := &Config{}

	// Define flags
	flag.StringVar(&config.NodeID, "id", "", "Node ID (required)")
	flag.StringVar(&config.RaftAddr, "raft-addr", "", "Raft transport address (required, e.g., localhost:12000)")
	flag.StringVar(&config.RaftDir, "raft-dir", "", "Raft storage directory (required)")
	flag.StringVar(&config.HTTPAddr, "http-addr", "", "HTTP API address (required, e.g., localhost:8080)")
	flag.BoolVar(&config.Bootstrap, "bootstrap", false, "Bootstrap the cluster")
	flag.StringVar(&config.JoinAddr, "join", "", "HTTP address of an existing node to join (e.g., http://localhost:8080)")
	peersStr := flag.String("peers", "", "Comma-separated list of peer addresses")

	// Parse flags
	flag.Parse()

	// Validate required flags
	if config.NodeID == "" {
		fmt.Fprintf(os.Stderr, "Node ID is required\n")
		flag.Usage()
		os.Exit(1)
	}

	if config.RaftAddr == "" {
		fmt.Fprintf(os.Stderr, "Raft address is required\n")
		flag.Usage()
		os.Exit(1)
	}

	if config.RaftDir == "" {
		fmt.Fprintf(os.Stderr, "Raft directory is required\n")
		flag.Usage()
		os.Exit(1)
	}

	if config.HTTPAddr == "" {
		fmt.Fprintf(os.Stderr, "HTTP address is required\n")
		flag.Usage()
		os.Exit(1)
	}

	// Add http:// prefix to JoinAddr if not present
	if config.JoinAddr != "" && !strings.HasPrefix(config.JoinAddr, "http://") && !strings.HasPrefix(config.JoinAddr, "https://") {
		config.JoinAddr = "http://" + config.JoinAddr
		fmt.Fprintf(os.Stdout, "Prepended http:// to join address, now: %s\n", config.JoinAddr)
	}

	// Parse peers
	if *peersStr != "" {
		config.Peers = strings.Split(*peersStr, ",")
	}

	return config
}
