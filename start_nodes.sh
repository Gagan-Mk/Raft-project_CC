#!/bin/bash

# Kill any existing processes
echo "Killing any existing raft3d processes..."
pkill raft3d
sleep 2

# Remove old data directories
echo "Cleaning up old data directories..."
rm -rf data/node1 data/node2 data/node3

# Create data directories
echo "Creating fresh data directories..."
mkdir -p data/node1 data/node2 data/node3

# Start Node 1 (Bootstrap node)
echo "Starting Node 1 (bootstrap node)..."
./raft3d -id node1 -raft-addr localhost:12000 -raft-dir data/node1 -http-addr localhost:9001 -bootstrap -peers localhost:12001,localhost:12002 &

# Wait for node 1 to start and become leader
echo "Waiting for node 1 to start and become leader..."
sleep 15

# Check if node 1 is up
echo "Checking if node 1 is ready..."
curl -s http://localhost:9001/api/v1/status
echo

# Start Node 2
echo "Starting Node 2..."
./raft3d -id node2 -raft-addr localhost:12001 -raft-dir data/node2 -http-addr localhost:9002 -join http://localhost:9001 &

# Wait for node 2 to join
echo "Waiting for node 2 to join..."
sleep 10

# Check if node 2 joined
echo "Checking if node 2 joined..."
curl -s http://localhost:9002/api/v1/status
echo

# Start Node 3
echo "Starting Node 3..."
./raft3d -id node3 -raft-addr localhost:12002 -raft-dir data/node3 -http-addr localhost:9003 -join http://localhost:9001 &

echo "Waiting for cluster to stabilize..."
sleep 15

echo "Checking final cluster status..."
echo "Node 1 status:"
curl -s http://localhost:9001/api/v1/status
echo
echo "Node 2 status:"
curl -s http://localhost:9002/api/v1/status
echo
echo "Node 3 status:"
curl -s http://localhost:9003/api/v1/status
echo

echo "Press Ctrl+C to stop all nodes."
wait 