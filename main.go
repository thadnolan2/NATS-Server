package main

import (
	"fmt"
	"sync"
)

// ConsumerState represents the state of a JetStream consumer.
type ConsumerState struct {
	AckFloor  uint64
	Pending   map[uint64]bool
	Delivered map[uint64]int // sequence -> delivery count
}

// Clone creates a deep copy of the ConsumerState.
func (cs ConsumerState) Clone() ConsumerState {
	pending := make(map[uint64]bool, len(cs.Pending))
	for k, v := range cs.Pending {
		pending[k] = v
	}
	delivered := make(map[uint64]int, len(cs.Delivered))
	for k, v := range cs.Delivered {
		delivered[k] = v
	}
	return ConsumerState{
		AckFloor:  cs.AckFloor,
		Pending:   pending,
		Delivered: delivered,
	}
}

// LogEntry represents a Raft log entry containing a consumer state update.
type LogEntry struct {
	Index uint64
	Term  uint64
	State ConsumerState
}

// RaftNode represents a node in the Raft cluster.
type RaftNode struct {
	mu        sync.Mutex
	ID        int
	State     ConsumerState
	Log       []LogEntry
	CommitIdx uint64
	IsLeader  bool
	Term      uint64
}

// NewRaftNode creates a new RaftNode.
func NewRaftNode(id int) *RaftNode {
	initialState := ConsumerState{
		AckFloor:  0,
		Pending:   make(map[uint64]bool),
		Delivered: make(map[uint64]int),
	}
	return &RaftNode{
		ID:    id,
		State: initialState,
		Log: []LogEntry{
			{Index: 0, Term: 0, State: initialState},
		},
		CommitIdx: 0,
		IsLeader:  false,
		Term:      0,
	}
}

// ApplyStateUpdate applies a replicated consumer state update to the node.
// It ensures idempotency by checking the entry index and term.
func (n *RaftNode) ApplyStateUpdate(entry LogEntry) bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	// Out-of-order or duplicate check
	if entry.Index <= n.CommitIdx {
		// Already applied or older state, ignore to ensure idempotency
		return false
	}

	// If there's a gap in the log, we handle it gracefully (e.g., reject or request sync)
	if entry.Index > n.CommitIdx+1 {
		// Interrupted or out-of-order log application handled gracefully
		return false
	}

	// Apply the state update
	n.State = entry.State.Clone()
	n.CommitIdx = entry.Index
	
	// Ensure the entry is in the log
	if entry.Index >= uint64(len(n.Log)) {
		n.Log = append(n.Log, entry)
	} else {
		n.Log[entry.Index] = entry
	}
	return true
}

// reconstructState reconstructs the consumer state from the committed log.
func (n *RaftNode) reconstructState() {
	// Find the last committed entry
	var lastCommitted LogEntry
	for _, entry := range n.Log {
		if entry.Index <= n.CommitIdx {
			lastCommitted = entry
		}
	}
	n.State = lastCommitted.State.Clone()
}

// Cluster represents a 3-node Raft cluster.
type Cluster struct {
	mu    sync.Mutex
	Nodes []*RaftNode
}

// NewCluster creates a 3-node cluster.
func NewCluster() *Cluster {
	c := &Cluster{
		Nodes: make([]*RaftNode, 3),
	}
	for i := 0; i < 3; i++ {
		c.Nodes[i] = NewRaftNode(i)
	}
	return c
}

// GetLeader returns the current leader node, or nil if none.
func (c *Cluster) GetLeader() *RaftNode {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, n := range c.Nodes {
		n.mu.Lock()
		isLeader := n.IsLeader
		n.mu.Unlock()
		if isLeader {
			return n
		}
	}
	return nil
}

// ElectLeader elects a node as leader.
func (c *Cluster) ElectLeader(id int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, n := range c.Nodes {
		n.mu.Lock()
		if n.ID == id {
			n.IsLeader = true
			n.Term++
			// Reconstruct state from the last committed log entry upon becoming leader
			n.reconstructState()
		} else {
			n.IsLeader = false
		}
		n.mu.Unlock()
	}
}

// ProposeBatchAck proposes a batch acknowledgment to the cluster.
func (c *Cluster) ProposeBatchAck(ackFloor uint64, ackedSeqs []uint64) bool {
	leader := c.GetLeader()
	if leader == nil {
		return false
	}

	leader.mu.Lock()
	// Create a new state based on the proposal
	newState := leader.State.Clone()
	newState.AckFloor = ackFloor
	for _, seq := range ackedSeqs {
		delete(newState.Pending, seq)
	}

	nextIndex := uint64(len(leader.Log))
	entry := LogEntry{
		Index: nextIndex,
		Term:  leader.Term,
		State: newState,
	}
	leader.Log = append(leader.Log, entry)
	leaderTerm := leader.Term
	leader.mu.Unlock()

	// Replicate to followers
	successCount := 1 // Leader itself
	var wg sync.WaitGroup

	c.mu.Lock()
	for _, n := range c.Nodes {
		if n.ID == leader.ID {
			continue
		}
		wg.Add(1)
		go func(node *RaftNode) {
			defer wg.Done()
			node.mu.Lock()
			defer node.mu.Unlock()

			// Simulate replication check
			// Append entry to follower's log
			node.Log = append(node.Log, entry)
			successCount++
		}(n)
	}
	c.mu.Unlock()

	// Wait for replication (simulated)
	wg.Wait()

	// Check if majority replicated
	if successCount >= 2 {
		leader.mu.Lock()
		// Only commit if we are still leader and term hasn't changed
		if leader.IsLeader && leader.Term == leaderTerm {
			leader.CommitIdx = nextIndex
			leader.State = newState.Clone()
			leader.mu.Unlock()

			// Update followers' commit index
			c.mu.Lock()
			for _, n := range c.Nodes {
				if n.ID != leader.ID {
					n.mu.Lock()
					n.CommitIdx = nextIndex
					n.State = newState.Clone() // Idempotent state application
					n.mu.Unlock()
				}
			}
			c.mu.Unlock()
			return true
		}
			leader.mu.Unlock()
	}

	return false
}

// StepDown forces the current leader to step down.
func (c *Cluster) StepDown() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, n := range c.Nodes {
		n.mu.Lock()
		n.IsLeader = false
		n.mu.Unlock()
	}
}

func main() {
	fmt.Println("JetStream Consumer Leader Election Batch Ack Simulation")
}
