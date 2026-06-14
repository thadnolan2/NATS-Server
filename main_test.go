package main

import (
	"testing"
)

func TestJetStreamClusterConsumerLeaderElectionBatchAck(t *testing.T) {
	c := NewCluster()
	c.ElectLeader(0)

	leader := c.GetLeader()
	if leader == nil || leader.ID != 0 {
		t.Fatalf("Expected Node 0 to be leader")
	}

	// Deliver 1000 messages
	totalMessages := uint64(1000)
	leader.mu.Lock()
	for i := uint64(1); i <= totalMessages; i++ {
		leader.State.Pending[i] = true
		leader.State.Delivered[i] = 1
	}
	leader.mu.Unlock()

	// Replicate initial delivery state to followers
	c.mu.Lock()
	for _, n := range c.Nodes {
		if n.ID != 0 {
			n.mu.Lock()
			for i := uint64(1); i <= totalMessages; i++ {
				n.State.Pending[i] = true
				n.State.Delivered[i] = 1
			}
			n.mu.Unlock()
		}
	}
	c.mu.Unlock()

	// Process batch acknowledgments in chunks of 100
	for chunk := uint64(1); chunk <= 5; chunk++ {
		ackFloor := chunk * 100
		var ackedSeqs []uint64
		for i := (chunk-1)*100 + 1; i <= ackFloor; i++ {
			ackedSeqs = append(ackedSeqs, i)
		}
		success := c.ProposeBatchAck(ackFloor, ackedSeqs)
		if !success {
			t.Fatalf("Failed to commit batch ack for chunk %d", chunk)
		}
	}

	// Verify committed state on leader
	leader.mu.Lock()
	if leader.State.AckFloor != 500 {
		t.Errorf("Expected AckFloor to be 500, got %d", leader.State.AckFloor)
	}
	if len(leader.State.Pending) != 500 {
		t.Errorf("Expected 500 pending messages, got %d", len(leader.State.Pending))
	}
	leader.mu.Unlock()

	// Now propose batch ack for chunk 6 (501-600), but simulate leader step down before it is committed
	leader.mu.Lock()
	uncommittedState := leader.State.Clone()
	uncommittedState.AckFloor = 600
	for i := uint64(501); i <= 600; i++ {
		delete(uncommittedState.Pending, i)
	}
	uncommittedEntry := LogEntry{
		Index: uint64(len(leader.Log)),
		Term:  leader.Term,
		State: uncommittedState,
	}
	leader.Log = append(leader.Log, uncommittedEntry)
	leader.mu.Unlock()

	// Force step down
	c.StepDown()

	// Elect new leader (Node 1)
	c.ElectLeader(1)

	newLeader := c.GetLeader()
	if newLeader == nil || newLeader.ID != 1 {
		t.Fatalf("Expected Node 1 to be the new leader")
	}

	newLeader.mu.Lock()
	defer newLeader.mu.Unlock()

	// The new leader must have reconstructed state from the last committed index (500)
	// and discarded the uncommitted state (600)
	if newLeader.State.AckFloor != 500 {
		t.Errorf("Expected new leader AckFloor to be 500, got %d", newLeader.State.AckFloor)
	}

	// Messages 501-600 must still be in the pending map (not skipped/lost)
	for i := uint64(501); i <= 600; i++ {
		if !newLeader.State.Pending[i] {
			t.Errorf("Message %d was skipped/lost during leader election", i)
		}
	}

	// Total pending should be 500 (501 to 1000)
	if len(newLeader.State.Pending) != 500 {
		t.Errorf("Expected 500 pending messages on new leader, got %d", len(newLeader.State.Pending))
	}
}

func TestIdempotentStateApplication(t *testing.T) {
	node := NewRaftNode(0)

	state1 := ConsumerState{
		AckFloor:  10,
		Pending:   map[uint64]bool{11: true, 12: true},
		Delivered: map[uint64]int{11: 1, 12: 1},
	}
	entry1 := LogEntry{Index: 1, Term: 1, State: state1}

	// First application should succeed
	if !node.ApplyStateUpdate(entry1) {
		t.Errorf("Expected first application of entry1 to succeed")
	}

	// Duplicate application should be ignored (idempotency)
	if node.ApplyStateUpdate(entry1) {
		t.Errorf("Expected duplicate application of entry1 to be ignored")
	}

	// Out-of-order / gap application should be handled gracefully (ignored/rejected)
	state3 := ConsumerState{
		AckFloor:  30,
		Pending:   map[uint64]bool{},
		Delivered: map[uint64]int{},
	}
	entry3 := LogEntry{Index: 3, Term: 1, State: state3}
	if node.ApplyStateUpdate(entry3) {
		t.Errorf("Expected out-of-order entry3 (gap) to be rejected/ignored")
	}

	// Correct next entry should succeed
	state2 := ConsumerState{
		AckFloor:  20,
		Pending:   map[uint64]bool{21: true},
		Delivered: map[uint64]int{21: 1},
	}
	entry2 := LogEntry{Index: 2, Term: 1, State: state2}
	if !node.ApplyStateUpdate(entry2) {
		t.Errorf("Expected sequential entry2 to succeed")
	}
}
