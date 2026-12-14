package raft

import (
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func newLeaseCluster(t *testing.T) (map[uint64]*RawNode, map[uint64]*MemoryStorage) {
	t.Helper()
	nodes := map[uint64]*RawNode{}
	stores := map[uint64]*MemoryStorage{}
	initSnap := &pb.Snapshot{
		Metadata: &pb.SnapshotMetadata{
			Index:     new(uint64(1)),
			Term:      new(uint64(1)),
			ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}},
		},
	}
	for _, id := range []uint64{1, 2, 3} {
		ms := NewMemoryStorage()
		if err := ms.ApplySnapshot(initSnap); err != nil {
			t.Fatal(err)
		}
		rn, err := NewRawNode(&Config{
			ID:              id,
			ElectionTick:    10,
			HeartbeatTick:   1,
			Storage:         ms,
			MaxSizePerMsg:   1 << 20,
			MaxInflightMsgs: 256,
			CheckQuorum:     true,
			ReadOnlyOption:  ReadOnlyLeaseBased,
		})
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = rn
		stores[id] = ms
	}
	return nodes, stores
}

func drainLeaseCluster(nodes map[uint64]*RawNode, stores map[uint64]*MemoryStorage, queue *[]*pb.Message, blockNode1 bool) {
	for round := 0; round < 30; round++ {
		progressed := false
		for _, id := range []uint64{1, 2, 3} {
			rn := nodes[id]
			if !rn.HasReady() {
				continue
			}
			progressed = true
			rd := rn.Ready()
			if len(rd.Entries) > 0 {
				_ = stores[id].Append(rd.Entries)
			}
			if !IsEmptyHardState(rd.HardState) {
				_ = stores[id].SetHardState(rd.HardState)
			}
			for _, ent := range rd.CommittedEntries {
				if ent.GetType() == pb.EntryConfChange {
					var cc pb.ConfChange
					if len(ent.GetData()) > 0 {
						_ = proto.Unmarshal(ent.GetData(), &cc)
					}
					rn.ApplyConfChange(&cc)
				}
			}
			*queue = append(*queue, rd.Messages...)
			rn.Advance(rd)
		}
		var nextQ []*pb.Message
		for _, m := range *queue {
			if blockNode1 && (m.GetFrom() == 1 || m.GetTo() == 1) {
				nextQ = append(nextQ, m)
				continue
			}
			progressed = true
			_ = nodes[m.GetTo()].Step(m)
		}
		*queue = nextQ
		if !progressed {
			break
		}
	}
}

// TestReadOnlyLeaseBasedStaleDuringLeaderTransfer verifies that a leader using
// ReadOnlyLeaseBased with CheckQuorum=true and ZERO clock drift cannot serve a
// stale ReadIndex after initiating TransferLeader (which authorizes the
// transferee to bypass followers' CheckQuorum lease via campaignTransfer).
func TestReadOnlyLeaseBasedStaleDuringLeaderTransfer(t *testing.T) {
	nodes, stores := newLeaseCluster(t)
	var queue []*pb.Message

	// 1. Elect node 1 as leader and commit "v1".
	if err := nodes[1].Campaign(); err != nil {
		t.Fatal(err)
	}
	drainLeaseCluster(nodes, stores, &queue, false)
	if nodes[1].BasicStatus().RaftState != StateLeader {
		t.Fatalf("expected node 1 to be leader, got %v", nodes[1].BasicStatus().RaftState)
	}
	if err := nodes[1].Propose([]byte("v1")); err != nil {
		t.Fatal(err)
	}
	drainLeaseCluster(nodes, stores, &queue, false)
	commitBefore := nodes[1].BasicStatus().GetCommit()

	// 2. Node 1 initiates leadership transfer to node 2. Deliver MsgTimeoutNow
	// to node 2, while messages back to node 1 remain in flight (0 ticks elapsed).
	nodes[1].TransferLeader(2)
	rd1 := nodes[1].Ready()
	var timeoutMsg *pb.Message
	for _, m := range rd1.Messages {
		if m.GetType() == pb.MsgTimeoutNow {
			timeoutMsg = m
		}
	}
	nodes[1].Advance(rd1)
	if timeoutMsg == nil {
		t.Fatal("expected MsgTimeoutNow")
	}

	if err := nodes[2].Step(timeoutMsg); err != nil {
		t.Fatal(err)
	}
	drainLeaseCluster(nodes, stores, &queue, true)
	if nodes[2].BasicStatus().RaftState != StateLeader {
		t.Fatalf("expected node 2 to become leader via transfer, got %v", nodes[2].BasicStatus().RaftState)
	}

	// 3. New leader (node 2) commits "v2" across quorum {2, 3}.
	if err := nodes[2].Propose([]byte("v2")); err != nil {
		t.Fatal(err)
	}
	drainLeaseCluster(nodes, stores, &queue, true)
	commitAfter := nodes[2].BasicStatus().GetCommit()
	if commitAfter <= commitBefore {
		t.Fatalf("expected commit to advance: before=%d after=%d", commitBefore, commitAfter)
	}

	// 4. With zero clock ticks elapsed, issue ReadIndex on old leader (node 1).
	// It must NOT immediately return its stale commit index.
	nodes[1].ReadIndex([]byte("linearizable-read"))
	if nodes[1].HasReady() {
		rd := nodes[1].Ready()
		for _, rs := range rd.ReadStates {
			if string(rs.RequestCtx) == "linearizable-read" && rs.Index < commitAfter {
				t.Fatalf("stale ReadIndex %d < committed %d returned by ReadOnlyLeaseBased during leader transfer",
					rs.Index, commitAfter)
			}
		}
		nodes[1].Advance(rd)
	}
}

// TestReadOnlyLeaseBasedStaleAfterSelfRemoval verifies that a leader that
// removed itself from the voting configuration (with default StepDownOnRemoval=false)
// does not answer ReadOnlyLeaseBased ReadIndex locally without quorum confirmation.
func TestReadOnlyLeaseBasedStaleAfterSelfRemoval(t *testing.T) {
	nodes, stores := newLeaseCluster(t)
	var queue []*pb.Message

	if err := nodes[1].Campaign(); err != nil {
		t.Fatal(err)
	}
	drainLeaseCluster(nodes, stores, &queue, false)
	if err := nodes[1].ProposeConfChange(&pb.ConfChange{
		Type:   pb.ConfChangeRemoveNode.Enum(),
		NodeId: new(uint64(1)),
	}); err != nil {
		t.Fatal(err)
	}
	drainLeaseCluster(nodes, stores, &queue, false)

	// Node 1 is still StateLeader (StepDownOnRemoval=false), but no longer a voter.
	if nodes[1].BasicStatus().RaftState != StateLeader {
		t.Fatalf("expected node 1 to remain StateLeader with StepDownOnRemoval=false")
	}
	commitBefore := nodes[1].BasicStatus().GetCommit()

	// Node 2 campaigns via MsgTimeoutNow / forced campaign or after lease expiry,
	// and commits a new entry on {2, 3} while messages to removed node 1 are delayed.
	_ = nodes[2].Step(&pb.Message{Type: pb.MsgTimeoutNow.Enum(), From: new(uint64(1)), To: new(uint64(2))})
	drainLeaseCluster(nodes, stores, &queue, true)
	if nodes[2].BasicStatus().RaftState != StateLeader {
		t.Fatalf("expected node 2 to become leader, got %v", nodes[2].BasicStatus().RaftState)
	}
	if err := nodes[2].Propose([]byte("after-removal")); err != nil {
		t.Fatal(err)
	}
	drainLeaseCluster(nodes, stores, &queue, true)
	commitAfter := nodes[2].BasicStatus().GetCommit()
	if commitAfter <= commitBefore {
		t.Fatalf("expected commit to advance: before=%d after=%d", commitBefore, commitAfter)
	}

	// Removed leader (node 1) must NOT answer ReadIndex locally with stale index.
	nodes[1].ReadIndex([]byte("read-after-removal"))
	if nodes[1].HasReady() {
		rd := nodes[1].Ready()
		for _, rs := range rd.ReadStates {
			if string(rs.RequestCtx) == "read-after-removal" && rs.Index < commitAfter {
				t.Fatalf("stale ReadIndex %d < committed %d returned by removed ReadOnlyLeaseBased leader",
					rs.Index, commitAfter)
			}
		}
		nodes[1].Advance(rd)
	}
}
