package raft

import (
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// TestMaxSizePerMsgZeroReadyDoesNotPanic verifies that configuring the
// documented MaxSizePerMsg = 0 ("at most one entry per message") with default
// MaxCommittedSizePerReady = 0 does not panic in RawNode.Ready() and makes
// progress applying all committed entries one at a time.
func TestMaxSizePerMsgZeroReadyDoesNotPanic(t *testing.T) {
	storage := NewMemoryStorage()
	cfg := &Config{
		ID:              1,
		ElectionTick:    5,
		HeartbeatTick:   1,
		Storage:         storage,
		MaxSizePerMsg:   0, // documented: "0 for at most one entry per message"
		MaxInflightMsgs: 16,
	}
	rn, err := NewRawNode(cfg)
	if err != nil {
		t.Fatalf("NewRawNode failed: %v", err)
	}
	peers := []Peer{{ID: 1}, {ID: 2}, {ID: 3}}
	if err := rn.Bootstrap(peers); err != nil {
		t.Fatalf("Bootstrap failed: %v", err)
	}

	var applied []uint64
	for i := 0; i < 10 && rn.HasReady(); i++ {
		rd := rn.Ready()
		if len(rd.Entries) > 0 {
			if err := storage.Append(rd.Entries); err != nil {
				t.Fatalf("storage.Append failed: %v", err)
			}
		}
		if !IsEmptyHardState(rd.HardState) {
			if err := storage.SetHardState(rd.HardState); err != nil {
				t.Fatalf("storage.SetHardState failed: %v", err)
			}
		}
		for _, e := range rd.CommittedEntries {
			applied = append(applied, e.GetIndex())
			if e.GetType() == pb.EntryConfChange {
				var cc pb.ConfChange
				if err := proto.Unmarshal(e.GetData(), &cc); err == nil {
					rn.ApplyConfChange(&cc)
				}
			}
		}
		rn.Advance(rd)
	}

	if len(applied) != len(peers) {
		t.Fatalf("expected %d bootstrap entries applied, got %d (%v)", len(peers), len(applied), applied)
	}
}
