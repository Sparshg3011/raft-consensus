// Package transport carries the Raft protocol between nodes over gRPC.
//
// The raft package knows nothing about any of this — it talks to the Transport
// and Handler interfaces. That separation is what lets the tests run a whole
// cluster in memory, with partitions, and no sockets at all.
package transport

import (
	"context"
	"fmt"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Sparshg3011/raft-consensus/internal/raft"
	"github.com/Sparshg3011/raft-consensus/internal/transport/raftpb"
)

// GRPC is the client side: it dials peers and sends them RPCs.
//
// Connections are made lazily and then kept. gRPC reconnects underneath us, so
// a peer that goes away and comes back needs no special handling here — calls
// fail while it is down and start working again when it returns.
type GRPC struct {
	mu     sync.Mutex
	addrs  map[raft.NodeID]string
	conns  map[raft.NodeID]*grpc.ClientConn
	closed bool
}

// NewGRPC builds a transport that can reach the given peers.
func NewGRPC(addrs map[raft.NodeID]string) *GRPC {
	copied := make(map[raft.NodeID]string, len(addrs))
	for id, addr := range addrs {
		copied[id] = addr
	}
	return &GRPC{
		addrs: copied,
		conns: make(map[raft.NodeID]*grpc.ClientConn),
	}
}

func (g *GRPC) client(to raft.NodeID) (raftpb.RaftClient, error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.closed {
		return nil, fmt.Errorf("transport: closed")
	}
	if conn, ok := g.conns[to]; ok {
		return raftpb.NewRaftClient(conn), nil
	}

	addr, ok := g.addrs[to]
	if !ok {
		return nil, fmt.Errorf("transport: no address for %s", to)
	}
	// Dial is lazy: it returns immediately and connects in the background, so
	// a node starting before its peers is not a problem.
	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("transport: dial %s: %w", to, err)
	}
	g.conns[to] = conn
	return raftpb.NewRaftClient(conn), nil
}

func (g *GRPC) RequestVote(ctx context.Context, to raft.NodeID, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	client, err := g.client(to)
	if err != nil {
		return nil, err
	}

	res, err := client.RequestVote(ctx, &raftpb.RequestVoteRequest{
		Term:         uint64(args.Term),
		CandidateId:  string(args.CandidateID),
		LastLogIndex: uint64(args.LastLogIndex),
		LastLogTerm:  uint64(args.LastLogTerm),
		PreVote:      args.PreVote,
	})
	if err != nil {
		return nil, err
	}
	return &raft.RequestVoteReply{
		Term:        raft.Term(res.Term),
		VoteGranted: res.VoteGranted,
	}, nil
}

func (g *GRPC) AppendEntries(ctx context.Context, to raft.NodeID, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	client, err := g.client(to)
	if err != nil {
		return nil, err
	}

	res, err := client.AppendEntries(ctx, &raftpb.AppendEntriesRequest{
		Term:         uint64(args.Term),
		LeaderId:     string(args.LeaderID),
		PrevLogIndex: uint64(args.PrevLogIndex),
		PrevLogTerm:  uint64(args.PrevLogTerm),
		Entries:      toProtoEntries(args.Entries),
		LeaderCommit: uint64(args.LeaderCommit),
	})
	if err != nil {
		return nil, err
	}
	return &raft.AppendEntriesReply{
		Term:          raft.Term(res.Term),
		Success:       res.Success,
		ConflictTerm:  raft.Term(res.ConflictTerm),
		ConflictIndex: raft.Index(res.ConflictIndex),
	}, nil
}

func (g *GRPC) InstallSnapshot(ctx context.Context, to raft.NodeID, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	client, err := g.client(to)
	if err != nil {
		return nil, err
	}

	res, err := client.InstallSnapshot(ctx, &raftpb.InstallSnapshotRequest{
		Term:              uint64(args.Term),
		LeaderId:          string(args.LeaderID),
		LastIncludedIndex: uint64(args.LastIncludedIndex),
		LastIncludedTerm:  uint64(args.LastIncludedTerm),
		Data:              args.Data,
	})
	if err != nil {
		return nil, err
	}
	return &raft.InstallSnapshotReply{Term: raft.Term(res.Term)}, nil
}

// Close shuts every connection down.
func (g *GRPC) Close() error {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.closed = true
	for id, conn := range g.conns {
		conn.Close()
		delete(g.conns, id)
	}
	return nil
}

// Server is the receiving side: it hands incoming RPCs to a raft.Handler.
type Server struct {
	raftpb.UnimplementedRaftServer
	node raft.Handler
}

func NewServer(node raft.Handler) *Server { return &Server{node: node} }

// Register wires the server into a gRPC server.
func (s *Server) Register(gs *grpc.Server) { raftpb.RegisterRaftServer(gs, s) }

func (s *Server) RequestVote(_ context.Context, req *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
	reply := s.node.HandleRequestVote(&raft.RequestVoteArgs{
		Term:         raft.Term(req.Term),
		CandidateID:  raft.NodeID(req.CandidateId),
		LastLogIndex: raft.Index(req.LastLogIndex),
		LastLogTerm:  raft.Term(req.LastLogTerm),
		PreVote:      req.PreVote,
	})
	return &raftpb.RequestVoteResponse{
		Term:        uint64(reply.Term),
		VoteGranted: reply.VoteGranted,
	}, nil
}

func (s *Server) AppendEntries(_ context.Context, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	reply := s.node.HandleAppendEntries(&raft.AppendEntriesArgs{
		Term:         raft.Term(req.Term),
		LeaderID:     raft.NodeID(req.LeaderId),
		PrevLogIndex: raft.Index(req.PrevLogIndex),
		PrevLogTerm:  raft.Term(req.PrevLogTerm),
		Entries:      fromProtoEntries(req.Entries),
		LeaderCommit: raft.Index(req.LeaderCommit),
	})
	return &raftpb.AppendEntriesResponse{
		Term:          uint64(reply.Term),
		Success:       reply.Success,
		ConflictTerm:  uint64(reply.ConflictTerm),
		ConflictIndex: uint64(reply.ConflictIndex),
	}, nil
}

func (s *Server) InstallSnapshot(_ context.Context, req *raftpb.InstallSnapshotRequest) (*raftpb.InstallSnapshotResponse, error) {
	reply := s.node.HandleInstallSnapshot(&raft.InstallSnapshotArgs{
		Term:              raft.Term(req.Term),
		LeaderID:          raft.NodeID(req.LeaderId),
		LastIncludedIndex: raft.Index(req.LastIncludedIndex),
		LastIncludedTerm:  raft.Term(req.LastIncludedTerm),
		Data:              req.Data,
	})
	return &raftpb.InstallSnapshotResponse{Term: uint64(reply.Term)}, nil
}

func toProtoEntries(entries []raft.Entry) []*raftpb.LogEntry {
	if len(entries) == 0 {
		return nil
	}
	out := make([]*raftpb.LogEntry, len(entries))
	for i, e := range entries {
		out[i] = &raftpb.LogEntry{
			Term:    uint64(e.Term),
			Index:   uint64(e.Index),
			Command: e.Command,
		}
	}
	return out
}

func fromProtoEntries(entries []*raftpb.LogEntry) []raft.Entry {
	if len(entries) == 0 {
		return nil
	}
	out := make([]raft.Entry, len(entries))
	for i, e := range entries {
		out[i] = raft.Entry{
			Term:    raft.Term(e.Term),
			Index:   raft.Index(e.Index),
			Command: e.Command,
		}
	}
	return out
}
