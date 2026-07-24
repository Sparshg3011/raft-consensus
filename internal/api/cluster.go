package api

import (
	"context"
	_ "embed"
	"encoding/json"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/Sparshg3011/raft-consensus/internal/raft"
)

//go:embed dashboard.html
var dashboardHTML []byte

// peerTimeout keeps the dashboard responsive. A node that does not answer this
// quickly is shown as down, which for a demo is exactly what it is.
const peerTimeout = 400 * time.Millisecond

// nodeView is one node's row in the dashboard.
type nodeView struct {
	ID            string `json:"id"`
	Up            bool   `json:"up"`
	Role          string `json:"role,omitempty"`
	Term          uint64 `json:"term"`
	Leader        string `json:"leader,omitempty"`
	CommitIndex   uint64 `json:"commit_index"`
	LastApplied   uint64 `json:"last_applied"`
	LastIndex     uint64 `json:"last_index"`
	SnapshotIndex uint64 `json:"snapshot_index"`
	Keys          int    `json:"keys"`
}

// handleCluster gathers every node's status in one response.
//
// The aggregation happens here rather than in the browser so the page can stay
// a single file with no cross-origin setup — each node is a separate origin,
// and a demo should not need a CORS lecture to run.
func (s *Server) handleCluster(w http.ResponseWriter, r *http.Request) {
	ids := make([]string, 0, len(s.peers)+1)
	seen := map[string]bool{}
	for id := range s.peers {
		ids = append(ids, string(id))
		seen[string(id)] = true
	}
	self := string(s.node.Status().ID)
	if !seen[self] {
		ids = append(ids, self)
	}
	sort.Strings(ids)

	views := make([]nodeView, len(ids))
	var wg sync.WaitGroup

	for i, id := range ids {
		if id == self {
			views[i] = s.localView()
			continue
		}

		i, id := i, id
		wg.Add(1)
		go func() {
			defer wg.Done()
			views[i] = s.fetchView(r.Context(), id)
		}()
	}
	wg.Wait()

	writeJSON(w, http.StatusOK, map[string]any{"nodes": views})
}

func (s *Server) localView() nodeView {
	st := s.node.Status()
	return nodeView{
		ID: string(st.ID), Up: true,
		Role: st.Role.String(), Term: uint64(st.Term), Leader: string(st.Leader),
		CommitIndex: uint64(st.CommitIndex), LastApplied: uint64(st.LastApplied),
		LastIndex: uint64(st.LastIndex), SnapshotIndex: uint64(st.SnapshotIndex),
		Keys: s.store.Len(),
	}
}

func (s *Server) fetchView(ctx context.Context, id string) nodeView {
	down := nodeView{ID: id}

	addr := s.peers[raft.NodeID(id)]
	if addr == "" {
		return down
	}

	ctx, cancel := context.WithTimeout(ctx, peerTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, addr+"/status", nil)
	if err != nil {
		return down
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return down
	}
	defer res.Body.Close()

	var body struct {
		ID            string `json:"id"`
		Role          string `json:"role"`
		Term          uint64 `json:"term"`
		Leader        string `json:"leader"`
		CommitIndex   uint64 `json:"commit_index"`
		LastApplied   uint64 `json:"last_applied"`
		LastIndex     uint64 `json:"last_index"`
		SnapshotIndex uint64 `json:"snapshot_index"`
		Keys          int    `json:"keys"`
	}
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		return down
	}

	return nodeView{
		ID: id, Up: true,
		Role: body.Role, Term: body.Term, Leader: body.Leader,
		CommitIndex: body.CommitIndex, LastApplied: body.LastApplied,
		LastIndex: body.LastIndex, SnapshotIndex: body.SnapshotIndex,
		Keys: body.Keys,
	}
}

func (s *Server) handleDashboard(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(dashboardHTML)
}
