// Package api exposes the replicated store over HTTP.
//
// Everything a client can do goes through Raft, so a successful response means
// a majority of the cluster agreed on the write and it will survive any single
// node dying. Reads go through the log too, which is what makes them
// linearizable — see handleGet for the one exception.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/Sparshg3011/raft-consensus/internal/kv"
	"github.com/Sparshg3011/raft-consensus/internal/raft"
)

// requestTimeout bounds how long a client waits for consensus. Past this the
// answer is "don't know" rather than a failure — the write may still commit.
const requestTimeout = 5 * time.Second

type Server struct {
	node   *raft.Node
	store  *kv.Store
	logger *slog.Logger

	// peers maps node IDs to their HTTP addresses, so a follower can point a
	// client at the leader instead of just refusing.
	peers map[raft.NodeID]string
}

func New(node *raft.Node, store *kv.Store, peers map[raft.NodeID]string, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{node: node, store: store, peers: peers, logger: logger}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleDashboard)
	mux.HandleFunc("/kv/", s.handleKV)
	mux.HandleFunc("/cluster", s.handleCluster)
	mux.HandleFunc("/status", s.handleStatus)
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	return mux
}

func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/kv/")
	if key == "" {
		writeError(w, http.StatusBadRequest, "a key is required")
		return
	}

	switch r.Method {
	case http.MethodGet:
		s.handleGet(w, r, key)
	case http.MethodPut, http.MethodPost:
		s.handlePut(w, r, key)
	case http.MethodDelete:
		s.handleDelete(w, r, key)
	default:
		writeError(w, http.StatusMethodNotAllowed, "unsupported method")
	}
}

// handleGet reads a key.
//
// By default the read is proposed through Raft like any write, so the value
// comes from a point in time a majority agreed on. Pass ?stale=1 to read this
// node's local copy instead: much cheaper, works on followers, and may be
// behind or — on a leader that was just deposed — plain wrong.
func (s *Server) handleGet(w http.ResponseWriter, r *http.Request, key string) {
	if r.URL.Query().Get("stale") != "" {
		value, found := s.store.Get(key)
		writeJSON(w, http.StatusOK, response{Key: key, Value: value, Found: &found, Stale: true})
		return
	}

	res, err := s.apply(r.Context(), kv.Command{Op: kv.OpGet, Key: key})
	if err != nil {
		s.writeRaftError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, response{Key: key, Value: res.Value, Found: &res.Found})
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request, key string) {
	var body struct {
		Value string `json:"value"`

		// Expect turns the write into a compare-and-swap: it only lands if the
		// key currently holds this value. An empty string means "must not
		// exist", so the field has to be a pointer to tell that apart from
		// "not a CAS at all".
		Expect *string `json:"expect"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "body must be json with a value field")
		return
	}

	cmd := kv.Command{Op: kv.OpPut, Key: key, Value: body.Value}
	if body.Expect != nil {
		cmd.Op, cmd.Expect = kv.OpCAS, *body.Expect
	}

	res, err := s.apply(r.Context(), cmd)
	if err != nil {
		s.writeRaftError(w, r, err)
		return
	}

	out := response{Key: key, Value: body.Value}
	if cmd.Op == kv.OpCAS {
		out.Swapped = &res.Swapped
		if !res.Swapped {
			// Report what is actually stored, so the client can retry sensibly.
			out.Value = res.Value
			writeJSON(w, http.StatusConflict, out)
			return
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request, key string) {
	res, err := s.apply(r.Context(), kv.Command{Op: kv.OpDelete, Key: key})
	if err != nil {
		s.writeRaftError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, response{Key: key, Found: &res.Found})
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	st := s.node.Status()
	writeJSON(w, http.StatusOK, map[string]any{
		"id":             st.ID,
		"role":           st.Role.String(),
		"term":           st.Term,
		"leader":         st.Leader,
		"commit_index":   st.CommitIndex,
		"last_applied":   st.LastApplied,
		"last_index":     st.LastIndex,
		"snapshot_index": st.SnapshotIndex,
		"keys":           s.store.Len(),
	})
}

// apply runs one command through consensus and returns what the state machine
// made of it.
func (s *Server) apply(ctx context.Context, cmd kv.Command) (kv.Result, error) {
	raw, err := cmd.Encode()
	if err != nil {
		return kv.Result{}, err
	}

	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	out, err := s.node.Propose(ctx, raw)
	if err != nil {
		return kv.Result{}, err
	}
	res, ok := out.(kv.Result)
	if !ok {
		return kv.Result{}, errors.New("state machine returned an unexpected type")
	}
	return res, nil
}

// writeRaftError turns a consensus error into an HTTP response a client can act
// on: where to go instead, or whether it is safe to retry.
func (s *Server) writeRaftError(w http.ResponseWriter, r *http.Request, err error) {
	var notLeader raft.NotLeaderError
	if errors.As(err, &notLeader) {
		if addr, ok := s.peers[notLeader.Leader]; ok && addr != "" {
			// Point the client at the same path on the leader, so anything
			// that follows redirects retries the request it actually made.
			w.Header().Set("Location", strings.TrimSuffix(addr, "/")+r.URL.RequestURI())
			writeJSON(w, http.StatusTemporaryRedirect, errorBody{
				Error: "not the leader", Leader: string(notLeader.Leader),
			})
			return
		}
		writeJSON(w, http.StatusServiceUnavailable, errorBody{
			Error: "not the leader", Leader: string(notLeader.Leader),
		})
		return
	}

	switch {
	case errors.Is(err, raft.ErrLostLeadership):
		// The write may or may not have committed. Say so rather than
		// pretending either way.
		writeJSON(w, http.StatusServiceUnavailable, errorBody{
			Error: "leadership changed before the write committed; retry", Retry: true,
		})
	case errors.Is(err, context.DeadlineExceeded):
		writeJSON(w, http.StatusGatewayTimeout, errorBody{
			Error: "timed out waiting for consensus; outcome unknown", Retry: true,
		})
	case errors.Is(err, raft.ErrStopped):
		writeJSON(w, http.StatusServiceUnavailable, errorBody{Error: "node is shutting down"})
	default:
		s.logger.Error("request failed", "err", err)
		writeJSON(w, http.StatusInternalServerError, errorBody{Error: err.Error()})
	}
}

type response struct {
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`

	// Found and Swapped are pointers so they disappear from responses where
	// they mean nothing — a plain put has no "found" to report.
	Found   *bool `json:"found,omitempty"`
	Swapped *bool `json:"swapped,omitempty"`
	Stale   bool  `json:"stale,omitempty"`
}

type errorBody struct {
	Error  string `json:"error"`
	Leader string `json:"leader,omitempty"`
	Retry  bool   `json:"retry,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorBody{Error: msg})
}
