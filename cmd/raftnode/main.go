// Command raftnode runs one member of the replicated key-value store.
//
// A cluster is N of these, each told its own ID and where to find the others:
//
//	raftnode -id n1 -peers n1=localhost:9001,n2=localhost:9002,n3=localhost:9003 \
//	         -http :8001 -data ./data/n1
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/Sparshg3011/raft-consensus/internal/api"
	"github.com/Sparshg3011/raft-consensus/internal/kv"
	"github.com/Sparshg3011/raft-consensus/internal/raft"
	"github.com/Sparshg3011/raft-consensus/internal/transport"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "raftnode:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		id        = flag.String("id", "", "this node's ID, matching one of the peers")
		peerSpec  = flag.String("peers", "", "every node as id=host:port, comma separated, including this one")
		httpPeers = flag.String("http-peers", "", "optional id=url list so followers can redirect clients to the leader")
		httpAddr  = flag.String("http", ":8001", "address for the client HTTP API")
		dataDir   = flag.String("data", "", "directory for the log and snapshots (empty keeps everything in memory)")

		heartbeat = flag.Duration("heartbeat", 150*time.Millisecond, "how often the leader pings followers")
		election  = flag.Duration("election", 1000*time.Millisecond, "base election timeout, randomized up to 2x")
		snapEvery = flag.Int("snapshot-every", 1000, "entries between snapshots; 0 disables compaction")
		verbose   = flag.Bool("v", false, "log at debug level")
	)
	flag.Parse()

	if *id == "" || *peerSpec == "" {
		flag.Usage()
		return errors.New("both -id and -peers are required")
	}

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	addrs, err := parseAddrs(*peerSpec)
	if err != nil {
		return err
	}
	self := raft.NodeID(*id)
	grpcAddr, ok := addrs[self]
	if !ok {
		return fmt.Errorf("-peers does not mention this node (%s)", self)
	}

	clientAddrs, err := parseAddrs(*httpPeers)
	if err != nil {
		return err
	}

	storage, err := openStorage(*dataDir)
	if err != nil {
		return err
	}

	store := kv.New()
	tp := transport.NewGRPC(addrs)

	cfg := raft.DefaultConfig(self, peersExcept(addrs, self))
	cfg.HeartbeatInterval = *heartbeat
	cfg.ElectionTimeout = *election
	cfg.Storage = storage
	cfg.Transport = tp
	cfg.StateMachine = store
	cfg.SnapshotThreshold = *snapEvery
	cfg.Logger = logger

	node, err := raft.New(cfg)
	if err != nil {
		return err
	}

	// Start serving RPCs before starting the node, so peers never find the
	// port closed on a node that is already campaigning.
	listener, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", grpcAddr, err)
	}
	grpcServer := grpc.NewServer()
	transport.NewServer(node).Register(grpcServer)

	go func() {
		if err := grpcServer.Serve(listener); err != nil {
			logger.Error("grpc server stopped", "err", err)
		}
	}()

	httpServer := &http.Server{
		Addr:    *httpAddr,
		Handler: api.New(node, store, clientAddrs, logger).Handler(),
	}
	go func() {
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server stopped", "err", err)
		}
	}()

	node.Start()
	logger.Info("node running", "id", self, "raft", grpcAddr, "http", *httpAddr, "data", *dataDir)

	// Wait for a signal, then unwind in the opposite order.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	logger.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	httpServer.Shutdown(shutdownCtx)
	grpcServer.GracefulStop()
	node.Stop()
	tp.Close()
	if closer, ok := storage.(interface{ Close() error }); ok {
		closer.Close()
	}
	return nil
}

// openStorage uses the disk when given a directory, and memory when not. The
// in-memory option is for throwaway clusters and demos; a node running that way
// forgets everything if it restarts.
func openStorage(dir string) (raft.Storage, error) {
	if dir == "" {
		return raft.NewMemoryStorage(), nil
	}
	return raft.OpenFileStorage(dir)
}

// parseAddrs reads a comma separated "id=address" list.
func parseAddrs(spec string) (map[raft.NodeID]string, error) {
	addrs := make(map[raft.NodeID]string)
	if strings.TrimSpace(spec) == "" {
		return addrs, nil
	}

	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, addr, found := strings.Cut(part, "=")
		if !found || id == "" || addr == "" {
			return nil, fmt.Errorf("bad peer %q, want id=address", part)
		}
		addrs[raft.NodeID(id)] = addr
	}
	return addrs, nil
}

func peersExcept(addrs map[raft.NodeID]string, self raft.NodeID) []raft.NodeID {
	var peers []raft.NodeID
	for id := range addrs {
		if id != self {
			peers = append(peers, id)
		}
	}
	return peers
}
