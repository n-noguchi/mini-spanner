// Command server runs the mini-spanner gRPC server (Spanner-compatible).
//
// In standalone mode (no NODE_ID/RAFT_ADDR), all writes go directly to the
// local store. In clustered mode, writes are replicated through Raft across all
// peer nodes.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"mini-spanner/internal/api"
	"mini-spanner/internal/raftnode"
	"mini-spanner/internal/sqlfuncs"
	"mini-spanner/internal/store"
)

func main() {
	addr := flag.String("addr", envOr("GRPC_ADDR", ":9010"), "gRPC listen address")
	dataDir := flag.String("data", envOr("DATA_DIR", "/var/lib/mini-spanner"), "data directory")
	flag.Parse()

	// Register Spanner-compatible SQLite functions (vectors, full-text search)
	// BEFORE any connection is opened.
	if err := sqlfuncs.Register(); err != nil {
		log.Fatalf("register sql functions: %v", err)
	}

	nodeID := os.Getenv("NODE_ID")
	raftAddr := os.Getenv("RAFT_ADDR")
	peersStr := os.Getenv("PEERS")
	bootstrap := os.Getenv("BOOTSTRAP") == "1"

	st, err := store.Open(*dataDir)
	if err != nil {
		log.Fatalf("open store: %v", err)
	}
	defer st.Close()

	var srv *api.Server
	var raftNode *raftnode.Node
	if nodeID != "" && raftAddr != "" {
		var peers []string
		if peersStr != "" {
			peers = strings.Split(peersStr, ",")
		}
		cfg := raftnode.NodeConfig{
			NodeID:    nodeID,
			DataDir:   *dataDir,
			RaftAddr:  raftAddr,
			Peers:     peers,
			Bootstrap: bootstrap,
		}
		raftNode, err = raftnode.NewNode(cfg, st)
		if err != nil {
			log.Fatalf("start raft: %v", err)
		}
		srv = api.NewWithRaft(st, raftNode)
		log.Printf("raft node %s started at %s (peers=%v bootstrap=%v)", nodeID, raftAddr, peers, bootstrap)
	} else {
		srv = api.New(st)
		log.Printf("running in standalone mode (no raft)")
	}

	g := grpc.NewServer()
	srv.Register(g)

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen %s: %v", *addr, err)
	}

	// Graceful shutdown on SIGINT/SIGTERM.
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		fmt.Fprintln(os.Stderr, "shutting down...")
		stopped := make(chan struct{})
		go func() {
			g.GracefulStop()
			close(stopped)
		}()
		select {
		case <-stopped:
		case <-time.After(10 * time.Second):
			g.Stop()
		}
		if raftNode != nil {
			_ = raftNode.Shutdown()
		}
	}()

	log.Printf("mini-spanner listening on %s (data=%s)", *addr, *dataDir)
	if err := g.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
