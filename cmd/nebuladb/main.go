// Command nebuladb is the NebulaDB server.
package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/naman/nebuladb/internal/admin"
	"github.com/naman/nebuladb/internal/cluster"
	"github.com/naman/nebuladb/internal/config"
	"github.com/naman/nebuladb/internal/engine"
	"github.com/naman/nebuladb/internal/logx"
	"github.com/naman/nebuladb/internal/repl"
	"github.com/naman/nebuladb/internal/server"
	"github.com/naman/nebuladb/internal/vfs"
	"github.com/naman/nebuladb/internal/wal"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "nebuladb:", err)
		os.Exit(1)
	}
}

func run() error {
	for _, a := range os.Args[1:] {
		if a == "-version" || a == "--version" {
			fmt.Println("nebuladb", server.Version)
			return nil
		}
	}
	cfg, err := config.Parse(os.Args[1:], os.Stderr)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if cfg.Supervise && os.Getenv(superviseEnv) != "1" {
		return supervise(os.Args[1:])
	}
	supervised := os.Getenv(superviseEnv) == "1"
	log, err := logx.New(os.Stderr, cfg.LogLevel, cfg.LogFormat)
	if err != nil {
		return err
	}
	broker := admin.NewBroker(2000) // engine events -> SSE stream

	var eng engine.Engine
	var rawDB *engine.DB // the LSM engine itself (the admin server needs it even when eng is a replication wrapper)
	var leader *repl.Leader
	clock := &cluster.Clock{} // replicated clock (used only in Raft mode)
	var nowFn func() int64
	if cfg.RaftID > 0 {
		nowFn = clock.Now
	}
	var follower *repl.Follower
	followCtx, stopFollow := context.WithCancel(context.Background())
	defer stopFollow()
	if cfg.InMemory {
		eng = engine.NewMem()
		log.Warn("running WITHOUT persistence (-in-memory): data is lost on exit")
	} else {
		policy := wal.SyncAlways
		switch cfg.Fsync {
		case config.FsyncEvery:
			policy = wal.SyncEvery
		case config.FsyncNever:
			policy = wal.SyncNever
			log.Warn("fsync=never: acknowledged writes can be lost on power failure")
		}
		cacheBytes := cfg.BlockCacheSize
		if cacheBytes == 0 {
			cacheBytes = -1 // -cache-size=0 disables the cache
		}
		var onCommit func(uint64, []wal.Op)
		if cfg.ReplListen != "" {
			if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
				return err
			}
			leader, err = repl.NewLeader(cfg.Dir, cfg.ReplBacklog, log)
			if err != nil {
				return err
			}
			onCommit = leader.OnCommit
		}
		db, info, err := engine.Open(engine.Options{
			OnCommit: onCommit, Now: nowFn,
			FS: vfs.Default, Dir: cfg.Dir,
			Sync: policy, SyncEvery: cfg.FsyncInterval, GroupCommit: cfg.GroupCommit,
			MemtableSize: cfg.MemtableSize, MaxImmutables: cfg.MaxImmutables, OnEvent: broker.Publish,
			BlockSize: cfg.BlockSize, BloomBits: cfg.BloomBitsKey, BlockCacheBytes: cacheBytes, Logger: log,
			Compaction: engine.CompactionOptions{
				Style: cfg.Compaction, L0CompactTrigger: cfg.L0CompactTrigger, L0SlowdownTrigger: cfg.L0SlowdownTrigger,
				L0StopTrigger: cfg.L0StopTrigger, LevelSizeRatio: cfg.LevelSizeRatio, L1MaxBytes: cfg.L1MaxBytes,
				TargetFileBytes: cfg.TargetFileSize, RateBytesPerSec: cfg.CompactionRate,
			},
		})
		if err != nil {
			return fmt.Errorf("recovery failed: %w", err)
		}
		eng, rawDB = db, db
		switch {
		case leader != nil:
			leader.Attach(db)
			rln, err := net.Listen("tcp", cfg.ReplListen)
			if err != nil {
				return fmt.Errorf("replication listener: %w", err)
			}
			go func() {
				if err := leader.Serve(rln); err != nil {
					log.Error("replication server stopped", "err", err)
				}
			}()
			eng = &repl.SyncEngine{Engine: db, L: leader, MinAcks: cfg.ReplMinAcks, Wait: cfg.ReplAckWait}
			log.Info("replication: serving followers", "addr", rln.Addr().String(), "min_acks", cfg.ReplMinAcks)
		case cfg.RaftID > 0:
			ps, err := config.ParseRaftPeers(cfg.RaftPeers)
			if err != nil {
				return err
			}
			var peers []cluster.Peer
			for _, p := range ps {
				peers = append(peers, cluster.Peer{ID: p.ID, RaftAddr: p.RaftAddr, ClientAddr: p.ClientAddr})
			}
			cl, err := cluster.Open(cluster.Options{ID: cfg.RaftID, Peers: peers, Dir: filepath.Join(cfg.Dir, "raft"), DB: db, Clock: clock,
				Log: log, StaleReads: cfg.RaftStaleReads})
			if err != nil {
				return fmt.Errorf("starting raft: %w", err)
			}
			eng = cluster.NewEngine(cl, db)
			log.Info("running as a Raft cluster member", "id", cfg.RaftID, "members", len(peers))
		case cfg.ReplicaOf != "":
			follower, err = repl.NewFollower(db, cfg.Dir, cfg.ReplicaOf, log)
			if err != nil {
				return err
			}
			go follower.Run(followCtx)
			eng = repl.ReadOnly{Engine: db, F: follower}
			log.Info("running as a read-only replica", "leader", cfg.ReplicaOf, "applied_seq", follower.Pos())
		}
		log.Info("recovery complete", "dir", cfg.Dir, "wal_segments", len(info.Segments), "batches", info.Batches,
			"last_seq", info.LastSeq, "torn_tail", info.TornTail, "truncated_bytes", info.TruncatedBytes)
	}

	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return err
	}
	srv := server.New(eng, server.Options{MaxConns: cfg.MaxConns, Logger: log})
	log.Info("nebuladb listening", "addr", ln.Addr().String(), "engine", "lsm", "fsync", cfg.Fsync, "group_commit", cfg.GroupCommit)

	var adm *admin.Server
	if cfg.AdminAddr != "" {
		aopts := admin.Options{Server: srv, Broker: broker, ServerAddr: ln.Addr().String(), DevMode: cfg.DevMode || supervised, Supervised: supervised}
		if rawDB != nil {
			aopts.Source, aopts.Dev = rawDB, rawDB
		}
		host, _, _ := net.SplitHostPort(cfg.AdminAddr)
		if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			aopts.AllowAnyHost = true
			log.Warn("admin server is bound to a non-loopback address: it exposes a command proxy"+
				" and (with -dev) maintenance endpoints without authentication", "addr", cfg.AdminAddr)
		}
		adm = admin.New(aopts)
		aln, err := net.Listen("tcp", cfg.AdminAddr)
		if err != nil {
			return fmt.Errorf("admin listener: %w", err)
		}
		log.Info("admin server listening", "addr", aln.Addr().String(), "dev", aopts.DevMode, "supervised", supervised)
		go func() {
			if err := adm.Serve(aln); err != nil {
				log.Error("admin server stopped", "err", err)
			}
		}()
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	select {
	case s := <-sig:
		log.Info("shutdown requested", "signal", s.String())
	case err := <-serveErr:
		if err != nil {
			return err
		}
	}

	// Graceful shutdown: stop accepting, finish in-flight commands, then close
	// the engine (which flushes and fsyncs).
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Warn("forced connection close after timeout", "err", err)
	}
	if adm != nil {
		adm.Shutdown(ctx)
	}
	stopFollow()
	if follower != nil {
		follower.Wait()
	}
	if leader != nil {
		leader.Close()
	}
	if err := eng.Close(); err != nil {
		return fmt.Errorf("closing engine: %w", err)
	}
	log.Info("shutdown complete")
	return nil
}
