package main

import (
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/bharath-nallani/mini-scheduler/internal/api"
	"github.com/bharath-nallani/mini-scheduler/internal/models"
	"github.com/bharath-nallani/mini-scheduler/internal/scheduler"
)

func main() {
	policy := flag.String("policy", "binpacking", "scheduling policy: fifo | binpacking | fairshare")
	addr := flag.String("addr", ":8080", "HTTP listen address")
	flag.Parse()

	log.Printf("Starting mini-scheduler  policy=%s  addr=%s", *policy, *addr)

	sched := scheduler.New(scheduler.Policy(*policy))

	// Register simulated nodes — 4 nodes with varying capacity
	nodes := []*models.Node{
		models.NewNode("node-1", 4000, 8192),   // 4 cores, 8 GiB
		models.NewNode("node-2", 8000, 16384),  // 8 cores, 16 GiB
		models.NewNode("node-3", 2000, 4096),   // 2 cores, 4 GiB
		models.NewNode("node-4", 8000, 32768),  // 8 cores, 32 GiB
	}
	for _, n := range nodes {
		sched.AddNode(n)
	}

	sched.Start()
	defer sched.Stop()

	srv := api.NewServer(sched)

	// Graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		log.Printf("HTTP server listening on %s", *addr)
		if err := http.ListenAndServe(*addr, srv); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	<-quit
	log.Println("Shutting down...")

	stats := sched.Stats()
	log.Printf("Final stats — jobs=%d  scheduled=%d  failed=%d  rescheduled=%d",
		stats.TotalJobs, stats.Scheduled, stats.Failed, stats.Rescheduled)
}
