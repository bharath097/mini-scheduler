package scheduler

import (
	"fmt"
	"log"
	"sort"
	"sync"
	"time"

	"github.com/bharath-nallani/mini-scheduler/internal/models"
)

// Policy defines a scheduling algorithm
type Policy string

const (
	PolicyFIFO        Policy = "fifo"
	PolicyBinPacking  Policy = "binpacking"  // Best-fit decreasing — maximises utilisation
	PolicyFairShare   Policy = "fairshare"   // Balances load across nodes
)

// Scheduler is the core scheduling loop.
// It pulls jobs from a pending queue, selects a node using the chosen policy,
// reserves resources, and hands the job to a simulated worker.
type Scheduler struct {
	mu       sync.RWMutex
	nodes    map[string]*models.Node
	jobs     map[string]*models.Job
	pending  chan *models.Job      // unbuffered handoff to scheduling loop
	policy   Policy
	done     chan struct{}
	wg       sync.WaitGroup

	// stats
	scheduled   int64
	failed      int64
	rescheduled int64
}

func New(policy Policy) *Scheduler {
	return &Scheduler{
		nodes:   make(map[string]*models.Node),
		jobs:    make(map[string]*models.Job),
		pending: make(chan *models.Job, 1024),
		policy:  policy,
		done:    make(chan struct{}),
	}
}

// AddNode registers a worker node with the scheduler
func (s *Scheduler) AddNode(n *models.Node) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nodes[n.ID] = n
	log.Printf("[scheduler] registered node %s  cpu=%dm  mem=%dMiB", n.ID, n.TotalCPU, n.TotalMem)
}

// Submit enqueues a job for scheduling
func (s *Scheduler) Submit(j *models.Job) error {
	s.mu.Lock()
	s.jobs[j.ID] = j
	s.mu.Unlock()

	j.SetState(models.StatePending)
	j.SubmittedAt = time.Now()
	s.pending <- j
	return nil
}

// Start launches the scheduling loop and heartbeat monitor
func (s *Scheduler) Start() {
	s.wg.Add(2)
	go s.schedulingLoop()
	go s.heartbeatMonitor()
}

// Stop gracefully shuts down the scheduler
func (s *Scheduler) Stop() {
	close(s.done)
	s.wg.Wait()
}

// ─── scheduling loop ──────────────────────────────────────────────────────────

func (s *Scheduler) schedulingLoop() {
	defer s.wg.Done()
	for {
		select {
		case <-s.done:
			return
		case job := <-s.pending:
			s.scheduleJob(job)
		}
	}
}

func (s *Scheduler) scheduleJob(job *models.Job) {
	node := s.pickNode(job)
	if node == nil {
		// No node available — requeue with a small backoff
		log.Printf("[scheduler] no node available for job %s (cpu=%dm mem=%dMiB) — requeueing",
			job.ID, job.CPURequest, job.MemRequest)
		go func() {
			time.Sleep(200 * time.Millisecond)
			s.pending <- job
		}()
		return
	}

	node.Reserve(job)
	job.AssignedNode = node.ID
	job.SetState(models.StateScheduled)

	s.mu.Lock()
	s.scheduled++
	s.mu.Unlock()

	log.Printf("[scheduler] assigned job %s → node %s  (policy=%s)", job.ID, node.ID, s.policy)

	// Hand off to simulated worker
	go s.runJob(job, node)
}

// ─── node selection policies ─────────────────────────────────────────────────

func (s *Scheduler) pickNode(job *models.Job) *models.Node {
	s.mu.RLock()
	nodes := make([]*models.Node, 0, len(s.nodes))
	for _, n := range s.nodes {
		if n.CanFit(job) {
			nodes = append(nodes, n)
		}
	}
	s.mu.RUnlock()

	if len(nodes) == 0 {
		return nil
	}

	switch s.policy {
	case PolicyFIFO:
		return s.pickFIFO(nodes)
	case PolicyBinPacking:
		return s.pickBinPacking(nodes, job)
	case PolicyFairShare:
		return s.pickFairShare(nodes)
	default:
		return s.pickFIFO(nodes)
	}
}

// pickFIFO returns the first eligible node (stable order by ID)
func (s *Scheduler) pickFIFO(nodes []*models.Node) *models.Node {
	sort.Slice(nodes, func(i, j int) bool {
		return nodes[i].ID < nodes[j].ID
	})
	return nodes[0]
}

// pickBinPacking (Best-Fit Decreasing) selects the node with the LEAST
// remaining capacity that can still fit the job — packs workloads tightly,
// leaving larger nodes free for bigger jobs.
func (s *Scheduler) pickBinPacking(nodes []*models.Node, job *models.Job) *models.Node {
	sort.Slice(nodes, func(i, j int) bool {
		// Sort ascending by available CPU — tightest fit first
		return nodes[i].AvailableCPU() < nodes[j].AvailableCPU()
	})
	return nodes[0]
}

// pickFairShare selects the node with the MOST remaining capacity —
// spreads load evenly across all nodes.
func (s *Scheduler) pickFairShare(nodes []*models.Node) *models.Node {
	sort.Slice(nodes, func(i, j int) bool {
		iCPU, _ := nodes[i].Utilization()
		jCPU, _ := nodes[j].Utilization()
		return iCPU < jCPU // least loaded first
	})
	return nodes[0]
}

// ─── simulated job execution ─────────────────────────────────────────────────

func (s *Scheduler) runJob(job *models.Job, node *models.Node) {
	job.StartedAt = time.Now()
	job.SetState(models.StateRunning)

	// Simulate execution — duration from job spec (default 1s)
	dur := job.DurationSec
	if dur <= 0 {
		dur = 1
	}

	// Check node liveness mid-execution
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.After(time.Duration(dur) * time.Second)

	for {
		select {
		case <-deadline:
			// Job completed normally
			node.Release(job)
			job.FinishedAt = time.Now()
			job.SetState(models.StateComplete)
			log.Printf("[worker] job %s COMPLETE on node %s  elapsed=%.2fs",
				job.ID, node.ID, job.FinishedAt.Sub(job.StartedAt).Seconds())
			return

		case <-ticker.C:
			// Detect node failure mid-execution
			node.mu.RLock()
			alive := node.Alive
			node.mu.RUnlock()

			if !alive {
				node.Release(job)
				job.SetState(models.StateFailed)
				log.Printf("[worker] node %s died — job %s FAILED", node.ID, job.ID)

				if job.Retries < job.MaxRetries {
					job.Retries++
					job.SetState(models.StatePending)
					s.mu.Lock()
					s.rescheduled++
					s.mu.Unlock()
					log.Printf("[scheduler] rescheduling job %s (attempt %d/%d)",
						job.ID, job.Retries+1, job.MaxRetries+1)
					go func() {
						time.Sleep(300 * time.Millisecond)
						s.pending <- job
					}()
				}
				return
			}
		}
	}
}

// ─── heartbeat monitor ───────────────────────────────────────────────────────

// heartbeatMonitor marks nodes as dead if their heartbeat lapses.
// In a real system this integrates with a gossip protocol or etcd watch.
func (s *Scheduler) heartbeatMonitor() {
	defer s.wg.Done()
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()

	for {
		select {
		case <-s.done:
			return
		case <-tick.C:
			s.mu.Lock()
			for _, n := range s.nodes {
				n.mu.Lock()
				if n.Alive && time.Since(n.LastHeartbeat) > 3*time.Second {
					n.Alive = false
					log.Printf("[heartbeat] node %s marked DEAD (no heartbeat for 3s)", n.ID)
				}
				n.mu.Unlock()
			}
			s.mu.Unlock()
		}
	}
}

// Heartbeat updates a node's last-seen time (called by node agents)
func (s *Scheduler) Heartbeat(nodeID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.nodes[nodeID]
	if !ok {
		return fmt.Errorf("unknown node: %s", nodeID)
	}
	n.mu.Lock()
	n.LastHeartbeat = time.Now()
	n.Alive = true
	n.mu.Unlock()
	return nil
}

// ─── stats / introspection ───────────────────────────────────────────────────

type Stats struct {
	TotalJobs    int
	Scheduled    int64
	Failed       int64
	Rescheduled  int64
	NodeCount    int
	Utilizations map[string][2]float64 // nodeID → [cpuUtil, memUtil]
}

func (s *Scheduler) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()

	utils := make(map[string][2]float64, len(s.nodes))
	for id, n := range s.nodes {
		cpu, mem := n.Utilization()
		utils[id] = [2]float64{cpu, mem}
	}

	return Stats{
		TotalJobs:    len(s.jobs),
		Scheduled:    s.scheduled,
		Failed:       s.failed,
		Rescheduled:  s.rescheduled,
		NodeCount:    len(s.nodes),
		Utilizations: utils,
	}
}
