package models

import (
	"sync"
	"time"
)

// JobState represents the lifecycle state of a job
type JobState int

const (
	StatePending   JobState = iota // waiting to be scheduled
	StateScheduled                 // assigned to a node, not yet running
	StateRunning                   // actively executing on a node
	StateComplete                  // finished successfully
	StateFailed                    // failed or node died mid-execution
)

func (s JobState) String() string {
	switch s {
	case StatePending:
		return "PENDING"
	case StateScheduled:
		return "SCHEDULED"
	case StateRunning:
		return "RUNNING"
	case StateComplete:
		return "COMPLETE"
	case StateFailed:
		return "FAILED"
	default:
		return "UNKNOWN"
	}
}

// Job represents a unit of work submitted to the scheduler
type Job struct {
	mu sync.RWMutex

	ID          string
	Name        string
	CPURequest  int64  // millicores (1000 = 1 core)
	MemRequest  int64  // MiB
	Priority    int    // higher = more urgent (used in priority scheduling)
	State       JobState
	AssignedNode string
	SubmittedAt time.Time
	StartedAt   time.Time
	FinishedAt  time.Time
	DurationSec int    // simulated execution time in seconds
	Retries     int
	MaxRetries  int
}

func (j *Job) SetState(s JobState) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.State = s
}

func (j *Job) GetState() JobState {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return j.State
}

// Node represents a worker node in the cluster
type Node struct {
	mu sync.RWMutex

	ID          string
	TotalCPU    int64  // millicores
	TotalMem    int64  // MiB
	UsedCPU     int64
	UsedMem     int64
	Alive       bool
	LastHeartbeat time.Time
}

func NewNode(id string, cpu, mem int64) *Node {
	return &Node{
		ID:            id,
		TotalCPU:      cpu,
		TotalMem:      mem,
		Alive:         true,
		LastHeartbeat: time.Now(),
	}
}

// AvailableCPU returns free millicores
func (n *Node) AvailableCPU() int64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.TotalCPU - n.UsedCPU
}

// AvailableMem returns free MiB
func (n *Node) AvailableMem() int64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.TotalMem - n.UsedMem
}

// CanFit returns true if this node has enough resources for the job
func (n *Node) CanFit(j *Job) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return (n.TotalCPU-n.UsedCPU) >= j.CPURequest &&
		(n.TotalMem-n.UsedMem) >= j.MemRequest &&
		n.Alive
}

// Reserve allocates resources on this node for a job
func (n *Node) Reserve(j *Job) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.UsedCPU += j.CPURequest
	n.UsedMem += j.MemRequest
}

// Release frees resources when a job finishes or fails
func (n *Node) Release(j *Job) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.UsedCPU -= j.CPURequest
	n.UsedMem -= j.MemRequest
	if n.UsedCPU < 0 {
		n.UsedCPU = 0
	}
	if n.UsedMem < 0 {
		n.UsedMem = 0
	}
}

// Utilization returns CPU and memory utilization as a fraction 0.0–1.0
func (n *Node) Utilization() (cpuUtil, memUtil float64) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.TotalCPU > 0 {
		cpuUtil = float64(n.UsedCPU) / float64(n.TotalCPU)
	}
	if n.TotalMem > 0 {
		memUtil = float64(n.UsedMem) / float64(n.TotalMem)
	}
	return
}
