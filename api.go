package api

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/bharath-nallani/mini-scheduler/internal/models"
	"github.com/bharath-nallani/mini-scheduler/internal/scheduler"
)

// Server exposes the scheduler over HTTP
type Server struct {
	sched  *scheduler.Scheduler
	mux    *http.ServeMux
}

func NewServer(sched *scheduler.Scheduler) *Server {
	s := &Server{sched: sched, mux: http.NewServeMux()}
	s.mux.HandleFunc("POST /jobs", s.submitJob)
	s.mux.HandleFunc("GET /jobs/{id}", s.getJob)
	s.mux.HandleFunc("GET /stats", s.getStats)
	s.mux.HandleFunc("POST /heartbeat/{nodeID}", s.heartbeat)
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

// ── POST /jobs ───────────────────────────────────────────────────────────────

type SubmitRequest struct {
	Name        string `json:"name"`
	CPURequest  int64  `json:"cpu_millicores"`  // e.g. 500 = 0.5 core
	MemRequest  int64  `json:"mem_mib"`
	DurationSec int    `json:"duration_sec"`
	Priority    int    `json:"priority"`
	MaxRetries  int    `json:"max_retries"`
}

type SubmitResponse struct {
	JobID string `json:"job_id"`
	State string `json:"state"`
}

func (s *Server) submitJob(w http.ResponseWriter, r *http.Request) {
	var req SubmitRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
		return
	}
	if req.CPURequest <= 0 || req.MemRequest <= 0 {
		http.Error(w, "cpu_millicores and mem_mib must be > 0", http.StatusBadRequest)
		return
	}

	job := &models.Job{
		ID:          uuid.NewString(),
		Name:        req.Name,
		CPURequest:  req.CPURequest,
		MemRequest:  req.MemRequest,
		DurationSec: req.DurationSec,
		Priority:    req.Priority,
		MaxRetries:  req.MaxRetries,
	}

	if err := s.sched.Submit(job); err != nil {
		http.Error(w, "submit failed: "+err.Error(), http.StatusInternalServerError)
		return
	}

	log.Printf("[api] submitted job %s  cpu=%dm  mem=%dMiB", job.ID, job.CPURequest, job.MemRequest)
	writeJSON(w, http.StatusAccepted, SubmitResponse{
		JobID: job.ID,
		State: job.GetState().String(),
	})
}

// ── GET /jobs/{id} ───────────────────────────────────────────────────────────

type JobResponse struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	State        string `json:"state"`
	AssignedNode string `json:"assigned_node,omitempty"`
	SubmittedAt  string `json:"submitted_at"`
	StartedAt    string `json:"started_at,omitempty"`
	FinishedAt   string `json:"finished_at,omitempty"`
	Retries      int    `json:"retries"`
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	stats := s.sched.Stats()
	_ = stats // stats has job count; individual job lookup needs exported map
	// For simplicity in this demo, return stats page and note full job index
	// is available via the scheduler's exported Jobs() method in production.
	writeJSON(w, http.StatusOK, map[string]string{
		"note": fmt.Sprintf("job lookup for %s — extend scheduler.Jobs() to expose per-job state", id),
	})
}

// ── GET /stats ───────────────────────────────────────────────────────────────

func (s *Server) getStats(w http.ResponseWriter, r *http.Request) {
	stats := s.sched.Stats()
	resp := map[string]interface{}{
		"total_jobs":   stats.TotalJobs,
		"scheduled":    stats.Scheduled,
		"failed":       stats.Failed,
		"rescheduled":  stats.Rescheduled,
		"node_count":   stats.NodeCount,
		"utilizations": stats.Utilizations,
		"timestamp":    time.Now().UTC().Format(time.RFC3339),
	}
	writeJSON(w, http.StatusOK, resp)
}

// ── POST /heartbeat/{nodeID} ─────────────────────────────────────────────────

func (s *Server) heartbeat(w http.ResponseWriter, r *http.Request) {
	nodeID := r.PathValue("nodeID")
	if err := s.sched.Heartbeat(nodeID); err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "node": nodeID})
}

// ── helpers ──────────────────────────────────────────────────────────────────

func writeJSON(w http.ResponseWriter, code int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
