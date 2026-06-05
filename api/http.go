package api

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"go.uber.org/zap"

	"github.com/shali/dtq/broker"
)

// Handler returns an http.Handler that exposes a JSON REST bridge
// for the frontend.  All paths are under /api/.
func Handler(b broker.Broker, log *zap.Logger) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/api/depths", cors(depths(b, log)))
	mux.HandleFunc("/api/submit", cors(submit(b, log)))
	mux.HandleFunc("/api/job/", cors(jobStatus(b, log)))  // GET /api/job/{id}
	mux.HandleFunc("/api/cancel", cors(cancel(b, log)))
	mux.HandleFunc("/api/dlq/peek", cors(peekDead(b, log)))
	mux.HandleFunc("/api/dlq/requeue", cors(requeueDead(b, log)))
	mux.HandleFunc("/api/purge", cors(purge(b, log)))

	return mux
}

// --- handlers ---

func depths(b broker.Broker, log *zap.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		d, err := b.Depths(r.Context())
		if err != nil {
			jsonErr(w, err.Error(), 500)
			return
		}
		jsonOK(w, d)
	}
}

func submit(b broker.Broker, log *zap.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			jsonErr(w, "method not allowed", 405)
			return
		}
		var req struct {
			Payload     string `json:"payload"`      // plain text or base64
			Priority    int    `json:"priority"`
			MaxAttempts int    `json:"max_attempts"`
			DelayMs     int64  `json:"delay_ms"`
			Queue       string `json:"queue"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			jsonErr(w, "bad request: "+err.Error(), 400)
			return
		}
		if req.Payload == "" {
			jsonErr(w, "payload required", 400)
			return
		}
		if req.Priority == 0 {
			req.Priority = broker.PriorityNormal
		}
		if req.MaxAttempts == 0 {
			req.MaxAttempts = 3
		}
		if req.Queue == "" {
			req.Queue = "default"
		}

		id, _ := newID()
		job := &broker.Job{ID: id, Queue: req.Queue, Payload: []byte(req.Payload)}
		opts := broker.EnqueueOptions{
			Priority:    req.Priority,
			MaxAttempts: req.MaxAttempts,
			Delay:       time.Duration(req.DelayMs) * time.Millisecond,
		}
		if err := b.Enqueue(r.Context(), job, opts); err == broker.ErrQueueFull {
			jsonErr(w, "queue full", 429)
			return
		} else if err != nil {
			jsonErr(w, err.Error(), 500)
			return
		}
		jsonOK(w, map[string]string{"job_id": id})
	}
}

func jobStatus(b broker.Broker, log *zap.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Path[len("/api/job/"):]
		if id == "" {
			jsonErr(w, "job_id required", 400)
			return
		}
		job, err := b.GetJob(r.Context(), id)
		if err == broker.ErrNotFound {
			jsonErr(w, "not found", 404)
			return
		}
		if err != nil {
			jsonErr(w, err.Error(), 500)
			return
		}
		jsonOK(w, map[string]interface{}{
			"id":           job.ID,
			"state":        job.State,
			"attempts":     job.Attempts,
			"max_attempts": job.MaxAttempts,
			"priority":     job.Priority,
			"queue":        job.Queue,
			"last_err":     job.LastErr,
			"created_at":   job.CreatedAt,
		})
	}
}

func cancel(b broker.Broker, log *zap.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			jsonErr(w, "method not allowed", 405)
			return
		}
		var req struct {
			JobID string `json:"job_id"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		if req.JobID == "" {
			jsonErr(w, "job_id required", 400)
			return
		}
		if err := b.Cancel(r.Context(), req.JobID); err != nil {
			jsonErr(w, err.Error(), 500)
			return
		}
		jsonOK(w, map[string]bool{"cancelled": true})
	}
}

func peekDead(b broker.Broker, log *zap.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		n, _ := strconv.ParseInt(r.URL.Query().Get("n"), 10, 64)
		if n <= 0 {
			n = 20
		}
		ids, err := b.PeekDead(r.Context(), n)
		if err != nil {
			jsonErr(w, err.Error(), 500)
			return
		}
		// Enrich with job details
		type row struct {
			ID      string `json:"id"`
			State   string `json:"state"`
			Attempts int   `json:"attempts"`
			LastErr string `json:"last_err"`
		}
		rows := make([]row, 0, len(ids))
		for _, id := range ids {
			job, err := b.GetJob(r.Context(), id)
			if err != nil {
				rows = append(rows, row{ID: id, State: "dead"})
				continue
			}
			rows = append(rows, row{
				ID: job.ID, State: job.State,
				Attempts: job.Attempts, LastErr: job.LastErr,
			})
		}
		jsonOK(w, rows)
	}
}

func requeueDead(b broker.Broker, log *zap.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			jsonErr(w, "method not allowed", 405)
			return
		}
		var req struct {
			N int64 `json:"n"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		if req.N <= 0 {
			req.N = 100
		}
		moved, err := b.RequeueFromDead(r.Context(), req.N)
		if err != nil {
			jsonErr(w, err.Error(), 500)
			return
		}
		jsonOK(w, map[string]int64{"requeued": moved})
	}
}

func purge(b broker.Broker, log *zap.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			jsonErr(w, "method not allowed", 405)
			return
		}
		var req struct {
			State string `json:"state"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		if req.State == "" {
			jsonErr(w, "state required", 400)
			return
		}
		if err := b.Purge(r.Context(), req.State); err != nil {
			jsonErr(w, err.Error(), 400)
			return
		}
		jsonOK(w, map[string]bool{"purged": true})
	}
}

// --- helpers ---

func jsonOK(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func jsonErr(w http.ResponseWriter, msg string, code int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

func cors(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET,POST,OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			w.WriteHeader(204)
			return
		}
		h(w, r)
	}
}

func newID() (string, error) {
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b), nil
}

// suppress unused import
var _ = base64.StdEncoding

func withContext(ctx context.Context) context.Context { return ctx }
