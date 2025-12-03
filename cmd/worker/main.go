package main

import (
	"encoding/json"
	"log"
	"math/rand"
	"net/http"
	"os"
	"time"
)

type Health struct {
	ID        string  `json:"id"`
	Status    string  `json:"status"`
	StartedAt string  `json:"started_at"`
	UptimeSec float64 `json:"uptime_seconds"`
}

type WorkResponse struct {
	ID           string `json:"id"`
	ProcessedAt  string `json:"processed_at"`
	ProcessingMs int    `json:"processing_ms"`
	Config       string `json:"config,omitempty"`
}

func valueOrDefault(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func writeJSON(w http.ResponseWriter, payload any) {
	_ = json.NewEncoder(w).Encode(payload)
}

func main() {
	id := valueOrDefault("REPLICA_ID", "unknown")
	port := valueOrDefault("PORT", "9000")
	config := os.Getenv("SERVICE_CONFIG")
	started := time.Now()
	rng := rand.New(rand.NewSource(started.UnixNano()))

	mux := http.NewServeMux()

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		h := Health{
			ID:        id,
			Status:    "ok",
			StartedAt: started.Format(time.RFC3339),
			UptimeSec: time.Since(started).Seconds(),
		}
		writeJSON(w, h)
	})

	mux.HandleFunc("/work", func(w http.ResponseWriter, r *http.Request) {
		delay := 50 + rng.Intn(200)
		time.Sleep(time.Duration(delay) * time.Millisecond)

		resp := WorkResponse{
			ID:           id,
			ProcessedAt:  time.Now().Format(time.RFC3339),
			ProcessingMs: delay,
			Config:       config,
		}
		writeJSON(w, resp)
	})

	addr := ":" + port
	log.Printf("worker %s listening on %s\n", id, addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}
