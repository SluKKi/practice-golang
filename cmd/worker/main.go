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

func main() {
	id := os.Getenv("REPLICA_ID")
	if id == "" {
		id = "unknown"
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "9000"
	}

	config := os.Getenv("SERVICE_CONFIG") // сюда агент будет класть конфиг

	started := time.Now()
	rand.Seed(time.Now().UnixNano())

	mux := http.NewServeMux()

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		h := Health{
			ID:        id,
			Status:    "ok",
			StartedAt: started.Format(time.RFC3339),
			UptimeSec: time.Since(started).Seconds(),
		}
		_ = json.NewEncoder(w).Encode(h)
	})

	// Эмуляция рабочей нагрузки
	mux.HandleFunc("/work", func(w http.ResponseWriter, r *http.Request) {
		// "нагрузка": случайная задержка 50–250 мс
		delay := 50 + rand.Intn(200)
		time.Sleep(time.Duration(delay) * time.Millisecond)

		resp := WorkResponse{
			ID:           id,
			ProcessedAt:  time.Now().Format(time.RFC3339),
			ProcessingMs: delay,
			Config:       config,
		}
		_ = json.NewEncoder(w).Encode(resp)
	})

	addr := ":" + port
	log.Printf("worker %s listening on %s\n", id, addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}
