package main

import (
	"log"
	"net/http"
	"os"
	"time"

	"cluster/internal/controller"
)

func main() {
	port := os.Getenv("CONTROLLER_PORT")
	if port == "" {
		port = "8080"
	}

	cs := controller.NewClusterState()
	cs.DesiredReplicas = 1

	cs.StartReconciler(5 * time.Second)

	mux := http.NewServeMux()
	routes := map[string]http.HandlerFunc{
		"/status":           cs.StatusHandler,
		"/scale":            cs.ScaleHandler,
		"/agents/register":  cs.RegisterAgentHandler,
		"/agents/heartbeat": cs.HeartbeatHandler,
		"/work":             cs.WorkHandler,
	}
	for path, handler := range routes {
		mux.HandleFunc(path, handler)
	}

	addr := ":" + port
	log.Printf("controller listening on %s\n", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatal(err)
	}
}
