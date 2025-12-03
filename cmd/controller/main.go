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
	cs.DesiredReplicas = 1 // минимальное начальное число

	cs.StartReconciler(5 * time.Second)

	mux := http.NewServeMux()
	mux.HandleFunc("/status", cs.StatusHandler)
	mux.HandleFunc("/scale", cs.ScaleHandler)
	mux.HandleFunc("/agents/register", cs.RegisterAgentHandler)
	mux.HandleFunc("/agents/heartbeat", cs.HeartbeatHandler)
	mux.HandleFunc("/work", cs.WorkHandler) // вход для клиентов

	addr := ":" + port
	log.Printf("controller listening on %s\n", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatal(err)
	}
}
