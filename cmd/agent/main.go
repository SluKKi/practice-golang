package main

import (
	"log"
	"os"
	"time"

	"cluster/internal/agent"
)

func envOrDefault(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func main() {
	agentID := envOrDefault("AGENT_ID", "agent-1")
	controllerURL := envOrDefault("CONTROLLER_URL", "http://localhost:8080")
	agentAddress := envOrDefault("AGENT_ADDRESS", "http://localhost:8081")
	listenAddr := envOrDefault("AGENT_LISTEN", ":8081")

	a := &agent.Agent{
		ID:            agentID,
		ControllerURL: controllerURL,
		Address:       agentAddress,
		ListenAddr:    listenAddr,
		Replicas:      make(map[string]*agent.ReplicaInfo),
		NextPort:      9000,
	}

	a.Register()
	a.StartHeartbeat(5 * time.Second)

	if err := a.StartHTTPServer(); err != nil {
		log.Fatal(err)
	}
}
