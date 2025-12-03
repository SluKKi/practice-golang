package main

import (
	"log"
	"os"
	"time"

	"cluster/internal/agent"
)

func main() {
	agentID := os.Getenv("AGENT_ID")
	if agentID == "" {
		agentID = "agent-1"
	}

	controllerURL := os.Getenv("CONTROLLER_URL")
	if controllerURL == "" {
		controllerURL = "http://localhost:8080"
	}

	agentAddress := os.Getenv("AGENT_ADDRESS")
	if agentAddress == "" {
		// публичный адрес агента (для контроллера)
		agentAddress = "http://localhost:8081"
	}

	listenAddr := os.Getenv("AGENT_LISTEN")
	if listenAddr == "" {
		// адрес, на котором слушает HTTP сервер агента
		listenAddr = ":8081"
	}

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
