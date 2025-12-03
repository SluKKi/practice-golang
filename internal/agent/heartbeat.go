package agent

import (
	"bytes"
	"encoding/json"
	"log"
	"net/http"
	"time"

	"cluster/internal/common"
)

var httpClient = &http.Client{
	Timeout: 5 * time.Second,
}

func (a *Agent) Register() {
	reqBody := common.AgentRegisterRequest{
		AgentID:  a.ID,
		Address:  a.Address,
		Capacity: 50,
	}

	data, err := json.Marshal(reqBody)
	if err != nil {
		log.Println("agent: register marshal error:", err)
		return
	}

	url := a.ControllerURL + "/agents/register"
	resp, err := httpClient.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		log.Println("agent: register request error:", err)
		return
	}
	_ = resp.Body.Close()
	log.Printf("agent %s: registered on controller %s\n", a.ID, a.ControllerURL)
}

func (a *Agent) StartHeartbeat(interval time.Duration) {
	ticker := time.NewTicker(interval)
	go func() {
		defer ticker.Stop()
		for range ticker.C {
			a.sendHeartbeat()
		}
	}()
}

func (a *Agent) sendHeartbeat() {
	a.mu.RLock()
	replicas := make([]*ReplicaInfo, 0, len(a.Replicas))
	for _, r := range a.Replicas {
		replicas = append(replicas, r)
	}
	a.mu.RUnlock()

	hb := common.HeartbeatRequest{
		AgentID:  a.ID,
		Replicas: make([]common.ReplicaHeartbeat, 0, len(replicas)),
	}

	now := time.Now()

	for _, r := range replicas {
		uptime := now.Sub(r.StartedAt).Seconds()
		hb.Replicas = append(hb.Replicas, common.ReplicaHeartbeat{
			ID:        r.ID,
			Service:   r.Service,
			Status:    "running",
			UptimeSec: uptime,
		})
	}

	data, err := json.Marshal(hb)
	if err != nil {
		log.Println("agent: heartbeat marshal error:", err)
		return
	}

	url := a.ControllerURL + "/agents/heartbeat"
	resp, err := httpClient.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		log.Println("agent: heartbeat request error:", err)
		return
	}
	_ = resp.Body.Close()
}
