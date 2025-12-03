package controller

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"time"

	"cluster/internal/common"
)

func (cs *ClusterState) StatusHandler(w http.ResponseWriter, r *http.Request) {
	cs.mu.RLock()
	defer cs.mu.RUnlock()

	type statusResponse struct {
		DesiredReplicas int        `json:"desired_replicas"`
		Agents          []*Agent   `json:"agents"`
		Replicas        []*Replica `json:"replicas"`
	}

	resp := statusResponse{
		DesiredReplicas: cs.DesiredReplicas,
		Agents:          make([]*Agent, 0, len(cs.Agents)),
		Replicas:        make([]*Replica, 0, len(cs.Replicas)),
	}

	for _, a := range cs.Agents {
		resp.Agents = append(resp.Agents, a)
	}
	for _, rep := range cs.Replicas {
		resp.Replicas = append(resp.Replicas, rep)
	}

	_ = json.NewEncoder(w).Encode(resp)
}

func (cs *ClusterState) ScaleHandler(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Replicas int `json:"replicas"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	cs.mu.Lock()
	cs.DesiredReplicas = req.Replicas
	cs.mu.Unlock()

	log.Printf("controller: desired replicas set to %d\n", req.Replicas)
	w.WriteHeader(http.StatusAccepted)
}

func (cs *ClusterState) RegisterAgentHandler(w http.ResponseWriter, r *http.Request) {
	var req common.AgentRegisterRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	cs.mu.Lock()
	defer cs.mu.Unlock()

	a, ok := cs.Agents[req.AgentID]
	if !ok {
		a = &Agent{
			ID:       req.AgentID,
			Address:  req.Address,
			Capacity: req.Capacity,
			Replicas: make(map[string]*Replica),
		}
		cs.Agents[req.AgentID] = a
	}
	a.Address = req.Address
	a.Capacity = req.Capacity
	a.LastSeen = time.Now()

	log.Printf("controller: registered/updated agent %s at %s\n", a.ID, a.Address)
	w.WriteHeader(http.StatusOK)
}

func (cs *ClusterState) HeartbeatHandler(w http.ResponseWriter, r *http.Request) {
	var req common.HeartbeatRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	cs.mu.Lock()
	defer cs.mu.Unlock()

	a, ok := cs.Agents[req.AgentID]
	if !ok {
		a = &Agent{
			ID:       req.AgentID,
			Replicas: make(map[string]*Replica),
		}
		cs.Agents[req.AgentID] = a
	}
	a.LastSeen = time.Now()

	for _, rh := range req.Replicas {
		rep, ok := cs.Replicas[rh.ID]
		if !ok {
			rep = &Replica{
				ID:      rh.ID,
				AgentID: req.AgentID,
				Service: rh.Service,
			}
			cs.Replicas[rh.ID] = rep
		}
		rep.AgentID = req.AgentID
		rep.Service = rh.Service
		rep.Status = rh.Status
		rep.UptimeSec = rh.UptimeSec
		rep.StartedAt = time.Now().Add(-time.Duration(rh.UptimeSec * float64(time.Second)))

		if a.Replicas == nil {
			a.Replicas = make(map[string]*Replica)
		}
		a.Replicas[rep.ID] = rep
	}

	w.WriteHeader(http.StatusOK)
}

func (cs *ClusterState) WorkHandler(w http.ResponseWriter, r *http.Request) {
	start := time.Now()

	cs.mu.RLock()
	agent := pickAgentWithReplica(cs.Agents)
	cs.mu.RUnlock()

	if agent == nil {
		http.Error(w, "no agents with replicas available", http.StatusServiceUnavailable)
		return
	}

	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}
	_ = r.Body.Close()

	targetURL := agent.Address + "/proxy/work"

	req, err := http.NewRequest(r.Method, targetURL, bytes.NewReader(bodyBytes))
	if err != nil {
		http.Error(w, "failed to create proxy request", http.StatusInternalServerError)
		return
	}
	req.Header = r.Header.Clone()

	resp, err := httpClient.Do(req)
	if err != nil {
		http.Error(w, "upstream error: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	latency := time.Since(start)

	cs.mu.Lock()
	cs.Metrics.TotalRequests++
	cs.Metrics.TotalLatency += latency
	cs.mu.Unlock()

	copyHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func pickAgentWithReplica(agents map[string]*Agent) *Agent {
	for _, a := range agents {
		if len(a.Replicas) > 0 {
			return a
		}
	}
	return nil
}

func copyHeaders(dst, src http.Header) {
	for k, values := range src {
		for _, v := range values {
			dst.Add(k, v)
		}
	}
}
