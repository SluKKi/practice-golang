package controller

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"cluster/internal/common"
)

var httpClient = &http.Client{
	Timeout: 5 * time.Second,
}

func (cs *ClusterState) StartReconciler(interval time.Duration) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for range ticker.C {
			cs.reconcile()
		}
	}()
}

func (cs *ClusterState) reconcile() {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	now := time.Now()
	agentTimeout := 30 * time.Second

	cs.handleAutoScaleMetrics(now)
	cs.markLostReplicas(now, agentTimeout)
	running := cs.countRunnableReplicas()

	desired := cs.DesiredReplicas
	delta := desired - running

	if delta > 0 {
		log.Printf("controller: need to start %d replicas\n", delta)
		for i := 0; i < delta; i++ {
			agent := cs.chooseLeastLoadedAgent(now, agentTimeout)
			if agent == nil {
				log.Println("controller: no alive agents to start replicas")
				break
			}

			repID := fmt.Sprintf("worker-%s-%d", agent.ID, time.Now().UnixNano())
			req := common.StartReplicaRequest{
				ServiceName: "worker",
				ReplicaID:   repID,
				Config:      `{"example":"config from controller"}`,
			}

			body, _ := json.Marshal(req)
			url := agent.Address + "/replicas/start"

			resp, err := httpClient.Post(url, "application/json", bytes.NewReader(body))
			if err != nil {
				log.Printf("controller: start replica %s error: %v\n", repID, err)
				continue
			}
			_ = resp.Body.Close()

			rep := &Replica{
				ID:        repID,
				AgentID:   agent.ID,
				Service:   "worker",
				Status:    "starting",
				StartedAt: time.Now(),
				UptimeSec: 0,
			}
			cs.Replicas[repID] = rep
			if agent.Replicas == nil {
				agent.Replicas = make(map[string]*Replica)
			}
			agent.Replicas[repID] = rep
		}
	} else if delta < 0 {
		toStop := -delta
		log.Printf("controller: need to stop %d replicas\n", toStop)

		for repID, rep := range cs.Replicas {
			if toStop == 0 {
				break
			}
			if rep.Status != "running" && rep.Status != "starting" {
				continue
			}
			agent, ok := cs.Agents[rep.AgentID]
			if !ok {
				continue
			}

			req := common.StopReplicaRequest{ReplicaID: repID}
			body, _ := json.Marshal(req)
			url := agent.Address + "/replicas/stop"

			resp, err := httpClient.Post(url, "application/json", bytes.NewReader(body))
			if err != nil {
				log.Printf("controller: stop replica %s error: %v\n", repID, err)
				continue
			}
			_ = resp.Body.Close()

			delete(cs.Replicas, repID)
			delete(agent.Replicas, repID)
			toStop--
		}
	}
}

func (cs *ClusterState) chooseLeastLoadedAgent(now time.Time, timeout time.Duration) *Agent {
	var best *Agent
	bestCount := 0

	for _, a := range cs.Agents {
		if now.Sub(a.LastSeen) > timeout {
			continue
		}
		count := len(a.Replicas)
		if best == nil || count < bestCount {
			best = a
			bestCount = count
		}
	}
	return best
}

func (cs *ClusterState) handleAutoScaleMetrics(now time.Time) {
	metrics := cs.Metrics
	if metrics == nil || metrics.TotalRequests == 0 {
		return
	}

	avgLatency := metrics.TotalLatency / time.Duration(metrics.TotalRequests)
	high := 200 * time.Millisecond
	low := 80 * time.Millisecond

	if now.Sub(metrics.LastScaleTime) > 10*time.Second {
		if avgLatency > high && cs.DesiredReplicas < metrics.MaxReplicas {
			cs.DesiredReplicas++
			metrics.LastScaleTime = now
			log.Printf("autoscale: latency %v > %v, scale up to %d\n", avgLatency, high, cs.DesiredReplicas)
		} else if avgLatency < low && cs.DesiredReplicas > metrics.MinReplicas {
			cs.DesiredReplicas--
			metrics.LastScaleTime = now
			log.Printf("autoscale: latency %v < %v, scale down to %d\n", avgLatency, low, cs.DesiredReplicas)
		}
	}

	metrics.TotalRequests = 0
	metrics.TotalLatency = 0
}

func (cs *ClusterState) markLostReplicas(now time.Time, timeout time.Duration) {
	for _, a := range cs.Agents {
		if now.Sub(a.LastSeen) <= timeout {
			continue
		}
		for _, rep := range a.Replicas {
			if rep.Status == "running" {
				rep.Status = "lost"
			}
		}
	}
}

func (cs *ClusterState) countRunnableReplicas() int {
	count := 0
	for _, rep := range cs.Replicas {
		if rep.Status == "running" || rep.Status == "starting" {
			count++
		}
	}
	return count
}
