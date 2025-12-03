package controller

import (
	"sync"
	"time"
)

type Replica struct {
	ID        string    `json:"id"`
	AgentID   string    `json:"agent_id"`
	Service   string    `json:"service"`
	Status    string    `json:"status"`
	StartedAt time.Time `json:"started_at"`
	UptimeSec float64   `json:"uptime_seconds"`
}

type Agent struct {
	ID       string              `json:"id"`
	Address  string              `json:"address"`
	Capacity int                 `json:"capacity"`
	LastSeen time.Time           `json:"last_seen"`
	Replicas map[string]*Replica `json:"-"`
}

type AutoScaleMetrics struct {
	TotalRequests int64
	TotalLatency  time.Duration
	LastScaleTime time.Time
	MinReplicas   int
	MaxReplicas   int
}

type ClusterState struct {
	mu sync.RWMutex

	Agents          map[string]*Agent
	Replicas        map[string]*Replica
	DesiredReplicas int
	Metrics         *AutoScaleMetrics
}

func NewClusterState() *ClusterState {
	return &ClusterState{
		Agents:   make(map[string]*Agent),
		Replicas: make(map[string]*Replica),
		Metrics: &AutoScaleMetrics{
			MinReplicas: 1,
			MaxReplicas: 20,
		},
	}
}
