package agent

import (
	"os/exec"
	"sync"
	"time"
)

type ReplicaInfo struct {
	ID        string
	Service   string
	Cmd       *exec.Cmd
	Port      int
	StartedAt time.Time
}

type Agent struct {
	ID            string
	ControllerURL string
	Address       string
	ListenAddr    string

	mu       sync.RWMutex
	Replicas map[string]*ReplicaInfo
	NextPort int
}

func (a *Agent) allocatePort() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.NextPort == 0 {
		a.NextPort = 9000
	}
	port := a.NextPort
	a.NextPort++
	return port
}

func (a *Agent) firstReplica() *ReplicaInfo {
	a.mu.RLock()
	defer a.mu.RUnlock()
	for _, rep := range a.Replicas {
		return rep
	}
	return nil
}
