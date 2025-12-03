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
	Address       string // публичный URL агента, например http://host:8081
	ListenAddr    string // ":8081"

	mu       sync.RWMutex
	Replicas map[string]*ReplicaInfo
	NextPort int
}
