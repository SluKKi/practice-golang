package common

type StartReplicaRequest struct {
	ServiceName string `json:"service_name"`
	ReplicaID   string `json:"replica_id"`
	Config      string `json:"config"` // конфиг, который контроллер отдал агенту
}

type StopReplicaRequest struct {
	ReplicaID string `json:"replica_id"`
}

type AgentRegisterRequest struct {
	AgentID  string `json:"agent_id"`
	Address  string `json:"address"`
	Capacity int    `json:"capacity"`
}

type ReplicaHeartbeat struct {
	ID        string  `json:"id"`
	Service   string  `json:"service"`
	Status    string  `json:"status"`
	UptimeSec float64 `json:"uptime_seconds"`
}

type HeartbeatRequest struct {
	AgentID  string             `json:"agent_id"`
	Replicas []ReplicaHeartbeat `json:"replicas"`
}
