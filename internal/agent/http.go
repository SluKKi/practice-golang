package agent

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"time"

	"cluster/internal/common"
)

func (a *Agent) StartHTTPServer() error {
	mux := http.NewServeMux()
	mux.HandleFunc("/replicas/start", a.handleStartReplica)
	mux.HandleFunc("/replicas/stop", a.handleStopReplica)
	mux.HandleFunc("/proxy/work", a.handleProxyWork)

	log.Printf("agent %s listening on %s\n", a.ID, a.ListenAddr)
	return http.ListenAndServe(a.ListenAddr, mux)
}

func (a *Agent) handleStartReplica(w http.ResponseWriter, r *http.Request) {
	var req common.StartReplicaRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		log.Println("agent: bad start request:", err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	a.mu.Lock()
	port := a.NextPort
	if port == 0 {
		port = 9000
	}
	a.NextPort = port + 1
	a.mu.Unlock()

	portStr := strconv.Itoa(port)

	cmd := exec.Command("./worker")
	cmd.Env = append(os.Environ(),
		"REPLICA_ID="+req.ReplicaID,
		"PORT="+portStr,
		"SERVICE_CONFIG="+req.Config, // конфиг от контроллера
	)

	if err := cmd.Start(); err != nil {
		log.Println("agent: start worker error:", err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	a.mu.Lock()
	a.Replicas[req.ReplicaID] = &ReplicaInfo{
		ID:        req.ReplicaID,
		Service:   req.ServiceName,
		Cmd:       cmd,
		Port:      port,
		StartedAt: time.Now(),
	}
	a.mu.Unlock()

	log.Printf("agent %s: started replica %s on port %d\n", a.ID, req.ReplicaID, port)
	w.WriteHeader(http.StatusAccepted)
}

func (a *Agent) handleStopReplica(w http.ResponseWriter, r *http.Request) {
	var req common.StopReplicaRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		log.Println("agent: bad stop request:", err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	a.mu.Lock()
	rep, ok := a.Replicas[req.ReplicaID]
	if !ok {
		a.mu.Unlock()
		w.WriteHeader(http.StatusNotFound)
		return
	}

	if rep.Cmd != nil && rep.Cmd.Process != nil {
		_ = rep.Cmd.Process.Kill()
	}
	delete(a.Replicas, req.ReplicaID)
	a.mu.Unlock()

	log.Printf("agent %s: stopped replica %s\n", a.ID, req.ReplicaID)
	w.WriteHeader(http.StatusOK)
}

// /proxy/work — агент проксирует запрос к одной из локальных реплик
func (a *Agent) handleProxyWork(w http.ResponseWriter, r *http.Request) {
	a.mu.RLock()
	var replica *ReplicaInfo
	for _, rep := range a.Replicas {
		// берём первую попавшуюся работающую реплику
		replica = rep
		break
	}
	a.mu.RUnlock()

	if replica == nil {
		http.Error(w, "no replicas available on agent", http.StatusServiceUnavailable)
		return
	}

	targetURL := "http://localhost:" + strconv.Itoa(replica.Port) + "/work"

	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}
	_ = r.Body.Close()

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

	for k, v := range resp.Header {
		for _, vv := range v {
			w.Header().Add(k, vv)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}
