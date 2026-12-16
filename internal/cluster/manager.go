package cluster

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

type Manager struct {
	ring              *HashRing
	nodes             []string
	replicationFactor int
	client            *http.Client

	healthMu sync.RWMutex
	health   map[string]bool
}

func NewManager(nodes []string, replicas int) *Manager {
	ring := NewHashRing(1000)

	for _, node := range nodes {
		ring.AddNode(node)
	}

	if replicas < 1 {
		replicas = 1
	}
	if replicas > len(nodes) {
		replicas = len(nodes)
	}

	m := &Manager{
		ring:              ring,
		nodes:             nodes,
		replicationFactor: replicas,
		client: &http.Client{
			Timeout: 2 * time.Second,
		},
		health: make(map[string]bool),
	}

	for _, node := range nodes {
		m.health[node] = true
	}

	go m.startHealthChecks()

	return m
}

// Check whether a node is healthy.
func (m *Manager) isHealthy(node string) bool {
	m.healthMu.RLock()
	defer m.healthMu.RUnlock()

	return m.health[node]
}

// Periodically check node health.
func (m *Manager) startHealthChecks() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	m.checkNodes()

	for {
		<-ticker.C
		m.checkNodes()
	}
}

// Check every registered node.
func (m *Manager) checkNodes() {
	for _, node := range m.nodes {
		healthURL := "http://" + node + "/health"

		resp, err := m.client.Get(healthURL)

		isHealthy := err == nil &&
			resp != nil &&
			resp.StatusCode == http.StatusOK

		if resp != nil {
			resp.Body.Close()
		}

		m.healthMu.Lock()
		wasHealthy := m.health[node]
		m.health[node] = isHealthy
		m.healthMu.Unlock()

		if wasHealthy != isHealthy {
			if isHealthy {
				log.Println("Node recovered:", node)

				// Restore missing replica data.
				go m.recoverNode(node)
			} else {
				log.Println("Node unhealthy:", node)
			}
		}
	}
}

// Return healthy nodes in consistent-hashing order.
func (m *Manager) getHealthyNodes(key string, count int) []string {
	candidates := m.ring.GetNodes(key, len(m.nodes))

	selected := make([]string, 0, count)

	for _, node := range candidates {
		if m.isHealthy(node) {
			selected = append(selected, node)
		}

		if len(selected) == count {
			break
		}
	}

	return selected
}

// Recover data on a node that has come back online.
func (m *Manager) recoverNode(recoveredNode string) {
	log.Println("Starting recovery for:", recoveredNode)

	for _, sourceNode := range m.nodes {
		if sourceNode == recoveredNode || !m.isHealthy(sourceNode) {
			continue
		}

		snapshotURL := "http://" + sourceNode + "/internal/snapshot"

		resp, err := m.client.Get(snapshotURL)
		if err != nil {
			log.Println("Snapshot failed on:", sourceNode, err)
			continue
		}

		var snapshot map[string]string

		err = json.NewDecoder(resp.Body).Decode(&snapshot)
		resp.Body.Close()

		if err != nil {
			log.Println("Snapshot decoding failed:", err)
			continue
		}

		for key, value := range snapshot {
			// Find the intended replica nodes for this key.
			targetNodes := m.ring.GetNodes(
				key,
				m.replicationFactor,
			)

			shouldRecover := false

			for _, node := range targetNodes {
				if node == recoveredNode {
					shouldRecover = true
					break
				}
			}

			if !shouldRecover {
				continue
			}

			// Restore the key on the recovered node.
			targetURL := "http://" + recoveredNode +
				"/cache/" + url.PathEscape(key)

			req, err := http.NewRequest(
				http.MethodPut,
				targetURL,
				strings.NewReader(value),
			)

			if err != nil {
				log.Println("Recovery request failed:", err)
				continue
			}

			restoreResp, err := m.client.Do(req)

			if err != nil {
				log.Println("Could not restore key:", key, err)
				continue
			}

			restoreResp.Body.Close()

			if restoreResp.StatusCode >= 200 &&
				restoreResp.StatusCode < 300 {
				log.Println("Recovered key:", key, "on", recoveredNode)
			}
		}
	}

	log.Println("Recovery completed for:", recoveredNode)
}

// Main HTTP handler.
func (m *Manager) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/cache/", func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/cache/")

		if key == "" {
			http.Error(w, "Key is required", http.StatusBadRequest)
			return
		}

		if r.Method != http.MethodGet &&
			r.Method != http.MethodPut &&
			r.Method != http.MethodDelete {
			http.Error(w, "Method not allowed",
				http.StatusMethodNotAllowed)
			return
		}

		selectedNodes := m.getHealthyNodes(
			key,
			m.replicationFactor,
		)

		if len(selectedNodes) == 0 {
			http.Error(w, "No available healthy cache node",
				http.StatusServiceUnavailable)
			return
		}

		if r.Method == http.MethodPut &&
			len(selectedNodes) < m.replicationFactor {
			http.Error(w, "Not enough healthy nodes for replication",
				http.StatusServiceUnavailable)
			return
		}

		// PUT: write to primary and replicas.
		if r.Method == http.MethodPut {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, "Invalid request body",
					http.StatusBadRequest)
				return
			}

			for i, node := range selectedNodes {
				role := "Replica"
				if i == 0 {
					role = "Primary"
				}

				log.Printf("Writing to %s node: %s", role, node)

				target := "http://" + node +
					"/cache/" + url.PathEscape(key)

				req, err := http.NewRequestWithContext(
					r.Context(),
					http.MethodPut,
					target,
					strings.NewReader(string(body)),
				)

				if err != nil {
					http.Error(w, "Request creation failed",
						http.StatusInternalServerError)
					return
				}

				resp, err := m.client.Do(req)
				if err != nil {
					http.Error(w, fmt.Sprintf("Node unavailable: %v", err),
						http.StatusBadGateway)
					return
				}

				resp.Body.Close()

				if resp.StatusCode < 200 || resp.StatusCode >= 300 {
					http.Error(w, "Cache node write failed",
						http.StatusBadGateway)
					return
				}
			}

			w.WriteHeader(http.StatusNoContent)
			return
		}

		// GET: try primary, then replicas.
		if r.Method == http.MethodGet {
			var lastErr error

			for _, node := range selectedNodes {
				target := "http://" + node +
					"/cache/" + url.PathEscape(key)

				req, err := http.NewRequestWithContext(
					r.Context(),
					http.MethodGet,
					target,
					nil,
				)

				if err != nil {
					lastErr = err
					continue
				}

				resp, err := m.client.Do(req)

				if err != nil {
					lastErr = err
					log.Printf("GET failed on %s: %v", node, err)
					continue
				}

				if resp.StatusCode == http.StatusNotFound {
					resp.Body.Close()
					continue
				}

				for name, values := range resp.Header {
					for _, value := range values {
						w.Header().Add(name, value)
					}
				}

				w.WriteHeader(resp.StatusCode)
				_, _ = io.Copy(w, resp.Body)
				resp.Body.Close()
				return
			}

			if lastErr != nil {
				http.Error(w, "Cache nodes unavailable",
					http.StatusBadGateway)
				return
			}

			http.Error(w, "Key not found", http.StatusNotFound)
			return
		}

		// DELETE: remove from all selected replicas.
		for _, node := range selectedNodes {
			target := "http://" + node +
				"/cache/" + url.PathEscape(key)

			req, err := http.NewRequestWithContext(
				r.Context(),
				http.MethodDelete,
				target,
				nil,
			)

			if err != nil {
				http.Error(w, "Request creation failed",
					http.StatusInternalServerError)
				return
			}

			resp, err := m.client.Do(req)

			if err != nil {
				http.Error(w, fmt.Sprintf("Delete failed on %s: %v", node, err),
					http.StatusBadGateway)
				return
			}

			resp.Body.Close()

			if resp.StatusCode < 200 || resp.StatusCode >= 300 {
				http.Error(w, "Cache node delete failed",
					http.StatusBadGateway)
				return
			}
		}

		w.WriteHeader(http.StatusNoContent)
	})

	return mux
}
