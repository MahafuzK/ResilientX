package cluster

import (
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type Manager struct {
	ring   *HashRing
	nodes  []string
	client *http.Client
}

func NewManager(nodes []string, replicas int) *Manager {
	ring := NewHashRing(replicas)

	for _, node := range nodes {
		ring.AddNode(node)
	}

	return &Manager{
		ring:  ring,
		nodes: nodes,
		client: &http.Client{
			Timeout: 5 * time.Second,
		},
	}
}

func (m *Manager) getNode(key string) string {
	return m.ring.GetNode(key)
}

func (m *Manager) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/cache/", func(w http.ResponseWriter, r *http.Request) {

		// Extract cache key
		key := strings.TrimPrefix(r.URL.Path, "/cache/")

		if key == "" {
			http.Error(w, "Key is required", http.StatusBadRequest)
			return
		}

		// Select node using consistent hashing
		node := m.getNode(key)

		if node == "" {
			http.Error(w, "No available cache node", http.StatusServiceUnavailable)
			return
		}

		// Log selected node
		log.Println("Routing key", key, "to node", node)

		// Forward request to selected cache node
		target := "http://" + node + "/cache/" + url.PathEscape(key)

		proxyReq, err := http.NewRequestWithContext(
			r.Context(),
			r.Method,
			target,
			r.Body,
		)

		if err != nil {
			http.Error(w, "Request creation failed", http.StatusInternalServerError)
			return
		}

		proxyReq.Header = r.Header.Clone()

		// Send request to cache node
		resp, err := m.client.Do(proxyReq)

		if err != nil {
			http.Error(
				w,
				fmt.Sprintf("Cache node unavailable: %v", err),
				http.StatusBadGateway,
			)
			return
		}

		defer resp.Body.Close()

		// Copy response headers
		for name, values := range resp.Header {
			for _, value := range values {
				w.Header().Add(name, value)
			}
		}

		// Copy status code
		w.WriteHeader(resp.StatusCode)

		// Copy response body
		_, _ = io.Copy(w, resp.Body)
	})

	return mux
}
