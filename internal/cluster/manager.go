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
	ring := NewHashRing(1000)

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
		key := strings.TrimPrefix(r.URL.Path, "/cache/")

		if key == "" {
			http.Error(w, "Key is required", http.StatusBadRequest)
			return
		}

		selectedNodes := m.ring.GetNodes(key, 2)

		if len(selectedNodes) == 0 {
			http.Error(w, "No available cache node", http.StatusServiceUnavailable)
			return
		}

		primary := selectedNodes[0]
		log.Println("Primary node:", primary)

		// Handle PUT: write to primary and replica.
		if r.Method == http.MethodPut {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, "Invalid request body", http.StatusBadRequest)
				return
			}

			for i, node := range selectedNodes {
				role := "Replica"
				if i == 0 {
					role = "Primary"
				}

				log.Printf("Writing to %s node: %s", role, node)

				target := "http://" + node + "/cache/" + url.PathEscape(key)

				req, err := http.NewRequestWithContext(
					r.Context(),
					http.MethodPut,
					target,
					strings.NewReader(string(body)),
				)
				if err != nil {
					http.Error(w, "Request creation failed", http.StatusInternalServerError)
					return
				}

				resp, err := m.client.Do(req)
				if err != nil {
					http.Error(w, fmt.Sprintf("Node unavailable: %v", err), http.StatusBadGateway)
					return
				}
				resp.Body.Close()

				if resp.StatusCode < 200 || resp.StatusCode >= 300 {
					http.Error(w, "Cache node write failed", http.StatusBadGateway)
					return
				}
			}

			w.WriteHeader(http.StatusNoContent)
			return
		}

		// Handle GET and DELETE through the primary node.
		target := "http://" + primary + "/cache/" + url.PathEscape(key)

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

		resp, err := m.client.Do(proxyReq)
		if err != nil {
			http.Error(w, fmt.Sprintf("Cache node unavailable: %v", err), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()

		for name, values := range resp.Header {
			for _, value := range values {
				w.Header().Add(name, value)
			}
		}

		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	})

	return mux
}
