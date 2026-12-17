package cluster

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"resilientx/internal/cache"
	ratelimiter "resilientx/internal/rate_limiter"
)

type Manager struct {
	ring              *HashRing
	nodes             []string
	replicationFactor int
	client            *http.Client

	healthMu sync.RWMutex
	health   map[string]bool

	// Tracks versions assigned by this manager.
	versionMu sync.Mutex
	versions  map[string]uint64

	// Rate limiting: one bucket per client IP.
	rateLimitMu  sync.Mutex
	rateLimiters map[string]*ratelimiter.TokenBucket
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
		health:       make(map[string]bool),
		versions:     make(map[string]uint64),
		rateLimiters: make(map[string]*ratelimiter.TokenBucket),
	}

	for _, node := range nodes {
		m.health[node] = true
	}

	// Load existing versions before accepting requests.
	m.initializeVersions()

	go m.startHealthChecks()

	return m
}

func (m *Manager) isHealthy(node string) bool {
	m.healthMu.RLock()
	defer m.healthMu.RUnlock()

	return m.health[node]
}

// Assign the next version for a key.
// Caller must hold versionMu.
func (m *Manager) nextVersion(key string) uint64 {
	m.versions[key]++
	return m.versions[key]
}

// Update the manager's version counter if a newer version is observed.
func (m *Manager) updateVersion(key string, version uint64) {
	m.versionMu.Lock()
	defer m.versionMu.Unlock()

	if version > m.versions[key] {
		m.versions[key] = version
	}
}

// Initialize version counters from existing cache nodes.
func (m *Manager) initializeVersions() {
	log.Println("Initializing version counters...")

	for _, node := range m.nodes {
		snapshotURL := "http://" + node + "/internal/snapshot"

		resp, err := m.client.Get(snapshotURL)
		if err != nil {
			log.Println("Could not fetch snapshot from:", node, err)
			continue
		}

		var snapshot map[string]cache.Entry

		err = json.NewDecoder(resp.Body).Decode(&snapshot)
		resp.Body.Close()

		if err != nil {
			log.Println("Snapshot decoding failed on:", node, err)
			continue
		}

		for key, entry := range snapshot {
			m.updateVersion(key, entry.Version)
		}

		log.Printf("Loaded %d entries from %s", len(snapshot), node)
	}

	log.Println("Version initialization completed")
}

// Periodic health monitoring.
func (m *Manager) startHealthChecks() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	m.checkNodes()

	for {
		<-ticker.C
		m.checkNodes()
	}
}

// Check health of all registered nodes.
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

	healthyNodes := make([]string, 0, count)

	m.healthMu.RLock()
	defer m.healthMu.RUnlock()

	for _, node := range candidates {
		if m.health[node] {
			healthyNodes = append(healthyNodes, node)
		}

		if len(healthyNodes) == count {
			break
		}
	}

	return healthyNodes
}

// Allow or reject a request based on the client's IP.

func (m *Manager) allowRequest(r *http.Request) bool {
	host, _, err := net.SplitHostPort(r.RemoteAddr)

	if err != nil {
		host = r.RemoteAddr
	}

	m.rateLimitMu.Lock()

	// Initialize the map if it is nil.
	if m.rateLimiters == nil {
		m.rateLimiters = make(map[string]*ratelimiter.TokenBucket)
	}

	limiter, exists := m.rateLimiters[host]

	if !exists {
		limiter = ratelimiter.NewTokenBucket(10, 2)
		m.rateLimiters[host] = limiter
	}

	m.rateLimitMu.Unlock()

	return limiter.Allow()
}

// Send a versioned entry to a cache node.
func (m *Manager) sendEntry(
	node string,
	key string,
	entry cache.Entry,
) error {
	target := "http://" + node + "/cache/" + url.PathEscape(key)

	method := http.MethodPut
	if entry.Deleted {
		method = http.MethodDelete
	}

	req, err := http.NewRequest(
		method,
		target,
		strings.NewReader(entry.Value),
	)
	if err != nil {
		return err
	}

	req.Header.Set(
		"X-Cache-Version",
		strconv.FormatUint(entry.Version, 10),
	)

	resp, err := m.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("node returned status %d", resp.StatusCode)
	}

	return nil
}

// Restore missing data when a node recovers.
func (m *Manager) recoverNode(recoveredNode string) {
	log.Println("Starting recovery for:", recoveredNode)

	// Collect the newest version of each key from healthy nodes.
	latestEntries := make(map[string]cache.Entry)

	for _, sourceNode := range m.nodes {
		if sourceNode == recoveredNode || !m.isHealthy(sourceNode) {
			continue
		}

		snapshotURL := "http://" + sourceNode + "/internal/snapshot"

		log.Println("Fetching snapshot from:", sourceNode)

		resp, err := m.client.Get(snapshotURL)
		if err != nil {
			log.Println("Snapshot failed on:", sourceNode, err)
			continue
		}

		var snapshot map[string]cache.Entry

		err = json.NewDecoder(resp.Body).Decode(&snapshot)
		resp.Body.Close()

		if err != nil {
			log.Println("Snapshot decoding failed:", err)
			continue
		}

		log.Printf("Snapshot from %s contains %d entries",
			sourceNode, len(snapshot))

		for key, entry := range snapshot {
			current, exists := latestEntries[key]

			if !exists || entry.Version > current.Version {
				latestEntries[key] = entry
			}
		}
	}

	// Restore only keys owned by the recovered node.
	for key, entry := range latestEntries {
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

		log.Printf(
			"Restoring key %s with version %d (deleted: %t)",
			key,
			entry.Version,
			entry.Deleted,
		)

		// Keep the manager's version counter up to date.
		m.updateVersion(key, entry.Version)

		err := m.sendEntry(recoveredNode, key, entry)
		if err != nil {
			log.Println("Recovery failed for:", key, err)
			continue
		}

		log.Println("Recovered key:", key, "on", recoveredNode)
	}

	log.Println("Recovery completed for:", recoveredNode)
}

func (m *Manager) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/cache/", func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/cache/")

		if key == "" {
			http.Error(w, "Key is required",
				http.StatusBadRequest)
			return
		}

		if r.Method != http.MethodGet &&
			r.Method != http.MethodPut &&
			r.Method != http.MethodDelete {
			http.Error(w, "Method not allowed",
				http.StatusMethodNotAllowed)
			return
		}

		// Apply rate limiting before processing cache operations.
		if !m.allowRequest(r) {
			http.Error(w, "Too many requests",
				http.StatusTooManyRequests)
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

		// PUT: Assign one version and replicate it everywhere.
		if r.Method == http.MethodPut {
			if len(selectedNodes) < m.replicationFactor {
				http.Error(w, "Not enough healthy nodes for replication",
					http.StatusServiceUnavailable)
				return
			}

			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, "Invalid request body",
					http.StatusBadRequest)
				return
			}

			// Serialize version assignment and replication.
			m.versionMu.Lock()
			defer m.versionMu.Unlock()

			version := m.nextVersion(key)

			entry := cache.Entry{
				Value:   string(body),
				Version: version,
				Deleted: false,
			}

			for i, node := range selectedNodes {
				role := "Replica"
				if i == 0 {
					role = "Primary"
				}

				log.Printf(
					"Writing version %d to %s node: %s",
					version,
					role,
					node,
				)

				err := m.sendEntry(node, key, entry)
				if err != nil {
					http.Error(w,
						fmt.Sprintf("Write failed on %s: %v", node, err),
						http.StatusBadGateway)
					return
				}
			}

			w.WriteHeader(http.StatusNoContent)
			return
		}

		// GET: Try primary, then replicas.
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

			http.Error(w, "Key not found",
				http.StatusNotFound)
			return
		}

		// DELETE: Replicate a versioned tombstone.
		m.versionMu.Lock()
		defer m.versionMu.Unlock()

		version := m.nextVersion(key)

		entry := cache.Entry{
			Value:   "",
			Version: version,
			Deleted: true,
		}

		for _, node := range selectedNodes {
			log.Printf("Deleting key %s with version %d on %s",
				key, version, node)

			err := m.sendEntry(node, key, entry)
			if err != nil {
				http.Error(w,
					fmt.Sprintf("Delete failed on %s: %v", node, err),
					http.StatusBadGateway)
				return
			}
		}

		w.WriteHeader(http.StatusNoContent)
	})

	return mux
}
