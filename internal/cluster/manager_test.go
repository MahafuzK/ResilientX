package cluster

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"resilientx/internal/api"
	"resilientx/internal/cache"
)

func TestManagerReplicatedPutAndGet(t *testing.T) {
	cache1 := cache.NewCache()
	cache2 := cache.NewCache()

	server1 := httptest.NewServer(api.NewHandler(cache1))
	defer server1.Close()

	server2 := httptest.NewServer(api.NewHandler(cache2))
	defer server2.Close()

	nodes := []string{
		strings.TrimPrefix(server1.URL, "http://"),
		strings.TrimPrefix(server2.URL, "http://"),
	}

	ring := NewHashRing(1000)
	for _, node := range nodes {
		ring.AddNode(node)
	}

	manager := &Manager{
		ring:              ring,
		nodes:             nodes,
		replicationFactor: 2,
		client: &http.Client{
			Timeout: 2 * time.Second,
		},
		health: map[string]bool{
			nodes[0]: true,
			nodes[1]: true,
		},
		versions: make(map[string]uint64),
	}

	managerServer := httptest.NewServer(manager.Handler())
	defer managerServer.Close()

	// 1. PUT a value through the manager.
	putRequest := httptest.NewRequest(
		http.MethodPut,
		"/cache/user1",
		strings.NewReader("ResilientX"),
	)

	putResponse := httptest.NewRecorder()
	managerServer.Config.Handler.ServeHTTP(putResponse, putRequest)

	if putResponse.Code != http.StatusNoContent {
		t.Fatalf(
			"PUT failed: expected status %d, got %d",
			http.StatusNoContent,
			putResponse.Code,
		)
	}

	// 2. Verify both nodes contain the same versioned entry.
	for i, server := range []*httptest.Server{server1, server2} {
		resp, err := server.Client().Get(
			server.URL + "/internal/snapshot",
		)
		if err != nil {
			t.Fatalf("Node %d snapshot request failed: %v", i+1, err)
		}

		var snapshot map[string]cache.Entry
		err = json.NewDecoder(resp.Body).Decode(&snapshot)
		resp.Body.Close()

		if err != nil {
			t.Fatalf("Node %d snapshot decoding failed: %v", i+1, err)
		}

		entry, exists := snapshot["user1"]
		if !exists {
			t.Fatalf("Node %d does not contain user1", i+1)
		}

		if entry.Value != "ResilientX" {
			t.Errorf(
				"Node %d: expected value ResilientX, got %s",
				i+1,
				entry.Value,
			)
		}

		if entry.Version != 1 {
			t.Errorf(
				"Node %d: expected version 1, got %d",
				i+1,
				entry.Version,
			)
		}

		if entry.Deleted {
			t.Errorf("Node %d: entry should not be deleted", i+1)
		}
	}

	// 3. GET the value through the manager.
	getRequest := httptest.NewRequest(
		http.MethodGet,
		"/cache/user1",
		nil,
	)

	getResponse := httptest.NewRecorder()
	managerServer.Config.Handler.ServeHTTP(getResponse, getRequest)

	if getResponse.Code != http.StatusOK {
		t.Fatalf(
			"GET failed: expected status %d, got %d",
			http.StatusOK,
			getResponse.Code,
		)
	}

	body, err := io.ReadAll(getResponse.Body)
	if err != nil {
		t.Fatalf("Could not read GET response: %v", err)
	}

	if string(body) != "ResilientX" {
		t.Errorf("Expected ResilientX, got %s", string(body))
	}
}

func TestManagerGETFailover(t *testing.T) {
	cache1 := cache.NewCache()
	cache2 := cache.NewCache()

	server1 := httptest.NewServer(api.NewHandler(cache1))
	defer server1.Close()

	server2 := httptest.NewServer(api.NewHandler(cache2))
	defer server2.Close()

	nodes := []string{
		strings.TrimPrefix(server1.URL, "http://"),
		strings.TrimPrefix(server2.URL, "http://"),
	}

	ring := NewHashRing(1000)
	for _, node := range nodes {
		ring.AddNode(node)
	}

	manager := &Manager{
		ring:              ring,
		nodes:             nodes,
		replicationFactor: 2,
		client: &http.Client{
			Timeout: 2 * time.Second,
		},
		health: map[string]bool{
			nodes[0]: true,
			nodes[1]: true,
		},
		versions: make(map[string]uint64),
	}

	managerServer := httptest.NewServer(manager.Handler())
	defer managerServer.Close()

	// Write data through the manager.
	putRequest := httptest.NewRequest(
		http.MethodPut,
		"/cache/user1",
		strings.NewReader("ResilientX"),
	)

	putResponse := httptest.NewRecorder()
	managerServer.Config.Handler.ServeHTTP(putResponse, putRequest)

	if putResponse.Code != http.StatusNoContent {
		t.Fatalf("PUT failed: got status %d", putResponse.Code)
	}

	// Identify the primary node.
	selectedNodes := manager.getHealthyNodes("user1", 2)
	if len(selectedNodes) != 2 {
		t.Fatalf("Expected 2 selected nodes, got %d", len(selectedNodes))
	}

	servers := map[string]*httptest.Server{
		nodes[0]: server1,
		nodes[1]: server2,
	}

	primary := selectedNodes[0]

	// Simulate primary node failure.
	t.Log("Stopping primary node:", primary)
	servers[primary].Close()

	// GET should fail over to the surviving replica.
	getRequest := httptest.NewRequest(
		http.MethodGet,
		"/cache/user1",
		nil,
	)

	getResponse := httptest.NewRecorder()
	managerServer.Config.Handler.ServeHTTP(getResponse, getRequest)

	if getResponse.Code != http.StatusOK {
		t.Fatalf(
			"GET failover failed: expected status %d, got %d",
			http.StatusOK,
			getResponse.Code,
		)
	}

	body, err := io.ReadAll(getResponse.Body)
	if err != nil {
		t.Fatalf("Could not read GET response: %v", err)
	}

	if string(body) != "ResilientX" {
		t.Errorf("Expected ResilientX, got %s", string(body))
	}

	t.Log("Successfully retrieved data from replica")
}

func TestManagerVersionedDelete(t *testing.T) {
	cache1 := cache.NewCache()
	cache2 := cache.NewCache()

	server1 := httptest.NewServer(api.NewHandler(cache1))
	defer server1.Close()

	server2 := httptest.NewServer(api.NewHandler(cache2))
	defer server2.Close()

	nodes := []string{
		strings.TrimPrefix(server1.URL, "http://"),
		strings.TrimPrefix(server2.URL, "http://"),
	}

	ring := NewHashRing(1000)
	for _, node := range nodes {
		ring.AddNode(node)
	}

	manager := &Manager{
		ring:              ring,
		nodes:             nodes,
		replicationFactor: 2,
		client: &http.Client{
			Timeout: 2 * time.Second,
		},
		health: map[string]bool{
			nodes[0]: true,
			nodes[1]: true,
		},
		versions: make(map[string]uint64),
	}

	managerServer := httptest.NewServer(manager.Handler())
	defer managerServer.Close()

	// 1. Create a key.
	putRequest := httptest.NewRequest(
		http.MethodPut,
		"/cache/user1",
		strings.NewReader("ResilientX"),
	)

	putResponse := httptest.NewRecorder()
	managerServer.Config.Handler.ServeHTTP(putResponse, putRequest)

	if putResponse.Code != http.StatusNoContent {
		t.Fatalf("PUT failed: got status %d", putResponse.Code)
	}

	// 2. Delete the key.
	deleteRequest := httptest.NewRequest(
		http.MethodDelete,
		"/cache/user1",
		nil,
	)

	deleteResponse := httptest.NewRecorder()
	managerServer.Config.Handler.ServeHTTP(deleteResponse, deleteRequest)

	if deleteResponse.Code != http.StatusNoContent {
		t.Fatalf("DELETE failed: got status %d", deleteResponse.Code)
	}

	// 3. Verify tombstone on both nodes.
	for i, server := range []*httptest.Server{server1, server2} {
		resp, err := server.Client().Get(
			server.URL + "/internal/snapshot",
		)
		if err != nil {
			t.Fatalf("Node %d snapshot request failed: %v", i+1, err)
		}

		var snapshot map[string]cache.Entry
		err = json.NewDecoder(resp.Body).Decode(&snapshot)
		resp.Body.Close()

		if err != nil {
			t.Fatalf("Node %d snapshot decoding failed: %v", i+1, err)
		}

		entry, exists := snapshot["user1"]
		if !exists {
			t.Fatalf("Node %d is missing tombstone", i+1)
		}

		if entry.Version != 2 {
			t.Errorf(
				"Node %d: expected tombstone version 2, got %d",
				i+1,
				entry.Version,
			)
		}

		if !entry.Deleted {
			t.Errorf("Node %d: expected Deleted=true", i+1)
		}
	}

	// 4. GET must return 404.
	getRequest := httptest.NewRequest(
		http.MethodGet,
		"/cache/user1",
		nil,
	)

	getResponse := httptest.NewRecorder()
	managerServer.Config.Handler.ServeHTTP(getResponse, getRequest)

	if getResponse.Code != http.StatusNotFound {
		t.Errorf(
			"Expected GET status 404 after deletion, got %d",
			getResponse.Code,
		)
	}
}
func TestManagerTombstoneRecovery(t *testing.T) {
	// Create three independent cache nodes.
	caches := []*cache.Cache{
		cache.NewCache(),
		cache.NewCache(),
		cache.NewCache(),
	}

	servers := make([]*httptest.Server, 3)
	nodes := make([]string, 3)

	for i := range caches {
		index := i

		// The handler reads the current cache pointer.
		// This allows us to simulate a node restart.
		servers[i] = httptest.NewServer(http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) {
				api.NewHandler(caches[index]).ServeHTTP(w, r)
			},
		))
		defer servers[i].Close()

		nodes[i] = strings.TrimPrefix(servers[i].URL, "http://")
	}

	// Build a manager with two replicas.
	ring := NewHashRing(1000)
	for _, node := range nodes {
		ring.AddNode(node)
	}

	manager := &Manager{
		ring:              ring,
		nodes:             nodes,
		replicationFactor: 2,
		client: &http.Client{
			Timeout: 2 * time.Second,
		},
		health: map[string]bool{
			nodes[0]: true,
			nodes[1]: true,
			nodes[2]: true,
		},
		versions: make(map[string]uint64),
	}

	managerServer := httptest.NewServer(manager.Handler())
	defer managerServer.Close()

	// 1. Create a value.
	putRequest := httptest.NewRequest(
		http.MethodPut,
		"/cache/user1",
		strings.NewReader("ResilientX"),
	)

	putResponse := httptest.NewRecorder()
	managerServer.Config.Handler.ServeHTTP(putResponse, putRequest)

	if putResponse.Code != http.StatusNoContent {
		t.Fatalf("PUT failed: got status %d", putResponse.Code)
	}

	// 2. Delete the value, creating version 2 tombstones.
	deleteRequest := httptest.NewRequest(
		http.MethodDelete,
		"/cache/user1",
		nil,
	)

	deleteResponse := httptest.NewRecorder()
	managerServer.Config.Handler.ServeHTTP(deleteResponse, deleteRequest)

	if deleteResponse.Code != http.StatusNoContent {
		t.Fatalf("DELETE failed: got status %d", deleteResponse.Code)
	}

	// 3. Identify the two replica nodes.
	selectedNodes := manager.getHealthyNodes("user1", 2)

	if len(selectedNodes) != 2 {
		t.Fatalf("Expected 2 replica nodes, got %d", len(selectedNodes))
	}

	recoveredNode := selectedNodes[0]

	var recoveredIndex int = -1

	for i, node := range nodes {
		if node == recoveredNode {
			recoveredIndex = i
			break
		}
	}

	if recoveredIndex == -1 {
		t.Fatal("Could not find recovered node")
	}

	// 4. Simulate a restart by replacing its cache entirely.
	caches[recoveredIndex] = cache.NewCache()

	// Confirm the restarted node is empty.
	if len(caches[recoveredIndex].GetAll()) != 0 {
		t.Fatal("Expected empty cache after restart")
	}

	// 5. Trigger recovery from the surviving replica.
	manager.recoverNode(recoveredNode)

	// 6. Read the recovered node's snapshot.
	resp, err := servers[recoveredIndex].Client().Get(
		servers[recoveredIndex].URL + "/internal/snapshot",
	)

	if err != nil {
		t.Fatalf("Snapshot request failed: %v", err)
	}

	var snapshot map[string]cache.Entry

	err = json.NewDecoder(resp.Body).Decode(&snapshot)
	resp.Body.Close()

	if err != nil {
		t.Fatalf("Snapshot decoding failed: %v", err)
	}

	// 7. Verify the original tombstone was restored.
	entry, exists := snapshot["user1"]

	if !exists {
		t.Fatal("Recovered node is missing the tombstone")
	}

	if entry.Version != 2 {
		t.Errorf("Expected tombstone version 2, got %d", entry.Version)
	}

	if !entry.Deleted {
		t.Error("Expected Deleted=true after recovery")
	}

	// GET must not resurrect the deleted value.
	value, exists := caches[recoveredIndex].Get("user1")

	if exists {
		t.Errorf("Deleted value was resurrected: %s", value)
	}

	t.Log("Successfully recovered deletion tombstone")
}

func TestManagerRateLimitHTTP429(t *testing.T) {
	// Create a cache node.
	cacheNode := cache.NewCache()

	nodeServer := httptest.NewServer(api.NewHandler(cacheNode))
	defer nodeServer.Close()

	node := strings.TrimPrefix(nodeServer.URL, "http://")

	// Create the manager.
	ring := NewHashRing(1000)
	ring.AddNode(node)

	manager := &Manager{
		ring:              ring,
		nodes:             []string{node},
		replicationFactor: 1,
		client: &http.Client{
			Timeout: 2 * time.Second,
		},
		health: map[string]bool{
			node: true,
		},
		versions: make(map[string]uint64),
	}

	handler := manager.Handler()

	// Send 10 requests from the same client IP.
	for i := 1; i <= 10; i++ {
		req := httptest.NewRequest(
			http.MethodGet,
			"/cache/test",
			nil,
		)

		resp := httptest.NewRecorder()
		handler.ServeHTTP(resp, req)

		if resp.Code != http.StatusNotFound {
			t.Fatalf(
				"Request %d: expected status 404, got %d",
				i,
				resp.Code,
			)
		}
	}

	// The 11th request should be rejected.
	req := httptest.NewRequest(
		http.MethodGet,
		"/cache/test",
		nil,
	)

	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)

	if resp.Code != http.StatusTooManyRequests {
		t.Errorf(
			"Expected HTTP 429, got %d",
			resp.Code,
		)
	}
}
