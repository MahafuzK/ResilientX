package cluster

import (
	"hash/fnv"
	"sort"
	"strconv"
)

type HashRing struct {
	ring     []uint32
	nodes    map[uint32]string
	replicas int
}

func NewHashRing(replicas int) *HashRing {
	return &HashRing{
		nodes:    make(map[uint32]string),
		replicas: replicas,
	}
}

func hashKey(key string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(key))
	return h.Sum32()
}

func (h *HashRing) AddNode(node string) {

	for i := 0; i < h.replicas; i++ {

		virtualNode := node + "#" + strconv.Itoa(i)

		hash := hashKey(virtualNode)

		h.ring = append(h.ring, hash)
		h.nodes[hash] = node
	}

	sort.Slice(h.ring, func(i, j int) bool {
		return h.ring[i] < h.ring[j]
	})
}

func (h *HashRing) GetNode(key string) string {

	if len(h.ring) == 0 {
		return ""
	}

	hash := hashKey(key)

	idx := sort.Search(len(h.ring), func(i int) bool {
		return h.ring[i] >= hash
	})

	if idx == len(h.ring) {
		idx = 0
	}

	return h.nodes[h.ring[idx]]
}

func (h *HashRing) GetNodes(key string, count int) []string {
	if len(h.ring) == 0 || count <= 0 {
		return nil
	}

	hash := hashKey(key)

	idx := sort.Search(len(h.ring), func(i int) bool {
		return h.ring[i] >= hash
	})

	if idx == len(h.ring) {
		idx = 0
	}

	selected := make([]string, 0, count)
	seen := make(map[string]bool)

	// Walk around the ring and select distinct physical nodes.
	for i := 0; i < len(h.ring) && len(selected) < count; i++ {
		position := (idx + i) % len(h.ring)
		node := h.nodes[h.ring[position]]

		if node != "" && !seen[node] {
			selected = append(selected, node)
			seen[node] = true
		}
	}

	return selected
}

func (h *HashRing) RemoveNode(node string) {

	for i := 0; i < h.replicas; i++ {

		virtualNode := node + "#" + strconv.Itoa(i)
		hash := hashKey(virtualNode)

		delete(h.nodes, hash)
	}

	newRing := make([]uint32, 0, len(h.ring))

	for _, hash := range h.ring {
		if _, exists := h.nodes[hash]; exists {
			newRing = append(newRing, hash)
		}
	}

	h.ring = newRing
}
