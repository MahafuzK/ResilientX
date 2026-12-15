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
