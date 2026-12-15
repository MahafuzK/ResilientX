package cluster

import (
	"fmt"
	"testing"
)

func TestHashRing(t *testing.T) {

	ring := NewHashRing(1000)

	// Step 1: Add three physical nodes
	ring.AddNode("localhost:8080")
	ring.AddNode("localhost:8081")
	ring.AddNode("localhost:8082")

	// Step 2: Record original key assignments
	original := make(map[string]string)

	for i := 0; i < 10000; i++ {
		key := fmt.Sprintf("user%d", i)
		original[key] = ring.GetNode(key)
	}

	// Step 3: Remove Node 2
	ring.RemoveNode("localhost:8081")

	// Step 4: Check key redistribution
	moved := 0
	unchanged := 0

	for key, oldNode := range original {

		newNode := ring.GetNode(key)

		if newNode == "" {
			t.Fatalf("No node found for key %s", key)
		}

		if oldNode == "localhost:8081" {
			if newNode == oldNode {
				t.Errorf("Key %s still assigned to removed node", key)
			}
			moved++
		} else {
			if newNode != oldNode {
				t.Errorf(
					"Key %s moved unnecessarily: %s -> %s",
					key, oldNode, newNode,
				)
			}
			unchanged++
		}
	}

	t.Logf("Keys moved: %d", moved)
	t.Logf("Keys unchanged: %d", unchanged)

	// Step 5: Verify all remaining nodes receive keys
	distribution := make(map[string]int)

	for i := 0; i < 10000; i++ {
		key := fmt.Sprintf("user%d", i)
		distribution[ring.GetNode(key)]++
	}

	t.Logf("Final distribution: %+v", distribution)

	if len(distribution) != 2 {
		t.Errorf("Expected 2 active nodes, got %d", len(distribution))
	}

	// Step 6: Record assignments before adding Node 2 back
	beforeAdd := make(map[string]string)

	for i := 0; i < 10000; i++ {
		key := fmt.Sprintf("user%d", i)
		beforeAdd[key] = ring.GetNode(key)
	}

	// Step 7: Add Node 2 back
	ring.AddNode("localhost:8081")

	// Step 8: Verify redistribution
	movedToNewNode := 0
	unchangedAfterAdd := 0

	for key, oldNode := range beforeAdd {

		newNode := ring.GetNode(key)

		if newNode == "localhost:8081" {
			movedToNewNode++
		} else if newNode == oldNode {
			unchangedAfterAdd++
		} else {
			t.Errorf(
				"Key %s moved unnecessarily: %s -> %s",
				key, oldNode, newNode,
			)
		}
	}

	t.Logf("Keys moved to new node: %d", movedToNewNode)
	t.Logf("Keys unchanged: %d", unchangedAfterAdd)

	// Step 9: Verify all three nodes are active
	finalDistribution := make(map[string]int)

	for i := 0; i < 10000; i++ {
		key := fmt.Sprintf("user%d", i)
		finalDistribution[ring.GetNode(key)]++
	}

	t.Logf("Distribution after rejoining: %+v", finalDistribution)

	if len(finalDistribution) != 3 {
		t.Errorf(
			"Expected 3 active nodes, got %d",
			len(finalDistribution),
		)
	}

}
