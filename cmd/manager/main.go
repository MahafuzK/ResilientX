package main

import (
	"log"
	"net/http"

	"resilientx/internal/cluster"
)

func main() {

	// Register our three cache nodes
	nodes := []string{
		"localhost:8080",
		"localhost:8081",
		"localhost:8082",
	}

	// Create cluster manager
	manager := cluster.NewManager(nodes, 1000)

	// Start manager server
	log.Println("ResilientX Cluster Manager running on port 9000")

	err := http.ListenAndServe(":9000", manager.Handler())

	if err != nil {
		log.Fatal(err)
	}
}
