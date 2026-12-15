package main

import (
	"log"
	"net/http"
	"os"

	"resilientx/internal/api"
	"resilientx/internal/cache"
)

func main() {
	// Create cache instance
	c := cache.NewCache()

	// Create HTTP handler
	handler := api.NewHandler(c)

	// Read port from environment variable
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	// Start cache node
	log.Println("ResilientX node running on port", port)

	err := http.ListenAndServe(":"+port, handler)
	if err != nil {
		log.Fatal(err)
	}
}
