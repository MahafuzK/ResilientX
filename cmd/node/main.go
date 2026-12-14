package main

import (
	"log"
	"net/http"
	"os"

	"resilientx/internal/api"
	"resilientx/internal/cache"
)

func main() {

	// Create cache
	c := cache.NewCache()

	// Create HTTP handler
	handler := api.NewHandler(c)

	// Start server
	log.Println("ResilientX node running on port 8080")

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	err := http.ListenAndServe(":"+port, handler)

	if err != nil {
		log.Fatal(err)
	}
}
