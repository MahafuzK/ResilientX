package main

import (
	"log"
	"net/http"
	"os"

	"resilientx/internal/api"
	"resilientx/internal/cache"
	"resilientx/internal/storage"
)

func main() {
	// Connect to the central MySQL database.
	db, err := storage.NewMySQL()
	if err != nil {
		log.Fatal("Failed to connect to MySQL:", err)
	}
	defer db.Close()

	log.Println("Connected to central MySQL database")

	// Create in-memory cache.
	c := cache.NewCache()

	// Create HTTP handler with cache and database.
	handler := api.NewHandler(c, db)

	// Read port from environment variable.
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	// Start cache node.
	log.Println("ResilientX node running on port", port)

	if err := http.ListenAndServe(":"+port, handler); err != nil {
		log.Fatal(err)
	}
}
