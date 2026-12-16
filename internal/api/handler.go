package api

import (
	"encoding/json"
	"io"
	"net/http"
	"resilientx/internal/cache"
)

func NewHandler(c *cache.Cache) http.Handler {

	mux := http.NewServeMux()

	// PUT: Store data
	mux.HandleFunc("PUT /cache/{key}", func(w http.ResponseWriter, r *http.Request) {

		key := r.PathValue("key")

		value, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "Invalid request body", http.StatusBadRequest)
			return
		}

		c.Set(key, string(value))

		w.WriteHeader(http.StatusNoContent)
	})

	// GET: Retrieve data
	mux.HandleFunc("GET /cache/{key}", func(w http.ResponseWriter, r *http.Request) {

		key := r.PathValue("key")

		value, exists := c.Get(key)

		if !exists {
			http.Error(w, "Key not found", http.StatusNotFound)
			return
		}

		w.Header().Set("Content-Type", "text/plain")

		w.Write([]byte(value))
	})

	// DELETE: Remove data
	mux.HandleFunc("DELETE /cache/{key}", func(w http.ResponseWriter, r *http.Request) {

		key := r.PathValue("key")

		c.Delete(key)

		w.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	mux.HandleFunc("GET /internal/snapshot", func(w http.ResponseWriter, r *http.Request) {
		snapshot := c.GetAll()

		w.Header().Set("Content-Type", "application/json")

		if err := json.NewEncoder(w).Encode(snapshot); err != nil {
			http.Error(w, "Failed to encode cache snapshot",
				http.StatusInternalServerError)
			return
		}
	})

	return mux
}
