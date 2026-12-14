package api

import (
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

	return mux
}
