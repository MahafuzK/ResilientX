package api

import (
	"encoding/json"
	"io"
	"net/http"
	"strconv"

	"resilientx/internal/cache"
)

func NewHandler(c *cache.Cache) http.Handler {
	mux := http.NewServeMux()

	// PUT: Store a versioned entry.
	mux.HandleFunc("PUT /cache/{key}", func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("key")

		versionHeader := r.Header.Get("X-Cache-Version")
		version, err := strconv.ParseUint(versionHeader, 10, 64)

		if err != nil || version == 0 {
			http.Error(w, "Valid cache version is required",
				http.StatusBadRequest)
			return
		}

		value, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "Invalid request body",
				http.StatusBadRequest)
			return
		}

		c.SetVersioned(key, cache.Entry{
			Value:   string(value),
			Version: version,
			Deleted: false,
		})

		w.WriteHeader(http.StatusNoContent)
	})

	// GET: Retrieve data only if it is not deleted.
	mux.HandleFunc("GET /cache/{key}", func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("key")

		value, exists := c.Get(key)
		if !exists {
			http.Error(w, "Key not found",
				http.StatusNotFound)
			return
		}

		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte(value))
	})

	// DELETE: Store a versioned tombstone.
	mux.HandleFunc("DELETE /cache/{key}", func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("key")

		versionHeader := r.Header.Get("X-Cache-Version")
		version, err := strconv.ParseUint(versionHeader, 10, 64)

		if err != nil || version == 0 {
			http.Error(w, "Valid cache version is required",
				http.StatusBadRequest)
			return
		}

		c.DeleteVersioned(key, version)

		w.WriteHeader(http.StatusNoContent)
	})

	// Health check.
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	})

	// Internal snapshot: includes values, versions and tombstones.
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
