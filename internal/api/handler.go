package api

import (
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"strconv"

	"resilientx/internal/cache"
	"resilientx/internal/storage"
)

func NewHandler(c *cache.Cache, db *sql.DB) http.Handler {
	mux := http.NewServeMux()

	// PUT: Persist the entry, then update in-memory cache.
	mux.HandleFunc("PUT /cache/{key}", func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("key")

		version, err := strconv.ParseUint(
			r.Header.Get("X-Cache-Version"), 10, 64,
		)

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

		entry := cache.Entry{
			Value:   string(value),
			Version: version,
			Deleted: false,
		}

		// Persist before acknowledging the write.
		if err := storage.SaveEntry(db, key, entry); err != nil {
			http.Error(w, "Database write failed",
				http.StatusInternalServerError)
			return
		}

		c.SetVersioned(key, entry)

		w.WriteHeader(http.StatusNoContent)
	})

	// GET: Check memory first, then MySQL on a cache miss.
	mux.HandleFunc("GET /cache/{key}", func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("key")

		value, exists := c.Get(key)

		if exists {
			// Data was served from in-memory cache.
			w.Header().Set("X-Cache-Source", "memory")
		} else {
			// Cache miss: retrieve from MySQL.
			entry, found, err := storage.GetEntry(db, key)
			if err != nil {
				http.Error(w, "Database read failed",
					http.StatusInternalServerError)
				return
			}

			if !found || entry.Deleted {
				http.Error(w, "Key not found",
					http.StatusNotFound)
				return
			}

			// Populate memory after a successful database read.
			c.SetVersioned(key, entry)
			value = entry.Value

			w.Header().Set("X-Cache-Source", "mysql")
		}

		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte(value))
	})

	// DELETE: Persist tombstone, then update in-memory cache.
	mux.HandleFunc("DELETE /cache/{key}", func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("key")

		version, err := strconv.ParseUint(
			r.Header.Get("X-Cache-Version"), 10, 64,
		)

		if err != nil || version == 0 {
			http.Error(w, "Valid cache version is required",
				http.StatusBadRequest)
			return
		}

		if err := storage.DeleteEntry(db, key, version); err != nil {
			http.Error(w, "Database delete failed",
				http.StatusInternalServerError)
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
