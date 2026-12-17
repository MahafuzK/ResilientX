package storage

import (
	"database/sql"
	"fmt"
	"os"

	"resilientx/internal/cache"

	_ "github.com/go-sql-driver/mysql"
)

// NewMySQL establishes a connection to the central MySQL database.
func NewMySQL() (*sql.DB, error) {
	user := os.Getenv("DB_USER")
	password := os.Getenv("DB_PASSWORD")
	host := os.Getenv("DB_HOST")
	port := os.Getenv("DB_PORT")
	database := os.Getenv("DB_NAME")

	if user == "" {
		user = "root"
	}
	if host == "" {
		host = "127.0.0.1"
	}
	if port == "" {
		port = "3306"
	}
	if database == "" {
		database = "resilientx"
	}

	dsn := fmt.Sprintf(
		"%s:%s@tcp(%s:%s)/%s?parseTime=true",
		user,
		password,
		host,
		port,
		database,
	)

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}

	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("mysql connection failed: %w", err)
	}

	return db, nil
}

// SaveEntry inserts an entry or updates it if the incoming version is newer.
func SaveEntry(db *sql.DB, key string, entry cache.Entry) error {
	// Insert the entry if the key does not exist.
	_, err := db.Exec(`
		INSERT IGNORE INTO cache_entries
		(cache_key, cache_value, version, is_deleted)
		VALUES (?, ?, ?, ?)
	`,
		key,
		entry.Value,
		entry.Version,
		entry.Deleted,
	)

	if err != nil {
		return fmt.Errorf("insert cache entry: %w", err)
	}

	// Update only if the incoming version is newer.
	_, err = db.Exec(`
    UPDATE cache_entries
    SET cache_value = ?,
        version = ?,
        is_deleted = ?,
        updated_at = CURRENT_TIMESTAMP
    WHERE cache_key = ?
      AND version < ?
`,
		entry.Value,
		entry.Version,
		entry.Deleted,
		key,
		entry.Version,
	)
	if err != nil {
		return fmt.Errorf("update cache entry: %w", err)
	}

	return nil
}

// GetEntry retrieves an entry from MySQL.
// The boolean indicates whether the key exists.
func GetEntry(db *sql.DB, key string) (cache.Entry, bool, error) {
	var entry cache.Entry

	err := db.QueryRow(`
		SELECT cache_value, version, is_deleted
		FROM cache_entries
		WHERE cache_key = ?
	`, key).Scan(
		&entry.Value,
		&entry.Version,
		&entry.Deleted,
	)

	if err == sql.ErrNoRows {
		return cache.Entry{}, false, nil
	}

	if err != nil {
		return cache.Entry{}, false,
			fmt.Errorf("get cache entry: %w", err)
	}

	return entry, true, nil
}

// DeleteEntry persists a deletion tombstone.
func DeleteEntry(db *sql.DB, key string, version uint64) error {
	entry := cache.Entry{
		Value:   "",
		Version: version,
		Deleted: true,
	}

	return SaveEntry(db, key, entry)
}
