package storage

import (
	"testing"

	"resilientx/internal/cache"
)

func TestMySQLStorageOperations(t *testing.T) {
	db, err := NewMySQL()
	if err != nil {
		t.Fatalf("MySQL connection failed: %v", err)
	}
	defer db.Close()

	key := "test_resilientx"

	// Clean up data from previous test runs.
	_, err = db.Exec(
		"DELETE FROM cache_entries WHERE cache_key = ?",
		key,
	)
	if err != nil {
		t.Fatalf("Initial test cleanup failed: %v", err)
	}

	// Clean up after the test finishes.
	defer func() {
		_, err := db.Exec(
			"DELETE FROM cache_entries WHERE cache_key = ?",
			key,
		)
		if err != nil {
			t.Errorf("Final test cleanup failed: %v", err)
		}
	}()

	// 1. Save an entry.
	entry := cache.Entry{
		Value:   "Hello ResilientX",
		Version: 1,
		Deleted: false,
	}

	err = SaveEntry(db, key, entry)
	if err != nil {
		t.Fatalf("SaveEntry failed: %v", err)
	}

	// 2. Retrieve the entry.
	retrieved, exists, err := GetEntry(db, key)
	if err != nil {
		t.Fatalf("GetEntry failed: %v", err)
	}

	if !exists {
		t.Fatal("Expected entry to exist")
	}

	if retrieved.Value != entry.Value {
		t.Errorf("Expected %s, got %s",
			entry.Value, retrieved.Value)
	}

	if retrieved.Version != 1 {
		t.Errorf("Expected version 1, got %d",
			retrieved.Version)
	}

	// 3. Update with a newer version.
	entry.Value = "Updated ResilientX"
	entry.Version = 2

	err = SaveEntry(db, key, entry)
	if err != nil {
		t.Fatalf("SaveEntry update failed: %v", err)
	}

	retrieved, exists, err = GetEntry(db, key)
	if err != nil {
		t.Fatalf("GetEntry after update failed: %v", err)
	}

	if !exists {
		t.Fatal("Expected updated entry to exist")
	}

	if retrieved.Value != "Updated ResilientX" {
		t.Errorf("Expected updated value, got %s",
			retrieved.Value)
	}

	if retrieved.Version != 2 {
		t.Errorf("Expected version 2, got %d",
			retrieved.Version)
	}

	// 4. Save a deletion tombstone.
	err = DeleteEntry(db, key, 3)
	if err != nil {
		t.Fatalf("DeleteEntry failed: %v", err)
	}

	// 5. Verify the tombstone.
	retrieved, exists, err = GetEntry(db, key)
	if err != nil {
		t.Fatalf("GetEntry after delete failed: %v", err)
	}

	if !exists {
		t.Fatal("Tombstone should still exist in database")
	}

	if !retrieved.Deleted {
		t.Error("Expected Deleted=true")
	}

	if retrieved.Version != 3 {
		t.Errorf("Expected version 3, got %d",
			retrieved.Version)
	}

	t.Log("MySQL storage operations passed successfully")
}
