package cache

import "testing"

func TestSetVersioned(t *testing.T) {
	c := NewCache()

	c.SetVersioned("user1", Entry{
		Value:   "OldData",
		Version: 1,
	})

	c.SetVersioned("user1", Entry{
		Value:   "NewData",
		Version: 2,
	})

	value, exists := c.Get("user1")

	if !exists {
		t.Fatal("Expected key to exist")
	}

	if value != "NewData" {
		t.Fatalf("Expected NewData, got %s", value)
	}
}

func TestRejectStaleVersion(t *testing.T) {
	c := NewCache()

	c.SetVersioned("user1", Entry{
		Value:   "NewData",
		Version: 2,
	})

	c.SetVersioned("user1", Entry{
		Value:   "OldData",
		Version: 1,
	})

	value, exists := c.Get("user1")

	if !exists {
		t.Fatal("Expected key to exist")
	}

	if value != "NewData" {
		t.Fatalf("Stale update overwrote newer data: %s", value)
	}
}

func TestDeleteCreatesTombstone(t *testing.T) {
	c := NewCache()

	c.SetVersioned("user1", Entry{
		Value:   "Mahafuz",
		Version: 1,
	})

	c.DeleteVersioned("user1", 2)

	_, exists := c.Get("user1")

	if exists {
		t.Fatal("Deleted key should not be returned")
	}

	snapshot := c.GetAll()
	entry, exists := snapshot["user1"]

	if !exists {
		t.Fatal("Tombstone should remain in snapshot")
	}

	if !entry.Deleted {
		t.Fatal("Expected tombstone to have Deleted=true")
	}

	if entry.Version != 2 {
		t.Fatalf("Expected tombstone version 2, got %d", entry.Version)
	}
}

func TestStaleUpdateCannotResurrectDeletedKey(t *testing.T) {
	c := NewCache()

	c.SetVersioned("user1", Entry{
		Value:   "Mahafuz",
		Version: 1,
	})

	c.DeleteVersioned("user1", 2)

	c.SetVersioned("user1", Entry{
		Value:   "OldData",
		Version: 1,
	})

	_, exists := c.Get("user1")

	if exists {
		t.Fatal("Stale update resurrected a deleted key")
	}
}

func TestEqualVersionCannotOverwriteEntry(t *testing.T) {
	c := NewCache()

	c.SetVersioned("user1", Entry{
		Value:   "Original",
		Version: 5,
	})

	c.SetVersioned("user1", Entry{
		Value:   "Conflicting",
		Version: 5,
	})

	value, exists := c.Get("user1")

	if !exists {
		t.Fatal("Expected key to exist")
	}

	if value != "Original" {
		t.Fatalf("Equal version overwrote existing value: %s", value)
	}
}
