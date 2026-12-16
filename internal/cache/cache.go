package cache

import "sync"

type Entry struct {
	Value   string `json:"value"`
	Version uint64 `json:"version"`
	Deleted bool   `json:"deleted"`
}

type Cache struct {
	mu   sync.RWMutex
	data map[string]Entry
}

func NewCache() *Cache {
	return &Cache{
		data: make(map[string]Entry),
	}
}

// Set stores a value with a locally incremented version.
func (c *Cache) Set(key string, value string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	version := uint64(1)

	if existing, exists := c.data[key]; exists {
		version = existing.Version + 1
	}

	c.data[key] = Entry{
		Value:   value,
		Version: version,
		Deleted: false,
	}
}

// SetVersioned applies an incoming entry if its version is not older.
func (c *Cache) SetVersioned(key string, entry Entry) {
	c.mu.Lock()
	defer c.mu.Unlock()

	existing, exists := c.data[key]

	if exists && entry.Version <= existing.Version {
		return
	}

	c.data[key] = entry
}

// Get retrieves a value only if it exists and is not deleted.
func (c *Cache) Get(key string) (string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	entry, exists := c.data[key]

	if !exists || entry.Deleted {
		return "", false
	}

	return entry.Value, true
}

// Delete creates a tombstone instead of physically removing the key.
func (c *Cache) Delete(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	version := uint64(1)

	if existing, exists := c.data[key]; exists {
		version = existing.Version + 1
	}

	c.data[key] = Entry{
		Value:   "",
		Version: version,
		Deleted: true,
	}
}

// DeleteVersioned applies a versioned tombstone.
func (c *Cache) DeleteVersioned(key string, version uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	existing, exists := c.data[key]

	if exists && version <= existing.Version {
		return
	}

	c.data[key] = Entry{
		Value:   "",
		Version: version,
		Deleted: true,
	}
}

// GetAll returns a snapshot including tombstones.
func (c *Cache) GetAll() map[string]Entry {
	c.mu.RLock()
	defer c.mu.RUnlock()

	snapshot := make(map[string]Entry, len(c.data))

	for key, entry := range c.data {
		snapshot[key] = entry
	}

	return snapshot
}
