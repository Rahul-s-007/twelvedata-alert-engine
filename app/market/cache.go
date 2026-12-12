package market

import (
	"container/list"
	"sync"
	"time"
)

// cache holds API responses for a time, bounded by total bytes. The oldest
// entries go first when it is full: entries are refreshed on a schedule, so
// age is a good proxy for usefulness.
type cache struct {
	maxBytes int

	mu    sync.Mutex
	bytes int
	items map[string]*list.Element
	order *list.List // front is oldest
}

type cacheEntry struct {
	key     string
	body    []byte
	err     error
	expires time.Time
}

func newCache(maxBytes int) *cache {
	return &cache{maxBytes: maxBytes, items: make(map[string]*list.Element), order: list.New()}
}

func (c *cache) get(key string, now time.Time) (*cacheEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[key]
	if !ok {
		return nil, false
	}
	e := el.Value.(*cacheEntry)
	if now.After(e.expires) {
		c.remove(el)
		return nil, false
	}
	return e, true
}

func (c *cache) put(e *cacheEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[e.key]; ok {
		c.remove(el)
	}
	c.items[e.key] = c.order.PushBack(e)
	c.bytes += len(e.key) + len(e.body)
	for c.bytes > c.maxBytes && c.order.Len() > 1 {
		c.remove(c.order.Front())
	}
}

func (c *cache) remove(el *list.Element) {
	e := c.order.Remove(el).(*cacheEntry)
	delete(c.items, e.key)
	c.bytes -= len(e.key) + len(e.body)
}

func (c *cache) stats() (entries, bytes int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.items), c.bytes
}
