package internet

import (
	"container/list"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"time"
)

const MaxCacheEntries = 128
const MaxCacheBytes = 1 << 20

type cacheItem struct {
	key     string
	doc     document
	expires time.Time
	size    int
}
type pageCache struct {
	mu      sync.Mutex
	entries map[string]*list.Element
	lru     *list.List
	bytes   int
}

func newPageCache() *pageCache {
	return &pageCache{entries: make(map[string]*list.Element), lru: list.New()}
}

func cacheKey(key, fingerprint []byte, raw string) string {
	mac := hmac.New(sha256.New, key)
	mac.Write(fingerprint)
	mac.Write([]byte{0})
	mac.Write([]byte(raw))
	return hex.EncodeToString(mac.Sum(nil))
}

func (c *pageCache) remove(element *list.Element) {
	item := element.Value.(cacheItem)
	delete(c.entries, item.key)
	c.bytes -= item.size
	c.lru.Remove(element)
}

func (c *pageCache) expire(now time.Time) {
	for element := c.lru.Back(); element != nil; {
		previous := element.Prev()
		if !now.Before(element.Value.(cacheItem).expires) {
			c.remove(element)
		}
		element = previous
	}
}

func (c *pageCache) get(key string, now time.Time) (document, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.expire(now)
	if element, ok := c.entries[key]; ok {
		c.lru.MoveToFront(element)
		return element.Value.(cacheItem).doc, true
	}
	return document{}, false
}

func (c *pageCache) put(key string, doc document, now time.Time) {
	size := len(doc.Text) + len(doc.Title) + len(key)
	if size > MaxCacheBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.expire(now)
	if old, ok := c.entries[key]; ok {
		c.remove(old)
	}
	for len(c.entries) >= MaxCacheEntries || c.bytes+size > MaxCacheBytes {
		c.remove(c.lru.Back())
	}
	c.entries[key] = c.lru.PushFront(cacheItem{key, doc, now.Add(30 * time.Second), size})
	c.bytes += size
}

func (c *pageCache) clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.entries)
	c.lru.Init()
	c.bytes = 0
}

func (c *pageCache) delete(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry, ok := c.entries[key]; ok {
		c.remove(entry)
	}
}

func (c *pageCache) run(ctxDone <-chan struct{}, maintain func(time.Time)) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	defer c.clear()
	for {
		select {
		case <-ctxDone:
			return
		case now := <-ticker.C:
			c.mu.Lock()
			c.expire(now)
			c.mu.Unlock()
			maintain(now)
		}
	}
}
