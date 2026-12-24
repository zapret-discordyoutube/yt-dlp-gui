package main

import (
	"encoding/json"
	"sync"
	"time"
)

// Кэш разборов: ссылка → готовый разбор. Отдаётся исполнителю (ролик не
// разбирается заново) и повторному «Проверить». Ссылки на файлы привязаны к
// IP, поэтому разбор годится только для того же пути (напрямую/egress).
const (
	infoCacheTTL = 10 * time.Minute
	infoCacheMax = 50
	answerTTL    = 3 * time.Minute // повторный «Проверить» — без похода на сайт
)

type cachedProbe struct {
	at        time.Time
	Egress    bool
	Result    json.RawMessage // ответ странице
	Info      json.RawMessage
	Duration  float64
	Portrait  bool
	VideoSize *int64
	Multi     *multiPost
}

type infoCache struct {
	mu sync.Mutex
	m  map[string]*cachedProbe
}

func newInfoCache() *infoCache { return &infoCache{m: map[string]*cachedProbe{}} }

func (c *infoCache) put(p *cachedProbe, urls ...string) {
	p.at = time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, u := range urls {
		if u != "" {
			c.m[cacheKey(u)] = p
		}
	}
	for k, v := range c.m {
		if time.Since(v.at) > infoCacheTTL {
			delete(c.m, k)
		}
	}
	for len(c.m) > infoCacheMax {
		oldest, key := time.Now(), ""
		for k, v := range c.m {
			if key == "" || v.at.Before(oldest) {
				oldest, key = v.at, k
			}
		}
		delete(c.m, key)
	}
}

// find — разбор ссылки любым путём, не старше срока.
func (c *infoCache) find(url string, ttl time.Duration) *cachedProbe {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.m[cacheKey(url)]
	if p == nil || time.Since(p.at) > ttl {
		return nil
	}
	return p
}

func (c *infoCache) get(url string, egress bool) *cachedProbe {
	if p := c.find(url, infoCacheTTL); p != nil && p.Egress == egress {
		return p
	}
	return nil
}
