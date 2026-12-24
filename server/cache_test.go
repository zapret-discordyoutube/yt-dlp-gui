package main

import "testing"

func TestCacheKeepsDifferentVideosApart(t *testing.T) {
	c := newInfoCache()
	first := &cachedProbe{}
	c.put(first, "https://example.com/watch?key=one")
	if c.get("https://example.com/watch?key=two", false) != nil {
		t.Error("другой ролик получил чужой разбор")
	}
	if c.get("https://example.com/watch?key=one", false) != first {
		t.Error("тот же ролик не найден")
	}
	if c.get("https://example.com/watch?key=one", true) != nil {
		t.Error("разбор напрямую не годится для egress: ссылки привязаны к IP")
	}
	c.put(first, "https://youtu.be/aqz-KE-bpKQ?si=1")
	if c.get("https://www.youtube.com/watch?v=aqz-KE-bpKQ&t=5", false) != first {
		t.Error("одна и та же запись YouTube разошлась по ключам")
	}
}

func TestCacheRefreshReplacesLinks(t *testing.T) {
	c := newInfoCache()
	old := &cachedProbe{Info: []byte("old"), Duration: 5}
	c.put(old, "https://youtu.be/aqz-KE-bpKQ", "https://example.com/other-name")
	c.refresh("https://youtu.be/aqz-KE-bpKQ", []byte("new"))
	for _, u := range []string{"https://youtu.be/aqz-KE-bpKQ", "https://example.com/other-name"} {
		if p := c.get(u, false); p == nil || string(p.Info) != "new" || p.Duration != 5 {
			t.Errorf("%s: %+v", u, p)
		}
	}
	if string(old.Info) != "old" {
		t.Error("отданный разбор изменён")
	}
	c.refresh("https://example.com/unknown", []byte("new")) // забытая ссылка — не беда
}
