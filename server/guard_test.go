package main

import (
	"net/netip"
	"os"
	"path/filepath"
	"testing"
)

func TestPrivateAddressesAreRefused(t *testing.T) {
	for _, s := range []string{"127.0.0.1", "10.1.2.3", "172.16.0.1", "192.168.1.1", "169.254.169.254",
		"100.64.0.1", "0.0.0.0", "224.0.0.1", "255.255.255.255", "::1", "::", "fe80::1", "fd00::1",
		"::ffff:10.0.0.1", "::ffff:127.0.0.1", "64:ff9b::a00:1", "2002:a00:1::"} {
		if isPublicIP(netip.MustParseAddr(s)) {
			t.Errorf("%s считается публичным", s)
		}
	}
	for _, s := range []string{"8.8.8.8", "142.250.1.1", "2a00:1450:4001::1", "::ffff:8.8.8.8"} {
		if !isPublicIP(netip.MustParseAddr(s)) {
			t.Errorf("%s считается внутренним", s)
		}
	}
}

func TestSafePath(t *testing.T) {
	c := testConfig(t)
	m := newManager(c, nil, newInfoCache())
	outside := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(outside, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(c.DownloadDir, "link.mp4")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(c.DownloadDir, "a..b.mp4"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"", ".", "..", "../secret", "/etc/passwd", "a/b", "a\x00b", "link.mp4", "none.mp4"} {
		if p := m.safePath(n); p != "" {
			t.Errorf("safePath(%q) = %q", n, p)
		}
	}
	if m.safePath("a..b.mp4") == "" {
		t.Error("обычный файл не отдаётся")
	}
}

// Подпись временной ссылки не должна попасть в публичную ленту.
func TestFeedDropsSignedURLs(t *testing.T) {
	for in, want := range map[string]string{
		"https://b.s3.amazonaws.com/o/f.mp4?X-Amz-Credential=A&X-Amz-Signature=B&v=1": "https://b.s3.amazonaws.com/o/f.mp4?v=1",
		"https://storage.googleapis.com/b/f.mp4?X-Goog-Signature=B&Expires=1":         "https://storage.googleapis.com/b/f.mp4",
		"https://d1.cloudfront.net/f.mp4?Policy=A&Signature=B&Key-Pair-Id=C":          "https://d1.cloudfront.net/f.mp4",
	} {
		if got := canonicalURL(in); got != want {
			t.Errorf("%s → %s", in, got)
		}
	}
}

// Уже опубликованные подписи убираются из ленты при первом запуске новых
// правил, один раз; слившиеся записи складываются.
func TestPublishedSignaturesAreCleaned(t *testing.T) {
	c := testConfig(t)
	s := openStats(c)
	const clean, signed = "https://b.s3.amazonaws.com/f.mp4", "https://b.s3.amazonaws.com/f.mp4?X-Amz-Signature=S"
	for u, n := range map[string]int{clean: 2, signed: 3} {
		s.exec("INSERT INTO feed(url, first_seen, last_seen, count) VALUES (?, ?, ?, ?)", u, "2026-01-0"+itoa(n), "2026-02-0"+itoa(n), n)
		s.exec("INSERT INTO events(url, at) VALUES (?, ?)", u, "2026-02-01T00:00:00+00:00")
	}
	s.exec("UPDATE meta SET value = '2' WHERE key = 'migration_version'")
	s.db.Close()
	s = openStats(c)
	f := s.feed(false, "")
	if len(f) != 1 || f[0].URL != clean || f[0].Count != 5 || f[0].FirstSeen != "2026-01-02" || f[0].LastSeen != "2026-02-03" {
		t.Errorf("лента: %+v", f)
	}
	if e := s.eventsFor(clean); len(e) != 2 {
		t.Errorf("события: %v", e)
	}
	if n, err := s.cleanFeed(); n != 0 || err != nil {
		t.Errorf("повторная чистка: %d %v", n, err)
	}
}
