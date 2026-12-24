package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"
)

// Ссылка «Исходный код» ведёт на рабочее имя git: его раздаёт zapret-links
// (links.json). Помним 10 минут; при сбое остаётся прежнее имя, повтор через
// 2 минуты. Обновление идёт в фоне — страница его не ждёт.
const (
	sourcePath  = "zapretdiscordyoutube/yt-dlp-gui"
	gitFallback = "git3.zapret.moe"
)

var gitHostRe = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)*\.zapret\.moe$`)

type gitLink struct {
	mu   sync.RWMutex
	host string
}

func (g *gitLink) url() string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return "https://" + g.host + "/" + sourcePath
}

func (g *gitLink) refresh(ctx context.Context, link string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", link, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "yt-grab/source-link")
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer r.Body.Close()
	var d struct {
		Families struct {
			Git struct {
				Link string `json:"link"`
			} `json:"git"`
		} `json:"families"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&d); err != nil {
		return err
	}
	host := strings.ToLower(strings.TrimSpace(d.Families.Git.Link))
	if r.StatusCode != 200 || !gitHostRe.MatchString(host) {
		return errors.New("links.json: негодное имя")
	}
	g.mu.Lock()
	g.host = host
	g.mu.Unlock()
	return nil
}

func (g *gitLink) loop(link string) {
	for {
		wait := 10 * time.Minute
		if g.refresh(context.Background(), link) != nil {
			wait = 2 * time.Minute
		}
		time.Sleep(wait)
	}
}

// --- YouTube напрямую: жив ли путь ---
//
// Блокировка по SNI не даёт ошибки: TCP проходит, TLS молчит, и yt-dlp просто
// ждёт. Поэтому путь проверяется отдельно коротким запросом; отказ — две
// неудачи подряд.
const ytReachHost = "www.youtube.com"

type ytReach struct {
	c         *Config
	mu        sync.Mutex
	known, ok bool
	checked   time.Time
	since     time.Time
	probe     func() bool // подмена для тестов
}

func newYTReach(c *Config) *ytReach {
	r := &ytReach{c: c}
	r.probe = r.alive
	return r
}

func (r *ytReach) alive() bool {
	d := &net.Dialer{Timeout: 4 * time.Second, Deadline: time.Now().Add(4 * time.Second)}
	if r.c.YTSourceIP != "" {
		d.LocalAddr = &net.TCPAddr{IP: net.ParseIP(r.c.YTSourceIP)}
	}
	conn, err := tls.DialWithDialer(d, "tcp4", ytReachHost+":443", &tls.Config{ServerName: ytReachHost})
	if err != nil {
		return false
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(4 * time.Second))
	// Одного рукопожатия мало: бывает, что поток глушат сразу после него.
	if _, err = io.WriteString(conn, "HEAD /generate_204 HTTP/1.1\r\nHost: "+ytReachHost+
		"\r\nConnection: close\r\n\r\n"); err != nil {
		return false
	}
	buf := make([]byte, 5)
	_, err = io.ReadFull(conn, buf)
	return err == nil && string(buf) == "HTTP/"
}

func (r *ytReach) direct() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	ttl := time.Minute
	if !r.ok {
		ttl = 20 * time.Second
	}
	if r.known && time.Since(r.checked) < ttl {
		return r.ok
	}
	ok := r.probe() || r.probe()
	at := time.Now()
	if !r.known || ok != r.ok {
		if !ok {
			way := "Запасного пути нет."
			if r.c.EgressProxy != "" {
				way = "Разбор и загрузки идут через egress."
			}
			log.Printf("[youtube] напрямую не отвечает (%s: TLS молчит или рвётся) — похоже на блокировку по SNI, см. AGENTS.md. %s",
				ytReachHost, way)
		} else if r.known {
			log.Printf("[youtube] напрямую снова отвечает (не отвечал %.0f мин)", at.Sub(r.since).Minutes())
		}
		r.since = at
	}
	r.known, r.ok, r.checked = true, ok, at
	return ok
}

func (r *ytReach) loop() {
	for {
		r.direct()
		time.Sleep(30 * time.Second)
	}
}

func (r *ytReach) state() (known, ok bool, out map[string]any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.known {
		return false, false, map[string]any{"ok": nil, "since": nil, "checked_age_sec": nil}
	}
	return true, r.ok, map[string]any{"ok": r.ok, "since": r.since.Unix(),
		"checked_age_sec": int64(time.Since(r.checked).Seconds())}
}

// egressFor — эту ссылку надо вести через egress: YouTube напрямую молчит.
func (r *ytReach) egressFor(url string) bool {
	return r.c.YTReachCheck && r.c.EgressProxy != "" && r.c.Proxy == "" && isYouTube(url) && !r.direct()
}
