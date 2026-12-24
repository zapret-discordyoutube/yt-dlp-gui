package main

import (
	"database/sql"
	"encoding/base64"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

// Обезличенная статистика. Храним и ничего больше:
//   - суточные счётчики;
//   - ленту скачанного: адрес ролика, даты, счётчик, размер самого ролика;
//   - времена отдельных скачиваний, ОКРУГЛЁННЫЕ ДО МИНУТЫ: при небольшом
//     трафике точная метка однозначно выделяет сеанс человека;
//   - замеры производительности (perf): домен сайта и числа, 30 дней.
//
// Ни IP, ни User-Agent, ни названий, ни выбранного формата.
var counters = []string{"api_info", "downloads_started", "downloads_done",
	"downloads_failed", "files_served", "bytes_served"}

var perfCols = []string{"error_kind", "engine", "bytes", "queue_ms", "prepare_ms",
	"download_ms", "process_ms", "total_ms", "avg_speed", "mirrors", "conn_ok", "conn_fail", "egress_bytes"}

const schema = `
CREATE TABLE IF NOT EXISTS daily (
    day TEXT PRIMARY KEY,
    api_info INTEGER NOT NULL DEFAULT 0, downloads_started INTEGER NOT NULL DEFAULT 0,
    downloads_done INTEGER NOT NULL DEFAULT 0, downloads_failed INTEGER NOT NULL DEFAULT 0,
    files_served INTEGER NOT NULL DEFAULT 0, bytes_served INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS feed (
    url TEXT PRIMARY KEY, first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
    count INTEGER NOT NULL DEFAULT 0, size INTEGER);
CREATE INDEX IF NOT EXISTS feed_last  ON feed(last_seen DESC);
CREATE INDEX IF NOT EXISTS feed_count ON feed(count DESC, last_seen DESC, url DESC);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT, url TEXT NOT NULL, at TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS events_url ON events(url, at DESC);
CREATE INDEX IF NOT EXISTS events_at  ON events(at);
CREATE TABLE IF NOT EXISTS perf (
    id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, site TEXT NOT NULL,
    outcome TEXT NOT NULL, error_kind TEXT, engine TEXT, bytes INTEGER, queue_ms INTEGER,
    prepare_ms INTEGER, download_ms INTEGER, process_ms INTEGER, total_ms INTEGER,
    avg_speed INTEGER, mirrors INTEGER, conn_ok INTEGER, conn_fail INTEGER, egress_bytes INTEGER);
CREATE INDEX IF NOT EXISTS perf_at ON perf(at);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS _probe (k INTEGER PRIMARY KEY);`

// Stats. db == nil — хранилище недоступно: счётчики молчат, сервис работает.
type Stats struct {
	c  *Config
	db *sql.DB
}

func openStats(c *Config) *Stats {
	s := &Stats{c: c}
	if err := s.open(); err != nil {
		log.Printf("хранилище статистики недоступно: %v", err)
		s.db = nil
	}
	return s
}

func (s *Stats) open() error {
	if err := os.MkdirAll(s.c.DataDir, 0o755); err != nil {
		return err
	}
	db, err := sql.Open("sqlite", "file:"+filepath.Join(s.c.DataDir, "stats.sqlite3")+
		"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)")
	if err != nil {
		return err
	}
	// Одно соединение: писатель и так один, а закрытие последнего соединения
	// в WAL запускает контрольную точку на каждой операции.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if _, err = db.Exec(schema); err != nil {
		db.Close()
		return err
	}
	s.db = db
	if n, err := s.cleanFeed(); err != nil {
		log.Printf("чистка ленты не удалась: %v", err)
	} else if n > 0 {
		log.Printf("чистка ленты: приведено ссылок %d", n)
	}
	return nil
}

// feedRules — номер правил canonicalURL. Правила ужесточились — номер растёт,
// и уже опубликованные ссылки один раз приводятся к новым (3 — подписи
// временных ссылок S3, Google, CloudFront).
const feedRules = "3"

// cleanFeed приводит накопленную ленту к текущим правилам. Записи, ставшие
// одинаковыми, сливаются: счётчики складываются, даты — крайние.
func (s *Stats) cleanFeed() (int, error) {
	var v string
	if s.db.QueryRow("SELECT value FROM meta WHERE key = 'migration_version'").Scan(&v); v == feedRules {
		return 0, nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	n := 0
	for _, table := range []string{"feed", "events"} {
		rows, err := tx.Query("SELECT DISTINCT url FROM " + table)
		if err != nil {
			return 0, err
		}
		change := map[string]string{}
		for rows.Next() {
			var u string
			if err := rows.Scan(&u); err != nil {
				rows.Close()
				return 0, err
			}
			if c := canonicalURL(u); c != u {
				change[u] = c
			}
		}
		if err := rows.Err(); err != nil {
			return 0, err
		}
		for old, clean := range change {
			if table == "events" {
				if _, err := tx.Exec("UPDATE events SET url = ? WHERE url = ?", clean, old); err != nil {
					return 0, err
				}
				continue
			}
			if _, err := tx.Exec(`INSERT INTO feed(url, first_seen, last_seen, count, size)
				SELECT ?, first_seen, last_seen, count, size FROM feed WHERE url = ?
				ON CONFLICT(url) DO UPDATE SET first_seen = min(first_seen, excluded.first_seen),
				last_seen = max(last_seen, excluded.last_seen), count = count + excluded.count,
				size = COALESCE(size, excluded.size)`, clean, old); err != nil {
				return 0, err
			}
			if _, err := tx.Exec("DELETE FROM feed WHERE url = ?", old); err != nil {
				return 0, err
			}
			n++
		}
	}
	if _, err := tx.Exec(`INSERT INTO meta(key, value) VALUES ('migration_version', ?)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value`, feedRules); err != nil {
		return 0, err
	}
	return n, tx.Commit()
}

func (s *Stats) exec(q string, args ...any) int64 {
	if s.db == nil {
		return 0
	}
	r, err := s.db.Exec(q, args...)
	if err != nil {
		log.Printf("статистика: %v", err)
		return 0
	}
	n, _ := r.RowsAffected()
	return n
}

func today() string { return time.Now().Format(time.DateOnly) }

const isoMicro = "2006-01-02T15:04:05.000000-07:00"

func minuteStamp(t time.Time) string { return t.UTC().Format("2006-01-02T15:04") + ":00+00:00" }

func (s *Stats) bump(counter string, n int64) {
	if n <= 0 || !slices.Contains(counters, counter) {
		return
	}
	s.exec("INSERT INTO daily(day, "+counter+") VALUES (?, ?) ON CONFLICT(day) DO UPDATE SET "+
		counter+" = "+counter+" + excluded."+counter, today(), n)
}

// recordDownload: размер — самого ролика, не скачанного файла; неизвестный
// прежний не затирает.
func (s *Stats) recordDownload(url string, size *int64) {
	if !s.c.FeedEnabled || url == "" {
		return
	}
	at := time.Now()
	ts := at.UTC().Format(isoMicro)
	s.exec(`INSERT INTO feed(url, first_seen, last_seen, count, size) VALUES (?, ?, ?, 1, ?)
		ON CONFLICT(url) DO UPDATE SET last_seen = excluded.last_seen, count = count + 1,
		size = COALESCE(excluded.size, size)`, url, ts, ts, size)
	s.exec("INSERT INTO events(url, at) VALUES (?, ?)", url, minuteStamp(at))
}

func (s *Stats) eventsFor(url string) []string {
	out := []string{}
	if s.db == nil || !s.c.FeedEnabled || url == "" {
		return out
	}
	rows, err := s.db.Query("SELECT at FROM events WHERE url = ? ORDER BY at DESC LIMIT 100", url)
	if err != nil {
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var at string
		if rows.Scan(&at) == nil {
			out = append(out, at)
		}
	}
	return out
}

// errorKind — категория ошибки: сам текст не храним, в нём бывает
// идентификатор ролика.
func errorKind(msg string) any {
	if msg == "" {
		return nil
	}
	low := strings.ToLower(msg)
	for _, k := range []struct {
		kind  string
		words []string
	}{
		{"stall", []string{"перестал отдавать"}},
		{"size", []string{"превышает", "размер"}},
		{"disk", []string{"места"}},
		{"unsupported", []string{"не поддерживается"}},
		{"unavailable", []string{"недоступно", "приватное", "возрастным"}},
		{"internal", []string{"внутренняя"}},
		{"http403", []string{"403"}},
		{"postprocess", []string{"postprocessing", "conversion"}},
	} {
		for _, w := range k.words {
			if strings.Contains(low, w) {
				return k.kind
			}
		}
	}
	return "other"
}

func (s *Stats) recordPerf(t *Task) {
	site := []rune(siteHost(hostOf(t.URL)))
	if len(site) > 100 {
		site = site[:100]
	}
	args := []any{minuteStamp(time.Now()), string(site), t.Status}
	for _, c := range perfCols {
		switch c {
		case "error_kind":
			if t.Status == "error" {
				args = append(args, errorKind(t.Error))
			} else {
				args = append(args, nil)
			}
		case "bytes":
			args = append(args, t.Filesize)
		default:
			args = append(args, t.metrics[c])
		}
	}
	s.exec("INSERT INTO perf(at, site, outcome, "+strings.Join(perfCols, ", ")+") VALUES (?"+
		strings.Repeat(", ?", len(args)-1)+")", args...)
}

// prune — сроки хранения; 0 отключает очистку.
func (s *Stats) prune() {
	cut := func(days int) string { return time.Now().UTC().AddDate(0, 0, -days).Format(isoMicro) }
	var n [4]int64
	if d := s.c.EventRetentionDays; d > 0 {
		n[0] = s.exec("DELETE FROM events WHERE at < ?", cut(d))
	}
	if d := s.c.PerfRetentionDays; d > 0 {
		n[1] = s.exec("DELETE FROM perf WHERE at < ?", cut(d))
	}
	if d := s.c.FeedRetentionDays; d > 0 {
		n[2] = s.exec("DELETE FROM feed WHERE last_seen < ?", cut(d))
	}
	if d := s.c.DailyRetentionDays; d > 0 {
		n[3] = s.exec("DELETE FROM daily WHERE day < ?",
			time.Now().AddDate(0, 0, -d).Format(time.DateOnly))
	}
	if n != [4]int64{} {
		log.Printf("очистка: событий %d, замеров %d, записей ленты %d, суток %d", n[0], n[1], n[2], n[3])
	}
}

type feedItem struct {
	URL       string `json:"url"`
	FirstSeen string `json:"first_seen"`
	LastSeen  string `json:"last_seen"`
	Count     int64  `json:"count"`
	Size      *int64 `json:"size"`
}

func encodeCursor(r feedItem, popular bool) string {
	key := r.LastSeen + "\x1f" + r.URL
	if popular {
		key = fmt.Sprint(r.Count) + "\x1f" + key
	}
	return base64.RawURLEncoding.EncodeToString([]byte(key))
}

func decodeCursor(cur string, popular bool) []any {
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(cur, "="))
	if err != nil {
		return nil
	}
	parts := strings.Split(string(raw), "\x1f")
	if (popular && len(parts) != 3) || (!popular && len(parts) != 2) {
		return nil
	}
	out := make([]any, len(parts))
	for i, p := range parts {
		out[i] = p
	}
	return out
}

// feed листается по ключу сортировки, а не по OFFSET: last_seen меняется при
// каждом скачивании, и записи прыгали бы между страницами.
func (s *Stats) feed(popular bool, cursor string) []feedItem {
	out := []feedItem{}
	if s.db == nil || !s.c.FeedEnabled {
		return out
	}
	order, where := "last_seen DESC, url DESC", ""
	if popular {
		order = "count DESC, last_seen DESC, url DESC"
	}
	var args []any
	if k := decodeCursor(cursor, popular); cursor != "" && k != nil {
		if popular {
			where = "WHERE (count < ?) OR (count = ? AND last_seen < ?) OR (count = ? AND last_seen = ? AND url < ?) "
			args = []any{k[0], k[0], k[1], k[0], k[1], k[2]}
		} else {
			where = "WHERE (last_seen < ?) OR (last_seen = ? AND url < ?) "
			args = []any{k[0], k[0], k[1]}
		}
	}
	rows, err := s.db.Query("SELECT url, first_seen, last_seen, count, size FROM feed "+where+
		"ORDER BY "+order+" LIMIT ?", append(args, max(1, min(s.c.FeedPageSize, 200)))...)
	if err != nil {
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var i feedItem
		if rows.Scan(&i.URL, &i.FirstSeen, &i.LastSeen, &i.Count, &i.Size) == nil {
			out = append(out, i)
		}
	}
	return out
}

// feedPage — страница ленты с меткой следующей.
func (s *Stats) feedPage(popular bool, cursor string) map[string]any {
	items := s.feed(popular, cursor)
	var next any
	if len(items) > 0 && len(items) == s.c.FeedPageSize {
		next = encodeCursor(items[len(items)-1], popular)
	}
	var unique, total int64
	if s.db != nil {
		_ = s.db.QueryRow("SELECT COUNT(*), COALESCE(SUM(count), 0) FROM feed").Scan(&unique, &total)
	}
	return map[string]any{"items": items, "next_cursor": next, "page_size": s.c.FeedPageSize,
		"totals": map[string]any{"unique": unique, "total": total}}
}

func (s *Stats) sums(q string, args ...any) (map[string]map[string]any, error) {
	rows, err := s.db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]map[string]any{}
	for rows.Next() {
		var day string
		v := make([]int64, len(counters))
		dst := []any{&day}
		for i := range v {
			dst = append(dst, &v[i])
		}
		if err := rows.Scan(dst...); err != nil {
			return nil, err
		}
		m := map[string]any{}
		for i, c := range counters {
			m[c] = v[i]
		}
		out[day] = m
	}
	return out, rows.Err()
}

// summary — ряд за 30 суток и итог за всё время; суммы за неделю и месяц
// браузер складывает сам.
func (s *Stats) summary() map[string]any {
	zero := func() map[string]any {
		m := map[string]any{}
		for _, c := range counters {
			m[c] = 0
		}
		return m
	}
	empty := map[string]any{"all": zero(), "series": []any{}, "since": nil}
	if s.db == nil {
		return empty
	}
	var sum []string
	for _, c := range counters {
		sum = append(sum, "COALESCE(SUM("+c+"), 0)")
	}
	all, err := s.sums("SELECT '', " + strings.Join(sum, ", ") + " FROM daily")
	if err != nil {
		return empty
	}
	start := time.Now().AddDate(0, 0, -29)
	days, err := s.sums("SELECT day, "+strings.Join(counters, ", ")+" FROM daily WHERE day >= ?",
		start.Format(time.DateOnly))
	if err != nil {
		return empty
	}
	series := []any{}
	for i := range 30 {
		d := start.AddDate(0, 0, i).Format(time.DateOnly)
		m := days[d]
		if m == nil {
			m = zero()
		}
		m["day"] = d
		series = append(series, m)
	}
	var since *string
	_ = s.db.QueryRow("SELECT MIN(day) FROM daily").Scan(&since)
	return map[string]any{"all": all[""], "series": series, "since": since}
}

// selftest: БД действительно пишется.
func (s *Stats) selftest() bool {
	if s.db == nil {
		return false // открывается только при запуске: /readyz просит перезапуск
	}
	_, err := s.db.Exec("INSERT OR REPLACE INTO _probe(k) VALUES (1); DELETE FROM _probe")
	return err == nil
}
