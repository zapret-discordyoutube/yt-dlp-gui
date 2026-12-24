package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	assets "ytgrab"
)

type server struct {
	c       *Config
	m       *Manager
	probers *probers
	cache   *infoCache
	stats   *Stats
	git     *gitLink
	reach   *ytReach
	limits  *rateLimiter
	closing chan struct{}

	index, statsPage string
	flightMu         sync.Mutex
	flight           map[string]*flight
	// probe и info — подмена для тестов.
	probe func(ctx context.Context, url string) (*probeReply, error)
	info  func(ctx context.Context, url string) (json.RawMessage, error)
}

func newServer(c *Config) *server {
	cache := newInfoCache()
	s := &server{c: c, cache: cache, stats: openStats(c), probers: newProbers(c),
		git: &gitLink{host: gitFallback}, reach: newYTReach(c), limits: newRateLimiter(c),
		closing: make(chan struct{}), flight: map[string]*flight{}}
	s.probe, s.info = s.probers.probe, s.probers.info
	s.m = newManager(c, newJobPool(c), cache)
	s.m.fetch = newFetcher(c, s.freshLinks)
	s.m.onComplete = s.taskDone
	s.index, s.statsPage = s.loadPage("index.html"), s.loadPage("stats.html")
	return s
}

// taskDone считает исход задачи. В ленту идёт приведённая ссылка: один ролик —
// одна запись, без меток перехода и токенов.
func (s *server) taskDone(t Task) {
	switch t.Status {
	case "finished":
		s.stats.bump("downloads_done", 1)
		s.stats.recordDownload(canonicalURL(t.URL), t.VideoSize)
	case "error":
		s.stats.bump("downloads_failed", 1)
	}
	s.stats.recordPerf(&t)
}

// loadPage читает шаблон и подставляет то, что не меняется до перезапуска.
// {{source_url}} и {{initial}} подставляются на каждый запрос.
func (s *server) loadPage(name string) string {
	raw, err := assets.FS.ReadFile("templates/" + name)
	if err != nil {
		log.Fatal(err)
	}
	css, _ := assets.FS.ReadFile("static/style.css")
	sum := sha256.Sum256(css)
	gb := float64(s.c.MaxFilesizeMB) / 1024
	return strings.NewReplacer(
		"{{css_version}}", hex.EncodeToString(sum[:4]),
		"{{max_gb}}", strconv.FormatFloat(math.Round(gb*10)/10, 'f', -1, 64),
		"{{max_gb_int}}", itoa(s.c.MaxFilesizeMB/1024),
		"{{max_filesize_mb}}", itoa(s.c.MaxFilesizeMB),
		"{{max_hours}}", itoa(s.c.MaxDurationSec/3600),
		"{{ttl_hours}}", itoa(s.c.FileTTLMinutes/60),
		"{{playlist_max}}", itoa(s.c.PlaylistMax),
	).Replace(string(raw))
}

func (s *server) handler() http.Handler {
	mux := http.NewServeMux()
	static, _ := fs.Sub(assets.FS, "static")
	files := http.StripPrefix("/static/", http.FileServerFS(static))
	mux.HandleFunc("GET /static/", func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/") {
			http.NotFound(w, r) // без списков каталогов
			return
		}
		w.Header().Set("Cache-Control", "public, max-age=2592000")
		files.ServeHTTP(w, r)
	})
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) { s.page(w, s.index, "") })
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		// Данные вшиты в страницу: иначе она мигает прочерками при загрузке.
		initial, _ := json.Marshal(map[string]any{"stats": s.stats.summary(), "feed": s.stats.feedPage(false, "")})
		s.page(w, s.statsPage, string(initial))
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"ok": true, "version": s.probers.version.Load()})
	})
	mux.HandleFunc("GET /readyz", s.readyz)
	mux.HandleFunc("POST /api/info", s.apiInfo)
	mux.HandleFunc("POST /api/downloads", s.apiDownload)
	mux.HandleFunc("GET /api/tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		if t, _, ok := s.m.view(r.PathValue("id")); ok {
			writeJSON(w, 200, t)
		} else {
			fail(w, 404, "Задача не найдена")
		}
	})
	mux.HandleFunc("POST /api/tasks/{id}/cancel", s.apiCancel)
	mux.HandleFunc("GET /api/tasks/{id}/progress", s.apiProgress)
	mux.HandleFunc("GET /api/tasks/{id}/file", s.apiFile)
	mux.HandleFunc("GET /api/stats", func(w http.ResponseWriter, r *http.Request) {
		cacheable(w)
		writeJSON(w, 200, s.stats.summary())
	})
	mux.HandleFunc("GET /api/feed", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		cacheable(w)
		writeJSON(w, 200, s.stats.feedPage(q.Get("order") == "popular", q.Get("cursor")))
	})
	mux.HandleFunc("GET /api/feed/events", s.apiFeedEvents)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("X-Frame-Options", "DENY")
		mux.ServeHTTP(w, r)
	})
}

func (s *server) page(w http.ResponseWriter, tpl, initial string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = strings.NewReplacer("{{source_url}}", s.git.url(), "{{initial}}", initial).WriteString(w, tpl)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		log.Printf("ответ не сериализовался: %v", err)
		code = 500
		b.Reset()
		b.WriteString(`{"error":"Внутренняя ошибка"}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(b.Bytes())
}

func fail(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func cacheable(w http.ResponseWriter) { w.Header().Set("Cache-Control", "public, max-age=15") }

// --- адрес клиента и лимиты ---

// clientIP: за nginx верим последнему адресу X-Forwarded-For — его дописал
// наш прокси, остальное мог прислать сам клиент.
func (s *server) clientIP(r *http.Request) string {
	if s.c.TrustProxy {
		if v := r.Header.Values("X-Forwarded-For"); len(v) > 0 {
			parts := strings.Split(strings.Join(v, ","), ",")
			if ip := strings.TrimSpace(parts[len(parts)-1]); ip != "" {
				return ip
			}
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

type rateLimiter struct {
	window time.Duration
	mu     sync.Mutex
	hits   map[string][]time.Time
	lastGC time.Time
}

func newRateLimiter(c *Config) *rateLimiter {
	return &rateLimiter{window: time.Duration(c.RateWindowSec) * time.Second, hits: map[string][]time.Time{}}
}

func (l *rateLimiter) ok(key string, limit int) bool {
	at := time.Now()
	cut := at.Add(-l.window)
	l.mu.Lock()
	defer l.mu.Unlock()
	if at.Sub(l.lastGC) > time.Minute {
		// Без уборки словарь рос бы вечно: каждый новый адрес — запись.
		l.lastGC = at
		for k, q := range l.hits {
			if len(q) == 0 || q[len(q)-1].Before(cut) {
				delete(l.hits, k)
			}
		}
	}
	q := l.hits[key]
	for len(q) > 0 && q[0].Before(cut) {
		q = q[1:]
	}
	if len(q) >= limit {
		l.hits[key] = q
		return false
	}
	l.hits[key] = append(q, at)
	return true
}

// --- разбор тела запроса ---

type body map[string]any

func readBody(w http.ResponseWriter, r *http.Request) body {
	var v any
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&v) != nil {
		return body{}
	}
	if m, ok := v.(map[string]any); ok {
		return m
	}
	return body{}
}

func (b body) str(k, d string) string {
	switch v := b[k].(type) {
	case nil:
		return d
	case string:
		return v
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	default:
		return fmt.Sprint(v)
	}
}

// yes — истинность в смысле JavaScript/Python: непустое значение.
func (b body) yes(k string) bool {
	switch v := b[k].(type) {
	case nil:
		return false
	case bool:
		return v
	case string:
		return v != ""
	case float64:
		return v != 0
	case []any:
		return len(v) > 0
	case map[string]any:
		return len(v) > 0
	}
	return true
}

var messages = map[string]string{
	"empty_or_too_long": "Пустая или слишком длинная ссылка",
	"bad_scheme":        "Нужна ссылка http:// или https://",
	"private_host":      "Этот адрес недоступен",
	"bad_format_id":     "Недопустимый формат",
	"unknown_acodec":    "Неизвестный аудиокодек",
	"unknown_vcodec":    "Неизвестный видеокодек",
	"unknown_vaudio":    "Неизвестный формат звука",
	"unknown_height":    "Неизвестное разрешение",
	"unknown_kind":      "Неизвестный тип",
	"unknown_lang":      "Неизвестный язык дорожки",
}

func messageFor(err error, d string) string {
	if m, ok := messages[err.Error()]; ok {
		return m
	}
	return d
}

// --- разбор ссылки ---

type flight struct {
	done chan struct{}
	res  *cachedProbe
	err  error
}

// resolve — разбор ссылки: из кэша, из идущего сейчас разбора той же ссылки
// или новый. Разбор не прерывается уходом клиента: его результат нужен и
// остальным, и самой загрузке.
func (s *server) resolve(ctx context.Context, link string) (*cachedProbe, error) {
	if p := s.cache.find(link, answerTTL); p != nil && len(p.Result) > 0 && p.Egress == s.reach.egressFor(link) {
		return p, nil
	}
	s.flightMu.Lock()
	f := s.flight[link]
	if f == nil {
		f = &flight{done: make(chan struct{})}
		s.flight[link] = f
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 170*time.Second)
			defer cancel()
			f.res, f.err = s.doProbe(ctx, link)
			s.flightMu.Lock()
			delete(s.flight, link)
			s.flightMu.Unlock()
			close(f.done)
		}()
	}
	s.flightMu.Unlock()
	select {
	case <-f.done:
		return f.res, f.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *server) doProbe(ctx context.Context, link string) (*cachedProbe, error) {
	m, err := s.probe(ctx, link)
	if err != nil {
		return nil, err
	}
	var brief struct {
		WebpageURL string  `json:"webpage_url"`
		Duration   float64 `json:"duration"`
		ViaEgress  bool    `json:"via_egress"`
	}
	_ = json.Unmarshal(m.Result, &brief)
	p := &cachedProbe{Egress: brief.ViaEgress, Result: m.Result, Duration: brief.Duration,
		Portrait: m.Portrait, VideoSize: m.VideoSize, Multi: m.Multi}
	if string(m.Info) != "null" {
		p.Info = m.Info
	}
	// Эфир и пустой разбор не запоминаем: их ссылки живут недолго. Плейлист
	// тоже отдаётся из списка заново.
	if len(p.Info) > 0 || p.Multi != nil {
		s.cache.put(p, link, brief.WebpageURL)
		go s.verifyLinks(link, p)
	}
	return p, nil
}

func (s *server) apiInfo(w http.ResponseWriter, r *http.Request) {
	if !s.limits.ok("info:"+s.clientIP(r), s.c.RateMaxInfo) {
		fail(w, 429, "Слишком много запросов, подождите немного")
		return
	}
	link, err := validateURL(r.Context(), readBody(w, r).str("url", ""))
	if err != nil {
		fail(w, 400, messageFor(err, "Плохая ссылка"))
		return
	}
	p, err := s.resolve(r.Context(), link)
	if err == nil {
		s.stats.bump("api_info", 1)
		writeJSON(w, 200, p.Result)
		return
	}
	var pe *probeError
	switch {
	case !errors.As(err, &pe) || pe.kind == "internal":
		fail(w, 502, "Не удалось получить информацию о видео")
	case pe.kind == "download":
		fail(w, 400, pe.msg)
	case pe.msg == "too_long":
		fail(w, 400, fmt.Sprintf("Слишком длинное видео (лимит %d ч)", s.c.MaxDurationSec/3600))
	case pe.msg == "upcoming":
		fail(w, 400, "Эфир ещё не начался — попробуйте, когда трансляция пойдёт")
	case pe.msg == "age_restricted":
		fail(w, 400, "Видео с возрастным ограничением: YouTube отдаёт его только "+
			"после входа в аккаунт, а сервис работает без аккаунтов")
	case pe.msg == "no_formats":
		fail(w, 400, "Источник не отдал ни одного формата для скачивания")
	default:
		fail(w, 400, "Не удалось разобрать ссылку")
	}
}

// --- запуск загрузки ---

func cutRunes(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n])
	}
	return s
}

func (s *server) apiDownload(w http.ResponseWriter, r *http.Request) {
	if !s.limits.ok("download:"+s.clientIP(r), s.c.RateMaxDownload) {
		fail(w, 429, "Слишком много загрузок, подождите немного")
		return
	}
	if s.m.quotaExceeded() {
		fail(w, 503, "На сервере временно нет места, попробуйте позже")
		return
	}
	d := readBody(w, r)
	link, err := validateURL(r.Context(), d.str("url", ""))
	if err != nil {
		fail(w, 400, messageFor(err, "Плохая ссылка"))
		return
	}
	spec, code, msg := s.buildTask(r.Context(), link, d)
	if msg != "" {
		fail(w, code, msg)
		return
	}
	t, err := s.m.create(spec)
	if err != nil {
		// Честный отказ сразу, а не молчаливое ожидание в очереди.
		fail(w, 503, "Сервис сейчас перегружен, попробуйте через пару минут")
		return
	}
	s.stats.bump("downloads_started", 1)
	writeJSON(w, 201, t)
}

// buildTask — запрос страницы в задание исполнителю. От клиента берётся только
// выбор из перечня; списки роликов и числа сервер получает сам.
func (s *server) buildTask(ctx context.Context, link string, d body) (taskSpec, int, string) {
	kind := d.str("kind", "video")
	images := kind == "image"
	live := d.yes("is_live")
	// «Для ТВ» — только одиночное видео.
	tv := d.yes("tv") && kind == "video" && !live
	t := taskSpec{URL: link, IsLive: live, Images: images, Extra: extraOpts{}}

	var clip *clipRange
	if !images {
		var err error
		if clip, err = parseClip(d.str("clip_from", ""), d.str("clip_to", "")); err != nil {
			return t, 400, "Неверный отрезок: конец должен быть больше начала"
		}
	}
	// Путь выбирает сервер: YouTube, который напрямую молчит, идёт через
	// egress, даже если страницу открыли до поломки.
	t.UseEgress = d.yes("via_egress") || s.reach.egressFor(link)
	probed := s.cache.get(link, t.UseEgress)
	if probed == nil {
		probed = &cachedProbe{}
	}

	var err error
	switch {
	case images:
		t.Label = "фото"
	case d.yes("format_id"):
		t.Fmt, t.Extra, t.Label, err = buildFromFormatID(d.str("format_id", ""), d.str("container", "auto"))
	default:
		height := d.str("height", "auto")
		if tv && (height == "auto" || height == "2160" || height == "1440" || height == "1080") {
			height = tvMaxHeight
		}
		t.Fmt, t.Extra, t.Label, err = s.c.buildFormat(formatChoice{Kind: kind, Height: height,
			ACodec: d.str("acodec", "best"), VCodec: d.str("vcodec", "auto"),
			VAudio: d.str("vaudio", "auto"), ALang: d.str("alang", ""),
			Portrait: probed.Portrait, Duration: probed.Duration,
			// К отрезку лимит размера при выборе не применяется: от длинного
			// 4K нужен кусок, а не 1080p.
			SizeCap: clip == nil && !live})
	}
	if err != nil {
		return t, 400, messageFor(err, "Неверный выбор формата")
	}

	if !images {
		features := map[string]bool{}
		for _, f := range featureKeys {
			if d.yes(f.key) {
				features[f.key] = true
			}
		}
		fk := kind
		if d.yes("format_id") {
			fk = "video"
		}
		// Музыке обложка и метаданные нужны всегда.
		if fk == "audio" {
			features["embed_thumbnail"], features["embed_metadata"] = true, true
		}
		var label string
		t.Fmt, t.Extra, label, t.Bundle = applyFeatures(t.Fmt, t.Extra, features, fk)
		if label != "" {
			t.Label += " · " + label
		}
		if clip != nil {
			t.Label += " · ✂ " + clip.label()
			t.Clip = clip
		}
	}

	t.Title = cutRunes(d.str("title", ""), 200)
	if t.Title == "" {
		t.Title = "Видео"
	}
	if th := d.str("thumbnail", ""); hasAnyPrefix(th, "http://", "https://") {
		t.Thumbnail = &th
	}
	noClip := func(l string) string { l, _, _ = strings.Cut(l, " · ✂"); return l }

	// Пост с несколькими видео — все записи архивом.
	if d.yes("multi") && !images && !d.yes("playlist") {
		post := s.cache.find(link, infoCacheTTL)
		if post == nil || post.Multi == nil {
			post, _ = s.resolve(ctx, link)
		}
		if post != nil && post.Multi != nil {
			mp := post.Multi
			// Номера записей карусели — сквозные для фото и видео.
			n := mp.Entries
			if n == 0 {
				n = mp.Videos
			}
			t.Playlist = min(n, s.c.PlaylistMax)
			t.Clip, t.Bundle = nil, false
			what := itoa(mp.Videos) + " видео"
			if mp.Images > 0 {
				t.Extra[postImagesKey] = true
				what += " + " + itoa(mp.Images) + " фото"
			}
			t.Label = what + " · " + noClip(t.Label)
		}
	}
	if d.yes("playlist") {
		if images || d.yes("format_id") || !isYouTubeList(link) {
			return t, 400, "Архивом можно скачать только плейлист или канал YouTube"
		}
		p, err := s.resolve(ctx, link)
		if err != nil {
			return t, 400, "Не удалось получить список роликов плейлиста"
		}
		var list struct {
			Title   string `json:"title"`
			Entries []struct {
				Thumbnail *string `json:"thumbnail"`
			} `json:"entries"`
		}
		_ = json.Unmarshal(p.Result, &list)
		t.Playlist = min(len(list.Entries), s.c.PlaylistMax)
		if t.Playlist == 0 {
			return t, 400, "В плейлисте нет доступных роликов"
		}
		t.Clip, t.Bundle = nil, false
		if t.Title = cutRunes(list.Title, 200); t.Title == "" {
			t.Title = "Плейлист"
		}
		if list.Entries[0].Thumbnail != nil {
			t.Thumbnail = list.Entries[0].Thumbnail
		}
		t.Label = fmt.Sprintf("Плейлист · %d шт. · %s", t.Playlist, noClip(t.Label))
	}
	if tv && t.Playlist == 0 && !t.Bundle {
		t.TV = true
		t.Extra["merge_output_format"] = "mkv"
		t.Label += " · для ТВ"
	}
	if !images && !live && t.Playlist == 0 {
		t.VideoSize = probed.VideoSize
	}
	return t, 0, ""
}

// --- задачи ---

// Списка задач здесь сознательно нет: он отдавал бы чужие ссылки и id, а id —
// единственная защита чужого файла.

func (s *server) apiCancel(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, _, ok := s.m.view(id); !ok {
		fail(w, 404, "Задача не найдена")
	} else if !s.m.cancel(id) {
		fail(w, 409, "Задача уже завершена")
	} else {
		writeJSON(w, 200, map[string]bool{"cancelled": true})
	}
}

// apiProgress — поток событий. Обновление уходит сразу, как только задача
// изменилась, но не чаще 5 раз в секунду.
func (s *server) apiProgress(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, _, ok := s.m.view(id); !ok {
		fail(w, 404, "Задача не найдена")
		return
	}
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Accel-Buffering", "no")
	rc := http.NewResponseController(w)
	send := func(text string) bool {
		if _, err := w.Write([]byte(text)); err != nil {
			return false
		}
		return rc.Flush() == nil
	}
	deadline := time.NewTimer(time.Duration(s.c.SSEMaxSeconds) * time.Second)
	defer deadline.Stop()
	ping := time.NewTicker(15 * time.Second)
	defer ping.Stop()
	var last []byte
	for {
		t, changed, ok := s.m.view(id)
		if !ok {
			send("data: {\"status\": \"gone\"}\n\n")
			return
		}
		payload, err := json.Marshal(t)
		if err != nil {
			return
		}
		if !bytes.Equal(payload, last) {
			if !send("data: " + string(payload) + "\n\n") {
				return
			}
			last = payload
		}
		if !activeStatuses[t.Status] {
			return
		}
		select {
		case <-changed:
			select {
			case <-time.After(200 * time.Millisecond):
			case <-r.Context().Done():
				return
			}
		case <-ping.C:
			// Без записи обрыв клиента остаётся незамеченным.
			if !send(": ping\n\n") {
				return
			}
		case <-deadline.C:
			send(": timeout\n\n")
			return
		case <-s.closing:
			return
		case <-r.Context().Done():
			return
		}
	}
}

func (s *server) apiFile(w http.ResponseWriter, r *http.Request) {
	const gone = "Файл удалён с сервера — запустите загрузку заново"
	t, ok := s.m.snapshot(r.PathValue("id"))
	switch {
	case !ok:
		fail(w, 404, "Задача не найдена")
		return
	case t.Status == "served":
		fail(w, 410, "Файл уже удалён с сервера — запустите загрузку заново")
		return
	case t.Status != "finished" || t.Filename == "":
		fail(w, 409, "Файл ещё не готов")
		return
	}
	path := s.m.safePath(t.Filename)
	if path == "" {
		fail(w, 410, gone)
		return
	}
	f, err := os.Open(path)
	if err != nil {
		fail(w, 410, gone)
		return
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		fail(w, 410, gone)
		return
	}
	h := w.Header()
	h.Set("Content-Disposition", contentDisposition(t.DisplayName))
	h.Set("Cache-Control", "private, no-cache")
	h.Set("ETag", fmt.Sprintf(`"%x-%x"`, st.ModTime().UnixNano(), st.Size()))
	if h.Get("Content-Type") == "" {
		h.Set("Content-Type", contentType(t.Filename))
	}
	// Считаем только первую выдачу: докачка по Range не удваивает цифры.
	if r.Method == http.MethodGet && s.m.markServed(t.ID) {
		s.stats.bump("files_served", 1)
		s.stats.bump("bytes_served", st.Size())
	}
	http.ServeContent(w, r, "", st.ModTime(), f)
}

func contentType(name string) string {
	switch strings.ToLower(name[strings.LastIndexByte(name, '.')+1:]) {
	case "mp4", "m4v":
		return "video/mp4"
	case "mkv":
		return "video/x-matroska"
	case "webm":
		return "video/webm"
	case "mov":
		return "video/quicktime"
	case "mp3":
		return "audio/mpeg"
	case "m4a":
		return "audio/mp4"
	case "opus", "ogg":
		return "audio/ogg"
	case "zip":
		return "application/zip"
	case "jpg", "jpeg":
		return "image/jpeg"
	case "png":
		return "image/png"
	case "webp":
		return "image/webp"
	}
	return "application/octet-stream"
}

// contentDisposition: имя с кириллицей — по RFC 5987, рядом запасное ASCII.
func contentDisposition(name string) string {
	ascii := strings.Map(func(r rune) rune {
		if r < 0x20 || r > 0x7e || r == '"' || r == '\\' || r == '%' {
			return '_'
		}
		return r
	}, name)
	return `attachment; filename="` + ascii + `"; filename*=UTF-8''` + url.PathEscape(name)
}

func (s *server) apiFeedEvents(w http.ResponseWriter, r *http.Request) {
	if !s.limits.ok("info:"+s.clientIP(r), s.c.RateMaxInfo) {
		fail(w, 429, "Слишком много запросов, подождите немного")
		return
	}
	link := r.URL.Query().Get("url")
	if link == "" {
		fail(w, 400, "Не указана ссылка")
		return
	}
	cacheable(w)
	writeJSON(w, 200, map[string]any{"url": link, "times": s.stats.eventsFor(canonicalURL(link)),
		"retention_days": s.c.EventRetentionDays})
}

// readyz — настоящая готовность: диск, квота, уборщик, БД, ffmpeg, очередь.
// Числа — только локальному мониторингу: сайт публичный.
func (s *server) readyz(w http.ResponseWriter, r *http.Request) {
	h := s.m.health()
	_, ffErr := exec.LookPath("ffmpeg")
	checks := map[string]bool{
		"ffmpeg":     ffErr == nil,
		"stats_db":   s.stats.selftest(),
		"disk_free":  h.FreeDiskMB != nil && *h.FreeDiskMB >= int64(s.c.MinFreeDiskMB),
		"disk_quota": h.DownloadsMB < float64(s.c.DiskQuotaMB),
		"janitor":    h.JanitorAge < int64(s.c.JanitorIntervalSec*3+30),
		"queue":      h.QueuePending < s.c.QueueMax,
		"engine":     s.probers.version.Load() != "",
	}
	ok := true
	for _, v := range checks {
		ok = ok && v
	}
	warnings := []string{}
	known, direct, yt := s.reach.state()
	if known && !direct {
		warnings = append(warnings, "youtube_direct")
	}
	if s.c.VAAPIDevice != "" && !s.c.vaapiReady() {
		// Работает, но «для ТВ» кодирует процессор — в разы дольше.
		warnings = append(warnings, "tv_gpu")
	}
	out := map[string]any{"ok": ok, "checks": checks, "warnings": warnings}
	if ip := s.clientIP(r); ip == "127.0.0.1" || ip == "::1" {
		out["metrics"] = struct {
			health
			YT any `json:"youtube_direct"`
		}{h, yt}
		out["version"] = s.probers.version.Load()
	}
	code := 200
	if !ok {
		code = 503
	}
	writeJSON(w, code, out)
}
