package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// fakeRunner — исполнитель без сети: поведение задаёт адрес ролика.
const fakeRunner = `
import json, os, signal, sys, time
spec = json.loads(sys.stdin.readline())
d, tid, url = os.environ["YTG_DOWNLOAD_DIR"], spec["id"], spec["url"]
def say(**e): print(json.dumps(e), flush=True)
def save(ext="mp4", data=b"x" * 1000):
    with open(os.path.join(d, tid + "." + ext), "wb") as f: f.write(data)
say(ev="status", status="preparing")
if "live" in url:
    def term(*a):
        say(ev="done", status="finished", filename=tid + ".ts"); os._exit(0)
    save("ts"); signal.signal(signal.SIGTERM, term)
say(ev="status", status="downloading")
say(ev="progress", percent=50.0, speed=1000.0, eta=3, total=1000)
if "tracks" in url:
    ask = dict(ev="fetch", batch=1, page=url, max_bytes=int(os.environ.get("YTG_TEST_MAX", "0")),
               tracks=[dict(format_id=i, url=os.environ["YTG_TEST_VIDEO"] + "/" + i, size=int(os.environ["YTG_TEST_SIZE"]), headers={}) for i in "va"])
    say(**ask)
    got = [json.loads(sys.stdin.readline()) for _ in "va"]
    if not all(g["ok"] for g in got):
        say(ev="done", status="error", error="отказ " + got[0].get("fatal", "")); sys.exit()
    parts = [open(os.path.join(d, g["path"]), "rb").read() for g in got]
    save(data=parts[0]); say(ev="done", status="finished", filename=tid + ".mp4", metrics={"engine": "ytdlp"}); sys.exit()
if "slow" in url or "live" in url:
    save("mp4.part"); time.sleep(60)
if "crash" in url: os._exit(3)
if "fail" in url:
    save("mp4.part"); say(ev="done", status="error", error="Видео недоступно"); sys.exit()
if "real" in url:
    import shutil; shutil.copy(os.environ["YTG_TEST_MEDIA"], os.path.join(d, tid + ".mkv"))
    say(ev="done", status="finished", filename=tid + ".mkv", metrics={"engine": "ytdlp"}); sys.exit()
save()
say(ev="status", status="processing")
say(ev="done", status="finished", filename=tid + ".mp4", metrics={"engine": "ytdlp"},
    spec=spec)
`

const fakeEngine = `
import json, sys
print(json.dumps({"hello": True, "version": "test"}), flush=True)
for line in sys.stdin:
    q = json.loads(line); u = q["url"]
    if "die" in u: sys.exit(1)
    if "too_long" in u:
        r = {"ok": False, "kind": "value", "error": "too_long"}
    else:
        r = {"ok": True, "result": {"title": "Т", "webpage_url": u, "duration": 100, "via_egress": False},
             "info": {"id": "x"}, "video_size": 777, "portrait": False, "multi": None}
    print(json.dumps({"id": q["id"], **r}), flush=True)
`

func startServer(t *testing.T, c *Config) *server {
	t.Helper()
	c.BaseDir = t.TempDir()
	py, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("нужен python3")
	}
	c.Python = py
	for name, code := range map[string]string{"jobrunner.py": fakeRunner, "engine.py": fakeEngine} {
		if err := os.WriteFile(filepath.Join(c.BaseDir, name), []byte(code), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	c.RateMaxInfo, c.RateMaxDownload = 1000, 1000
	old := lookupHost
	lookupHost = func(_ context.Context, h string) ([]netip.Addr, error) {
		if strings.HasPrefix(h, "inner") {
			return []netip.Addr{netip.MustParseAddr("93.184.216.34"), netip.MustParseAddr("10.0.0.1")}, nil
		}
		return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
	}
	t.Cleanup(func() { lookupHost = old })
	s := newServer(c)
	s.reach.probe = func() bool { return true }
	s.m.restore()
	s.m.start()
	t.Cleanup(func() {
		s.probers.close()
		s.m.jobs.close()
	})
	return s
}

func call(t *testing.T, s *server, method, path, payload string, hdr ...string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(payload))
	r.Header.Set("Content-Type", "application/json")
	for i := 0; i+1 < len(hdr); i += 2 {
		r.Header.Set(hdr[i], hdr[i+1])
	}
	w := httptest.NewRecorder()
	s.handler().ServeHTTP(w, r)
	return w
}

func decode[T any](t *testing.T, w *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(w.Body.Bytes(), &v); err != nil {
		t.Fatalf("%v: %s", err, w.Body)
	}
	return v
}

func start(t *testing.T, s *server, payload string) publicTask {
	t.Helper()
	w := call(t, s, "POST", "/api/downloads", payload)
	if w.Code != 201 {
		t.Fatalf("загрузка: %d %s", w.Code, w.Body)
	}
	return decode[publicTask](t, w)
}

func waitFor(t *testing.T, s *server, id string, statuses ...string) publicTask {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		p, ch, ok := s.m.view(id)
		if !ok {
			t.Fatal("задача пропала")
		}
		for _, st := range statuses {
			if p.Status == st {
				return p
			}
		}
		select {
		case <-ch:
		case <-time.After(time.Until(deadline)):
			t.Fatalf("не дождались %v, сейчас %s", statuses, p.Status)
		}
	}
}

func files(t *testing.T, s *server) []string {
	t.Helper()
	var out []string
	for _, f := range s.m.listFiles() {
		out = append(out, f.name)
	}
	return out
}

func TestDownloadAndServe(t *testing.T) {
	s := startServer(t, testConfig(t))
	p := start(t, s, `{"url":"https://youtu.be/aqz-KE-bpKQ?si=SECRET","title":"Мой: ролик","height":"720"}`)
	if p.Label != "720p · Все кодеки" {
		t.Errorf("подпись %q", p.Label)
	}
	done := waitFor(t, s, p.ID, "finished", "error")
	if done.Status != "finished" || done.Filename == nil || *done.Filename != "Мой ролик.mp4" {
		t.Fatalf("итог %+v", done)
	}
	w := call(t, s, "GET", "/api/tasks/"+p.ID+"/file", "")
	if w.Code != 200 || w.Body.Len() != 1000 {
		t.Fatalf("файл: %d, %d байт", w.Code, w.Body.Len())
	}
	if cd := w.Header().Get("Content-Disposition"); !strings.Contains(cd, "filename*=UTF-8''%D0%9C") {
		t.Errorf("имя файла: %s", cd)
	}
	w = call(t, s, "GET", "/api/tasks/"+p.ID+"/file", "", "Range", "bytes=10-19")
	if w.Code != 206 || w.Body.Len() != 10 {
		t.Errorf("докачка: %d, %d байт", w.Code, w.Body.Len())
	}
	sum := s.stats.summary()["all"].(map[string]any)
	if sum["files_served"] != int64(1) || sum["bytes_served"] != int64(1000) || sum["downloads_done"] != int64(1) {
		t.Errorf("счётчики: %v", sum)
	}
	// В публичную ленту — только приведённая ссылка.
	feed := s.stats.feed(false, "")
	if len(feed) != 1 || feed[0].URL != "https://www.youtube.com/watch?v=aqz-KE-bpKQ" {
		t.Errorf("лента: %+v", feed)
	}
	if ts := s.stats.eventsFor(feed[0].URL); len(ts) != 1 || !strings.HasSuffix(ts[0], ":00+00:00") {
		t.Errorf("время события не огрублено: %v", ts)
	}
}

func TestErrorsAreShownAndCleaned(t *testing.T) {
	s := startServer(t, testConfig(t))
	p := start(t, s, `{"url":"https://example.com/fail"}`)
	if e := waitFor(t, s, p.ID, "error"); e.Error == nil || *e.Error != "Видео недоступно" {
		t.Errorf("ошибка: %+v", e)
	}
	p = start(t, s, `{"url":"https://example.com/crash"}`)
	if e := waitFor(t, s, p.ID, "error"); e.Error == nil || !strings.Contains(*e.Error, "Внутренняя ошибка") {
		t.Errorf("падение исполнителя: %+v", e)
	}
	if f := files(t, s); len(f) != 0 {
		t.Errorf("мусор: %v", f)
	}
}

func TestCancel(t *testing.T) {
	s := startServer(t, testConfig(t))
	p := start(t, s, `{"url":"https://example.com/slow"}`)
	waitFor(t, s, p.ID, "downloading")
	if w := call(t, s, "POST", "/api/tasks/"+p.ID+"/cancel", ""); w.Code != 200 {
		t.Fatalf("отмена: %d", w.Code)
	}
	if v, _, _ := s.m.view(p.ID); v.Status != "cancelled" {
		t.Errorf("отмена видна не сразу: %s", v.Status)
	}
	for end := time.Now().Add(10 * time.Second); len(files(t, s)) > 0; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("файлы отменённой задачи остались: %v", files(t, s))
		}
	}
	if w := call(t, s, "POST", "/api/tasks/"+p.ID+"/cancel", ""); w.Code != 409 {
		t.Errorf("повторная отмена: %d", w.Code)
	}
	if w := call(t, s, "POST", "/api/tasks/nope/cancel", ""); w.Code != 404 {
		t.Errorf("отмена неизвестной: %d", w.Code)
	}
}

func TestStoppingLiveKeepsRecording(t *testing.T) {
	s := startServer(t, testConfig(t))
	p := start(t, s, `{"url":"https://example.com/live","is_live":true}`)
	waitFor(t, s, p.ID, "downloading")
	call(t, s, "POST", "/api/tasks/"+p.ID+"/cancel", "")
	if e := waitFor(t, s, p.ID, "finished", "cancelled", "error"); e.Status != "finished" {
		t.Errorf("запись эфира потеряна: %+v", e)
	}
}

func TestStallIsReported(t *testing.T) {
	c := testConfig(t)
	c.StallSec = 1
	s := startServer(t, c)
	p := start(t, s, `{"url":"https://example.com/slow"}`)
	if e := waitFor(t, s, p.ID, "error"); e.Error == nil || !strings.Contains(*e.Error, "перестал отдавать") {
		t.Errorf("зависание: %+v", e)
	}
}

func TestQueueIsBounded(t *testing.T) {
	c := testConfig(t)
	c.MaxConcurrent, c.QueueMax = 1, 1
	s := startServer(t, c)
	first := start(t, s, `{"url":"https://example.com/slow"}`)
	waitFor(t, s, first.ID, "downloading")
	second := start(t, s, `{"url":"https://example.com/slow2"}`)
	if w := call(t, s, "POST", "/api/downloads", `{"url":"https://example.com/3"}`); w.Code != 503 {
		t.Errorf("переполнение: %d", w.Code)
	}
	// Отмена ждущей задачи сразу освобождает место.
	call(t, s, "POST", "/api/tasks/"+second.ID+"/cancel", "")
	start(t, s, `{"url":"https://example.com/4"}`)
	call(t, s, "POST", "/api/tasks/"+first.ID+"/cancel", "")
}

// Перезапуск: готовый файл остаётся, прерванная и ждущая загрузки начинаются
// заново под теми же id, список на диске живёт только между запусками.
func TestRestartKeepsTasks(t *testing.T) {
	c := testConfig(t)
	c.MaxConcurrent = 1
	s := startServer(t, c)
	ready := start(t, s, `{"url":"https://example.com/ok"}`)
	waitFor(t, s, ready.ID, "finished")
	slow := start(t, s, `{"url":"https://example.com/slow"}`)
	waitFor(t, s, slow.ID, "downloading")
	queued := start(t, s, `{"url":"https://example.com/ok2","height":"480"}`)
	s.m.shutdown()
	st, err := os.Stat(s.m.statePath())
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("список задач: %v %v", st, err)
	}
	if err := os.WriteFile(filepath.Join(c.DownloadDir, "orphan.mp4"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}

	s2 := startServer(t, c)
	if _, err := os.Stat(s2.m.statePath()); err == nil {
		t.Error("список задач остался на диске")
	}
	if w := call(t, s2, "GET", "/api/tasks/"+ready.ID+"/file", ""); w.Code != 200 || w.Body.Len() != 1000 {
		t.Errorf("готовый файл потерян: %d", w.Code)
	}
	waitFor(t, s2, slow.ID, "downloading")
	call(t, s2, "POST", "/api/tasks/"+slow.ID+"/cancel", "")
	waitFor(t, s2, queued.ID, "finished")
	for _, f := range files(t, s2) {
		if f == "orphan.mp4" {
			t.Error("ничей файл не подметён")
		}
	}
}

func TestProgressStream(t *testing.T) {
	s := startServer(t, testConfig(t))
	hs := httptest.NewServer(s.handler())
	defer hs.Close()
	p := start(t, s, `{"url":"https://example.com/ok"}`)
	r, err := http.Get(hs.URL + "/api/tasks/" + p.ID + "/progress")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	if r.Header.Get("Content-Type") != "text/event-stream" || r.Header.Get("X-Accel-Buffering") != "no" {
		t.Errorf("заголовки: %v", r.Header)
	}
	raw, err := io.ReadAll(r.Body) // поток обязан закрыться сам
	if err != nil {
		t.Fatal(err)
	}
	events := strings.Split(strings.TrimSpace(string(raw)), "\n\n")
	if last := events[len(events)-1]; !strings.Contains(last, `"status":"finished"`) {
		t.Errorf("последнее событие: %s", last)
	}
	if w := call(t, s, "GET", "/api/tasks/nope/progress", ""); w.Code != 404 {
		t.Errorf("неизвестная задача: %d", w.Code)
	}
}

func TestInfo(t *testing.T) {
	s := startServer(t, testConfig(t))
	w := call(t, s, "POST", "/api/info", `{"url":"https://example.com/v"}`)
	if w.Code != 200 || decode[map[string]any](t, w)["title"] != "Т" {
		t.Fatalf("разбор: %d %s", w.Code, w.Body)
	}
	// Разбор достаётся загрузке: и сам ролик, и размер для ленты.
	if hit := s.cache.get("https://example.com/v", false); hit == nil || hit.Duration != 100 || len(hit.Info) == 0 {
		t.Errorf("кэш: %+v", hit)
	}
	for payload, want := range map[string]string{
		`{"url":"https://example.com/too_long"}`: "Слишком длинное видео (лимит 4 ч)",
		`{"url":"https://inner.example.com/x"}`:  "Этот адрес недоступен",
		`{"url":"ftp://example.com/x"}`:          "Нужна ссылка http:// или https://",
		`{"url":""}`:                             "Пустая или слишком длинная ссылка",
		`[1]`:                                    "Пустая или слишком длинная ссылка",
	} {
		w := call(t, s, "POST", "/api/info", payload)
		if got := decode[map[string]string](t, w)["error"]; w.Code != 400 || got != want {
			t.Errorf("%s: %d %q", payload, w.Code, got)
		}
	}
	// Разборщик умер на чужой ссылке — следующий запрос его поднимает.
	if w := call(t, s, "POST", "/api/info", `{"url":"https://example.com/die"}`); w.Code != 502 {
		t.Errorf("смерть разборщика: %d", w.Code)
	}
	if w := call(t, s, "POST", "/api/info", `{"url":"https://example.com/v2"}`); w.Code != 200 {
		t.Errorf("разборщик не поднялся: %d %s", w.Code, w.Body)
	}
}

func TestRateLimitUsesLastForwardedAddress(t *testing.T) {
	s := startServer(t, testConfig(t))
	s.c.RateMaxInfo = 2
	post := func(xff string) int {
		return call(t, s, "POST", "/api/info", `{"url":""}`, "X-Forwarded-For", xff).Code
	}
	// Первый адрес присылает сам клиент — им лимит не обойти.
	if a, b, c := post("1.1.1.1, 9.9.9.9"), post("2.2.2.2, 9.9.9.9"), post("3.3.3.3, 9.9.9.9"); a != 400 || b != 400 || c != 429 {
		t.Errorf("лимит: %d %d %d", a, b, c)
	}
	if c := post("8.8.8.8"); c != 400 {
		t.Errorf("чужой адрес под лимитом: %d", c)
	}
}

func TestReadyzHidesNumbersFromPublic(t *testing.T) {
	s := startServer(t, testConfig(t))
	pub := decode[map[string]any](t, call(t, s, "GET", "/readyz", "", "X-Forwarded-For", "203.0.113.7"))
	if pub["metrics"] != nil || pub["version"] != nil || pub["checks"] == nil {
		t.Errorf("наружу: %v", pub)
	}
	loc := decode[map[string]any](t, call(t, s, "GET", "/readyz", "", "X-Forwarded-For", "127.0.0.1"))
	if loc["metrics"] == nil {
		t.Errorf("локально: %v", loc)
	}
}

func TestPagesRender(t *testing.T) {
	s := startServer(t, testConfig(t))
	s.stats.recordDownload("https://example.com/</script><script>alert(1)</script>", nil)
	for _, p := range []string{"/", "/stats"} {
		w := call(t, s, "GET", p, "")
		text := w.Body.String()
		if w.Code != 200 || strings.Contains(text, "{{") || strings.Contains(text, "{%") {
			t.Errorf("%s: %d, остались подстановки", p, w.Code)
		}
		if !strings.Contains(text, "https://git3.zapret.moe/"+sourcePath) {
			t.Errorf("%s: нет ссылки на исходный код", p)
		}
		if strings.Contains(text, "<script>alert(1)") {
			t.Errorf("%s: ссылка из ленты вышла из строки", p)
		}
	}
	if w := call(t, s, "GET", "/static/style.css", ""); w.Code != 200 || !strings.Contains(w.Header().Get("Content-Type"), "css") {
		t.Errorf("стили: %d", w.Code)
	}
	if w := call(t, s, "GET", "/static/", ""); w.Code != 404 {
		t.Errorf("список каталога открыт: %d", w.Code)
	}
}

func TestFeedPaging(t *testing.T) {
	c := testConfig(t)
	c.FeedPageSize = 2
	s := startServer(t, c)
	for _, u := range []string{"a", "b", "c", "c", "d", "e"} {
		s.stats.recordDownload("https://example.com/"+u, nil)
	}
	for _, order := range []string{"recent", "popular"} {
		seen, cursor := map[string]int{}, ""
		for range 5 {
			page := decode[struct {
				Items []feedItem `json:"items"`
				Next  *string    `json:"next_cursor"`
			}](t, call(t, s, "GET", "/api/feed?order="+order+"&cursor="+cursor, ""))
			for _, i := range page.Items {
				seen[i.URL]++
			}
			if page.Next == nil {
				break
			}
			cursor = *page.Next
		}
		if len(seen) != 5 {
			t.Errorf("%s: %v", order, seen)
		}
		for u, n := range seen {
			if n != 1 {
				t.Errorf("%s: %s показан %d раз", order, u, n)
			}
		}
	}
}

func TestQuotaEvictsServedFirst(t *testing.T) {
	c := testConfig(t)
	c.DiskQuotaMB, c.EvictMinAgeSec = 3, 0
	s := startServer(t, c)
	add := func(id string, served float64, age time.Duration) {
		name := id + ".mp4"
		p := filepath.Join(c.DownloadDir, name)
		if err := os.WriteFile(p, make([]byte, 1<<20), 0o600); err != nil {
			t.Fatal(err)
		}
		at := time.Now().Add(-age)
		_ = os.Chtimes(p, at, at)
		task := newTask(taskSpec{ID: id, CreatedAt: now()})
		task.Status, task.Filename, task.ServedAt = "finished", name, served
		s.m.mu.Lock()
		s.m.tasks[id] = task
		s.m.mu.Unlock()
	}
	add("old", 0, time.Hour)
	add("served", now()-60, time.Minute)
	add("fresh", 0, time.Minute)
	if s.m.quotaExceeded() {
		t.Error("квота должна освободиться")
	}
	got := strings.Join(files(t, s), " ")
	if got != "fresh.mp4 old.mp4" && got != "fresh.mp4" {
		t.Errorf("осталось: %s", got)
	}
	if v, _, _ := s.m.view("served"); v.Status != "served" {
		t.Errorf("забранный файл не закрыт: %s", v.Status)
	}
}

func TestTVTranscode(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("нужен ffmpeg")
	}
	media := filepath.Join(t.TempDir(), "in.mkv")
	if out, err := exec.Command("ffmpeg", "-v", "error", "-f", "lavfi", "-i", "testsrc=size=1920x1080:rate=25:duration=3",
		"-f", "lavfi", "-i", "sine=frequency=440:sample_rate=44100:duration=3", "-c:v", "libx264", "-c:a", "aac", media).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	t.Setenv("YTG_TEST_MEDIA", media)
	c := testConfig(t)
	// На машине с видеоядром проверяется и оно.
	c.VAAPIDevice = os.Getenv("YTG_TEST_VAAPI")
	s := startServer(t, c)
	p := start(t, s, `{"url":"https://example.com/real","tv":true,"height":"1080"}`)
	if p.Label != "720p · Все кодеки · для ТВ" {
		t.Errorf("подпись %q", p.Label)
	}
	if e := waitFor(t, s, p.ID, "finished", "error"); e.Status != "finished" {
		t.Fatalf("итог %+v", e)
	}
	names := files(t, s)
	if len(names) != 1 || !strings.HasSuffix(names[0], ".tv.mkv") {
		t.Fatalf("файлы: %v", names)
	}
	out, err := exec.Command("ffprobe", "-v", "error", "-show_entries", "stream=codec_name,profile,height,sample_rate",
		"-of", "compact", filepath.Join(c.DownloadDir, names[0])).Output()
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"codec_name=h264", "profile=High", "height=720", "codec_name=aac", "sample_rate=48000"} {
		if !strings.Contains(string(out), want) {
			t.Errorf("нет %s в %s", want, out)
		}
	}
}

func TestTVFallsBackToCPU(t *testing.T) {
	gpu := strings.Join(tvArgs("in", "out", "/dev/dri/renderD128", 1500, 3000), " ")
	cpu := strings.Join(tvArgs("in", "out", "", 1500, 3000), " ")
	for _, want := range []string{"h264_vaapi", "-profile:v high", "-maxrate 3000k", "-b:v 1500k", "-ar 48000"} {
		if !strings.Contains(gpu, want) {
			t.Errorf("видеоядро: нет %q", want)
		}
	}
	if !strings.Contains(cpu, "libx264") || strings.Contains(cpu, "vaapi") {
		t.Errorf("процессор: %s", cpu)
	}
	c := testConfig(t)
	c.MaxFilesizeMB = 2048
	for _, d := range []float64{300, 3600, 4 * 3600, 20 * 3600} {
		k := c.tvLimitKbps(d)
		if mb := float64(k+tvAudioKbps) * d / 8192; mb > 2048 && k != tvMinKbps {
			t.Errorf("%.0f с: %d кбит/с — %.0f МБ", d, k, mb)
		}
	}
}

// Срок зависшей задачи: обычная снимается с ошибкой, а долгий эфир
// останавливается с сохранением записи.
func TestStuckTasks(t *testing.T) {
	s := startServer(t, testConfig(t))
	live := start(t, s, `{"url":"https://example.com/live","is_live":true}`)
	slow := start(t, s, `{"url":"https://example.com/slow"}`)
	waitFor(t, s, live.ID, "downloading")
	waitFor(t, s, slow.ID, "downloading")
	s.m.janitorPass(time.Now().Add(time.Duration(s.c.StuckTaskSec+60) * time.Second))
	if e := waitFor(t, s, live.ID, "finished", "error"); e.Status != "finished" {
		t.Errorf("запись долгого эфира потеряна: %+v", e)
	}
	if e := waitFor(t, s, slow.ID, "finished", "error"); e.Status != "error" {
		t.Errorf("зависшая задача: %+v", e)
	}
}

// Вся цепочка: исполнитель просит дорожки, сервер их качает, ведёт прогресс и
// считает соединения; невзятые дорожки после задачи не остаются.
func TestServerFetchesTracksForRunner(t *testing.T) {
	v := newVideoServer(t, nil)
	t.Setenv("YTG_TEST_VIDEO", v.URL)
	t.Setenv("YTG_TEST_SIZE", itoa(len(videoData)))
	s := startServer(t, testConfig(t))
	s.m.fetch.allowed = func(string) bool { return true }
	p := start(t, s, `{"url":"https://example.com/tracks"}`)
	if e := waitFor(t, s, p.ID, "finished", "error"); e.Status != "finished" || *e.Filesize != int64(len(videoData)) {
		t.Fatalf("итог %+v", e)
	}
	if f := files(t, s); len(f) != 1 || f[0] != p.ID+".mp4" {
		t.Errorf("файлы: %v", f)
	}
	done, _ := s.m.snapshot(p.ID)
	if done.metrics["engine"] != "go" || done.metrics["conn_ok"].(int64) < 24 {
		t.Errorf("метрики: %v", done.metrics)
	}
	// Не влезает — отказ до скачивания.
	t.Setenv("YTG_TEST_MAX", "1000")
	s2 := startServer(t, testConfig(t))
	s2.m.fetch.allowed = s.m.fetch.allowed
	before := v.requests.Load()
	p = start(t, s2, `{"url":"https://example.com/tracks"}`)
	if e := waitFor(t, s2, p.ID, "finished", "error"); e.Error == nil || *e.Error != "отказ size" {
		t.Errorf("предел размера: %+v", e)
	}
	if v.requests.Load() != before {
		t.Error("скачивали то, что не влезает")
	}
}

// Байты пошли и встали, а сервер только отказывает: сторож простоя обязан
// снять задачу, хотя загрузчик ещё пытается.
func TestStallDuringServerFetch(t *testing.T) {
	v := newVideoServer(t, func(w http.ResponseWriter, _ *http.Request, _, from int64) bool {
		if from < 3*chunkSmall {
			return false
		}
		w.WriteHeader(http.StatusTooManyRequests)
		return true
	})
	t.Setenv("YTG_TEST_VIDEO", v.URL)
	t.Setenv("YTG_TEST_SIZE", itoa(len(videoData)))
	c := testConfig(t)
	c.StallSec = 2
	s := startServer(t, c)
	s.m.fetch.allowed = func(string) bool { return true }
	p := start(t, s, `{"url":"https://example.com/tracks"}`)
	if e := waitFor(t, s, p.ID, "finished", "error"); e.Error == nil || !strings.Contains(*e.Error, "перестал отдавать") {
		t.Errorf("итог: %+v", e)
	}
	if f := files(t, s); len(f) != 0 {
		t.Errorf("мусор: %v", f)
	}
}
