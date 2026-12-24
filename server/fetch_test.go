package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var videoData = func() []byte {
	b := make([]byte, 11*chunkSmall+12345)
	rand.New(rand.NewSource(1)).Read(b)
	return b
}()

// videoServer — видеосервер YouTube понарошку. rule решает судьбу запроса:
// true — ответ уже дан.
type videoServer struct {
	*httptest.Server
	requests atomic.Int64
	mu       sync.Mutex
	starts   []int64
}

func newVideoServer(t *testing.T, rule func(w http.ResponseWriter, r *http.Request, n, from int64) bool) *videoServer {
	t.Helper()
	v := &videoServer{}
	v.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		a, b, _ := strings.Cut(strings.TrimPrefix(r.Header.Get("Range"), "bytes="), "-")
		from, _ := strconv.ParseInt(a, 10, 64)
		to, _ := strconv.ParseInt(b, 10, 64)
		v.mu.Lock()
		v.starts = append(v.starts, from)
		v.mu.Unlock()
		if rule != nil && rule(w, r, v.requests.Add(1), from) {
			return
		}
		w.Header().Set("Content-Length", strconv.FormatInt(to-from+1, 10))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(videoData[from : to+1])
	}))
	t.Cleanup(func() { v.CloseClientConnections(); v.Close() })
	return v
}

func testFetcher(t *testing.T, links map[string]string) (*fetcher, *atomic.Int64) {
	t.Helper()
	asked := new(atomic.Int64)
	f := newFetcher(testConfig(t), func(context.Context, string) (map[string]string, error) {
		asked.Add(1)
		if links == nil {
			return nil, errors.New("нет")
		}
		return links, nil
	})
	f.allowed = func(string) bool { return true }
	return f, asked
}

func spec(id, link string) trackSpec {
	return trackSpec{Format: id, URL: link, Size: int64(len(videoData))}
}

// fetchAll качает дорожки и сверяет каждый файл с исходником.
func fetchAll(t *testing.T, ctx context.Context, f *fetcher, specs ...trackSpec) []error {
	t.Helper()
	job := f.newJob("https://www.youtube.com/watch?v=x")
	errs := make([]error, len(specs))
	var wg sync.WaitGroup
	var names []string
	for _, s := range specs {
		file, err := os.Create(filepath.Join(t.TempDir(), "f"))
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		if _, err := job.add(s, file, false); err != nil {
			t.Fatal(err)
		}
		names = append(names, file.Name())
	}
	for i := range specs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if errs[i] = job.tracks[i].run(ctx); errs[i] != nil {
				return
			}
			got, err := os.ReadFile(names[i])
			if err != nil || !bytes.Equal(got, videoData) {
				errs[i] = fmt.Errorf("файл собран неверно: %v", err)
			}
		}()
	}
	wg.Wait()
	return errs
}

func noErrors(t *testing.T, errs []error) {
	t.Helper()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("дорожка %d: %v", i, err)
		}
	}
}

func ctx10(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestFetchSurvivesBrokenResponses(t *testing.T) {
	v := newVideoServer(t, func(w http.ResponseWriter, _ *http.Request, n, from int64) bool {
		if n%4 != 0 {
			return false
		}
		w.Header().Set("Content-Length", strconv.Itoa(chunkSmall))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(videoData[from : from+1000]) // обрыв посреди куска
		return true
	})
	f, _ := testFetcher(t, nil)
	noErrors(t, fetchAll(t, ctx10(t), f, spec("v", v.URL+"/v"), spec("a", v.URL+"/a")))
}

func TestFetchHealthyMakesNoExtraExtraction(t *testing.T) {
	v := newVideoServer(t, nil)
	f, asked := testFetcher(t, nil)
	noErrors(t, fetchAll(t, ctx10(t), f, spec("v", v.URL)))
	if asked.Load() != 0 {
		t.Errorf("лишних разборов: %d", asked.Load())
	}
}

// Негодный разбор: начало отдают, остальное — 403. Новые ссылки нужны сразу и
// один раз на обе дорожки, хотя видеосервер тот же.
func TestFetchReplacesBadExtraction(t *testing.T) {
	v := newVideoServer(t, func(w http.ResponseWriter, r *http.Request, _, from int64) bool {
		if r.URL.Query().Get("ei") == "bad" && from > 0 {
			w.WriteHeader(http.StatusForbidden)
			return true
		}
		return false
	})
	size := int64(len(videoData))
	f, asked := testFetcher(t, map[string]string{
		linkKey("v", size): v.URL + "/v?ei=good", linkKey("a", size): v.URL + "/a?ei=good"})
	start := time.Now()
	noErrors(t, fetchAll(t, ctx10(t), f, spec("v", v.URL+"/v?ei=bad"), spec("a", v.URL+"/a?ei=bad")))
	if asked.Load() != 1 {
		t.Errorf("разборов %d, нужен один", asked.Load())
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("замена ссылок заняла %v", d)
	}
	if !f.isDead("https://other.example/x?ei=bad") || f.isDead(v.URL+"/v?ei=good") {
		t.Error("негодность — свойство разбора, а не сервера")
	}
	// Следующая задача с тем же негодным разбором не тратит на него запросы.
	before := v.requests.Load()
	noErrors(t, fetchAll(t, ctx10(t), f, spec("v", v.URL+"/v?ei=bad")))
	v.mu.Lock()
	n := v.requests.Load() - before
	v.mu.Unlock()
	if n > 30 {
		t.Errorf("запросов %d", n)
	}
}

func TestFetchGivesUpWhenNoGoodLinks(t *testing.T) {
	v := newVideoServer(t, func(w http.ResponseWriter, _ *http.Request, _, _ int64) bool {
		w.WriteHeader(http.StatusForbidden)
		return true
	})
	f, asked := testFetcher(t, nil)
	errs := fetchAll(t, ctx10(t), f, spec("v", v.URL))
	if !errors.Is(errs[0], errLinksDead) {
		t.Fatalf("ошибка: %v", errs[0])
	}
	if asked.Load() != maxRefresh || v.requests.Load() > 100 {
		t.Errorf("разборов %d, запросов %d", asked.Load(), v.requests.Load())
	}
}

// Сервер молчит — новый разбор даёт другой, и загрузка идёт с него.
func TestFetchMovesToAnotherServer(t *testing.T) {
	good := newVideoServer(t, nil)
	bad := newVideoServer(t, func(w http.ResponseWriter, _ *http.Request, _, _ int64) bool {
		w.WriteHeader(http.StatusBadGateway)
		return true
	})
	f, _ := testFetcher(t, map[string]string{linkKey("v", int64(len(videoData))): good.URL})
	noErrors(t, fetchAll(t, ctx10(t), f, spec("v", bad.URL)))
	if f.score(urlHost(bad.URL)) >= f.score(urlHost(good.URL)) {
		t.Error("плохой сервер не опустился в выборе")
	}
}

func TestFetchTailIsDuplicated(t *testing.T) {
	var stuck atomic.Int64
	v := newVideoServer(t, func(_ http.ResponseWriter, r *http.Request, _, from int64) bool {
		// Первый запрос куска 5 повисает: его должен добить второй.
		if from == 5*chunkSmall && stuck.Add(1) == 1 {
			<-r.Context().Done()
			return true
		}
		return false
	})
	f, _ := testFetcher(t, nil)
	start := time.Now()
	noErrors(t, fetchAll(t, ctx10(t), f, spec("v", v.URL)))
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("хвост ждали %v", d)
	}
}

func TestFetchStopsOnCancel(t *testing.T) {
	v := newVideoServer(t, func(_ http.ResponseWriter, r *http.Request, _, _ int64) bool {
		<-r.Context().Done()
		return true
	})
	f, _ := testFetcher(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(200*time.Millisecond, cancel)
	start := time.Now()
	if errs := fetchAll(t, ctx, f, spec("v", v.URL)); !errors.Is(errs[0], context.Canceled) {
		t.Errorf("ошибка: %v", errs[0])
	}
	if time.Since(start) > 3*time.Second {
		t.Error("отмена не сразу")
	}
}

func TestFetchOnlyFromVideoServers(t *testing.T) {
	for link, want := range map[string]bool{
		"https://rr1---sn-x.googlevideo.com/v":     true,
		"http://rr1---sn-x.googlevideo.com/v":      false,
		"https://googlevideo.com.evil.example/v":   false,
		"https://evil.example/.googlevideo.com":    false,
		"https://x@evil.example/#.googlevideo.com": false,
		"https://evil.example\\.googlevideo.com/v": false,
	} {
		if isVideoServer(link) != want {
			t.Errorf("%s: %v", link, !want)
		}
	}
}

func openSection(t *testing.T, f *fetcher, link string, clip int64) (*sections, *section, string) {
	t.Helper()
	s := &sections{}
	sec, urls, err := s.open(context.Background(), f, "https://www.youtube.com/watch?v=x", []trackSpec{spec("v", link)}, []int64{clip})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.remove(sec) })
	return s, sec, urls[0]
}

func getRange(link, rng string) (int, []byte, error) {
	req, _ := http.NewRequest("GET", link, nil)
	if rng != "" {
		req.Header.Set("Range", rng)
	}
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer r.Body.Close()
	b, err := io.ReadAll(r.Body)
	return r.StatusCode, b, err
}

func TestSectionFetchesOnlyWhatIsRead(t *testing.T) {
	v := newVideoServer(t, nil)
	f, _ := testFetcher(t, nil)
	_, sec, link := openSection(t, f, v.URL, 0)
	from := 7*chunkSmall + 777
	code, got, err := getRange(link, fmt.Sprintf("bytes=%d-%d", from, from+5000))
	if err != nil || code != 206 || !bytes.Equal(got, videoData[from:from+5001]) {
		t.Fatalf("%d, %d байт, %v", code, len(got), err)
	}
	if sec.served.Load() != 5001 {
		t.Errorf("отдано %d", sec.served.Load())
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	for _, s := range v.starts {
		if s != 7*chunkSmall {
			t.Errorf("скачан лишний кусок с %d", s)
		}
	}
}

func TestSectionReadsWholeFileThroughBadLinks(t *testing.T) {
	v := newVideoServer(t, func(w http.ResponseWriter, r *http.Request, _, from int64) bool {
		if r.URL.Query().Get("ei") == "bad" && from > 0 {
			w.WriteHeader(http.StatusForbidden)
			return true
		}
		return false
	})
	f, _ := testFetcher(t, map[string]string{linkKey("v", int64(len(videoData))): v.URL + "?ei=good"})
	_, _, link := openSection(t, f, v.URL+"?ei=bad", 0)
	if _, got, err := getRange(link, ""); err != nil || !bytes.Equal(got, videoData) {
		t.Fatalf("%d байт, %v", len(got), err)
	}
}

func TestSectionBreaksResponseWhenSourceDies(t *testing.T) {
	v := newVideoServer(t, func(w http.ResponseWriter, _ *http.Request, _, _ int64) bool {
		w.WriteHeader(http.StatusForbidden)
		return true
	})
	f, _ := testFetcher(t, nil)
	_, _, link := openSection(t, f, v.URL, 0)
	done := make(chan error, 1)
	go func() { _, _, err := getRange(link, ""); done <- err }()
	select {
	case err := <-done:
		if err == nil {
			t.Error("ffmpeg не узнал бы об обрыве")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("ответ завис")
	}
}

func TestSectionRejectsForeignPaths(t *testing.T) {
	v := newVideoServer(t, nil)
	f, _ := testFetcher(t, nil)
	s, sec, link := openSection(t, f, v.URL, 0)
	base := "http://" + s.addr
	for _, p := range []string{"/", "/x/0", "/" + sec.id, "/" + sec.id + "/1", "/" + sec.id + "/-1", "/" + sec.id + "/a"} {
		if code, _, _ := getRange(base+p, ""); code != 404 {
			t.Errorf("%s: %d", p, code)
		}
	}
	s.remove(sec)
	if code, _, _ := getRange(link, ""); code != 404 {
		t.Errorf("закрытый отрезок отвечает: %d", code)
	}
}

// Второе соединение взяло кусок, а первое его уже закончило: запрос не нужен,
// и учёт куска не ломается.
func TestFetchLateDuplicateIsHarmless(t *testing.T) {
	v := newVideoServer(t, nil)
	f, _ := testFetcher(t, nil)
	file, err := os.Create(filepath.Join(t.TempDir(), "f"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	tr, err := f.newJob("").add(spec("v", v.URL), file, false)
	if err != nil {
		t.Fatal(err)
	}
	w := tr.next(context.Background())
	tr.mu.Lock()
	w.p.attempts++ // второе соединение взяло тот же кусок
	tr.mu.Unlock()
	if err := tr.get(context.Background(), w); err != nil {
		t.Fatal(err)
	}
	if err := tr.get(context.Background(), w); err != nil {
		t.Errorf("опоздавшее соединение: %v", err)
	}
	if tr.doneN != 1 || len(tr.inflight) != 0 || len(tr.retry) != 0 || v.requests.Load() > 1 {
		t.Errorf("учёт: готово %d, в работе %d, повторить %d", tr.doneN, len(tr.inflight), len(tr.retry))
	}
}

func TestFetchPanicStaysInsideTheTrack(t *testing.T) {
	v := newVideoServer(t, nil)
	f, _ := testFetcher(t, nil)
	job := f.newJob("")
	tr, err := job.add(spec("v", v.URL), nil, false) // без файла запись упадёт
	if err != nil {
		t.Fatal(err)
	}
	tr.inflight = nil // а учёт — тем более
	if err := tr.run(ctx10(t)); err == nil {
		t.Error("сбой не замечен")
	}
}
