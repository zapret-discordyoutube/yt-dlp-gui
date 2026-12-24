package main

import (
	"context"
	"log"
	"net"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Отрезок ролика без скачивания целого файла. yt-dlp режет отрезок одним
// ffmpeg: тот по индексу файла читает только голову и нужный кусок. Ссылки ему
// подменяются на локальный адрес, а байты по запросу качает fetcher — со всеми
// его соединениями и заменой негодных ссылок — в разреженный файл-подложку.
const (
	aheadBytes = 24 << 20 // упреждение: больше — впустую на конце отрезка
	clipSlack  = 1.3      // запас к оценке размера отрезка: битрейт неровный
)

type sections struct {
	mu   sync.Mutex
	addr string
	byID map[string]*section
}

type section struct {
	id     string
	job    *fetchJob
	clip   []int64 // сколько байт дорожки займёт отрезок; 0 — неизвестно
	served atomic.Int64
	ctx    context.Context
	cancel context.CancelFunc
	files  []*os.File
	wg     sync.WaitGroup
}

// share открывает уже идущую загрузку для чтения по локальным ссылкам: ffmpeg
// склеивает дорожки, пока они качаются, и ждёт только недостающих кусков.
func (s *sections) share(ctx context.Context, job *fetchJob) (*section, []string, error) {
	addr, err := s.listen()
	if err != nil {
		return nil, nil, err
	}
	sec := &section{id: newID(), job: job}
	sec.ctx, sec.cancel = context.WithCancel(ctx)
	var urls []string
	for i, t := range job.tracks {
		// Свой дескриптор: загрузчик закроет свой, как только докачает.
		f, err := os.Open(t.file.Name())
		if err != nil {
			sec.close()
			return nil, nil, err
		}
		sec.files = append(sec.files, f)
		urls = append(urls, "http://"+addr+"/"+sec.id+"/"+strconv.Itoa(i))
	}
	s.mu.Lock()
	s.byID[sec.id] = sec
	s.mu.Unlock()
	return sec, urls, nil
}

// listen — один локальный порт на все отрезки; открывается при первом.
func (s *sections) listen() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.addr != "" {
		return s.addr, nil
	}
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	s.addr, s.byID = ln.Addr().String(), map[string]*section{}
	go func() { _ = http.Serve(ln, s) }()
	return s.addr, nil
}

func (s *sections) open(ctx context.Context, f *fetcher, page string, tracks []trackSpec, clip []int64) (*section, []string, error) {
	addr, err := s.listen()
	if err != nil {
		return nil, nil, err
	}
	sec := &section{id: newID(), job: f.newJob(page), clip: clip}
	sec.ctx, sec.cancel = context.WithCancel(ctx)
	var urls []string
	for i, spec := range tracks {
		// Вне папки загрузок (квота считает полный размер файла) и сразу
		// удалён: живёт, пока открыт, и мусором не останется.
		file, err := os.CreateTemp("", "ytg-part-")
		if err == nil {
			_ = os.Remove(file.Name())
			sec.files = append(sec.files, file)
			err = file.Truncate(spec.Size)
		}
		if err == nil {
			_, err = sec.job.add(spec, file, true)
		}
		if err != nil {
			sec.close()
			return nil, nil, err
		}
		sec.job.tracks[i].want = map[int]int{}
		urls = append(urls, "http://"+addr+"/"+sec.id+"/"+strconv.Itoa(i))
	}
	for _, t := range sec.job.tracks {
		sec.wg.Add(1)
		go func() {
			defer sec.wg.Done()
			_ = t.run(sec.ctx)
		}()
	}
	s.mu.Lock()
	s.byID[sec.id] = sec
	s.mu.Unlock()
	return sec, urls, nil
}

func (s *sections) remove(sec *section) {
	s.mu.Lock()
	delete(s.byID, sec.id)
	s.mu.Unlock()
	sec.close()
}

// watch сообщает, сколько отдано ffmpeg: сам он молчит до конца отрезка.
func (sec *section) watch(report func(got int64, bps float64)) {
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	last, speed := int64(0), 0.0
	for {
		select {
		case <-sec.ctx.Done():
			return
		case <-tick.C:
		}
		got := sec.served.Load()
		speed = speed*0.7 + float64(got-last)*2*0.3
		if got != last || got == 0 { // без новых байт молчим: простой виден сторожу
			report(got, speed)
		}
		last = got
	}
}

func (sec *section) close() {
	sec.cancel()
	sec.wg.Wait()
	for _, f := range sec.files {
		f.Close()
	}
}

var rangeRe = regexp.MustCompile(`^bytes=(\d{1,18})-(\d{0,18})$`)

func (s *sections) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	id, num, _ := strings.Cut(strings.Trim(r.URL.Path, "/"), "/")
	n, err := strconv.Atoi(num)
	s.mu.Lock()
	sec := s.byID[id]
	s.mu.Unlock()
	if sec == nil || err != nil || n < 0 || n >= len(sec.job.tracks) {
		http.NotFound(w, r)
		return
	}
	t := sec.job.tracks[n]
	from, to := int64(0), t.spec.Size-1
	if m := rangeRe.FindStringSubmatch(r.Header.Get("Range")); m != nil {
		from, _ = strconv.ParseInt(m[1], 10, 64)
		if m[2] != "" {
			v, _ := strconv.ParseInt(m[2], 10, 64)
			to = min(to, v)
		}
	}
	h := w.Header()
	if from > to {
		h.Set("Content-Range", "bytes */"+strconv.FormatInt(t.spec.Size, 10))
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}
	h.Set("Content-Type", "application/octet-stream")
	h.Set("Accept-Ranges", "bytes")
	h.Set("Content-Range", "bytes "+strconv.FormatInt(from, 10)+"-"+strconv.FormatInt(to, 10)+"/"+strconv.FormatInt(t.spec.Size, 10))
	h.Set("Content-Length", strconv.FormatInt(to-from+1, 10))
	w.WriteHeader(http.StatusPartialContent)
	if r.Method != http.MethodHead {
		sec.stream(r.Context(), w, n, t, from, to)
	}
}

// stream отдаёт байты по мере скачивания. Упреждение растёт вдвое с каждым
// отданным куском: голову файла ffmpeg читает по чуть-чуть и уходит — лишнего
// не качаем, а сам отрезок идёт подряд, на много соединений. Читатель ушёл —
// его куски больше не нужны.
func (sec *section) stream(ctx context.Context, w http.ResponseWriter, n int, t *track, from, to int64) {
	lastChunk := int(to / t.chunk)
	softEnd := lastChunk
	if n < len(sec.clip) && sec.clip[n] > 0 {
		softEnd = int((from+int64(float64(sec.clip[n])*clipSlack))/t.chunk) + 1
	}
	mine := map[int]bool{} // куски, которые попросили мы (только по запросу)
	defer func() {
		t.mu.Lock()
		for c := range mine {
			t.unwantLocked(c)
		}
		t.mu.Unlock()
	}()
	buf := make([]byte, 64<<10)
	ahead, maxAhead := 1, max(2, int(aheadBytes/t.chunk))
	for pos := from; pos <= to; {
		c := int(pos / t.chunk)
		span := ahead
		if c >= softEnd {
			span = min(ahead, 2) // ffmpeg вот-вот уйдёт
		}
		t.mu.Lock()
		for i := c; i <= min(lastChunk, c+span-1); i++ {
			if t.demand && !mine[i] && !t.done[i] {
				mine[i] = true
				t.want[i]++
			}
		}
		if t.demand {
			t.wakeLocked()
		}
		t.mu.Unlock()
		if !t.waitChunk(ctx, sec.ctx, c) {
			panic(http.ErrAbortHandler) // оборвать ответ: ffmpeg узнает сразу
		}
		for end := min(to+1, int64(c+1)*t.chunk); pos < end; {
			k, err := sec.files[n].ReadAt(buf[:min(int64(len(buf)), end-pos)], pos)
			if k == 0 {
				log.Printf("подложка отрезка: %v", err)
				panic(http.ErrAbortHandler)
			}
			if _, err := w.Write(buf[:k]); err != nil {
				return // ffmpeg дочитал и закрыл — это норма
			}
			pos += int64(k)
			sec.served.Add(int64(k))
		}
		t.mu.Lock()
		if mine[c] {
			delete(mine, c)
			t.unwantLocked(c)
		}
		t.mu.Unlock()
		ahead = min(maxAhead, ahead*2)
	}
}

func (t *track) unwantLocked(c int) {
	if t.want[c]--; t.want[c] <= 0 {
		delete(t.want, c)
	}
}

// waitChunk ждёт кусок. false — не придёт: читатель ушёл или качать не с чего.
func (t *track) waitChunk(reader, sec context.Context, c int) bool {
	for {
		t.mu.Lock()
		done, dead, kick := t.done[c], t.err != nil, t.kick
		t.mu.Unlock()
		if done {
			return true
		}
		if dead {
			return false
		}
		select {
		case <-kick:
		case <-reader.Done():
			return false
		case <-sec.Done():
			return false
		}
	}
}
