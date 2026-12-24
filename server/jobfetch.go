package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
)

// Просьбы исполнителя во время задачи. yt-dlp выбирает форматы, склеивает и
// встраивает обложки, а байты дорожек YouTube качает сервер:
//
//	{"ev": "fetch", "page", "tracks": [...], "max_bytes", "index"}
//	   → по строке на дорожку: {"track": 0, "ok": true, "path": "<имя файла>"}
//	{"ev": "section", "page", "tracks": [...], "clip_bytes": [...], "est_total"}
//	   → {"ok": true, "urls": [...]}; в конце отрезка — {"ev": "section_done"}
//
//	   с "merge": "mp4" — ещё и строка {"merged": "<имя файла>", "ok": true}
//	{"ev": "mp3", "src", "dst"} → {"ok": true}; кодирует mp3.go
//
// Отказ: {"ok": false, "error"} или {"ok": false, "fatal": "size" | "disk"}; не
// взялся — {"unsupported": true}: файл качает (или кодирует) сам yt-dlp.
type fetchRequest struct {
	Batch     int         `json:"batch"` // номер просьбы — возвращается в ответах
	Page      string      `json:"page"`
	Tracks    []trackSpec `json:"tracks"`
	MaxBytes  int64       `json:"max_bytes"`
	Index     int         `json:"index"` // номер ролика в плейлисте
	ClipBytes []int64     `json:"clip_bytes"`
	EstTotal  int64       `json:"est_total"`
	Merge     string      `json:"merge"` // склеить дорожки на ходу: mp4 | mkv | webm
	Src       string      `json:"src"`
	Dst       string      `json:"dst"`
}

type fetchReply struct {
	Batch int      `json:"batch"`
	Track int      `json:"track"`
	OK    bool     `json:"ok"`
	Path  string   `json:"path,omitempty"`
	URLs  []string `json:"urls,omitempty"`
	// Merged — ответ на merge: имя склеенного файла; с Unsupported — склеит yt-dlp.
	Merged *string `json:"merged,omitempty"`
	Error  string  `json:"error,omitempty"`
	Fatal  string  `json:"fatal,omitempty"`
	// Unsupported — сервер не взялся: делает штатное средство yt-dlp.
	Unsupported bool `json:"unsupported,omitempty"`
}

// jobFetches — загрузки одного исполнителя: живут не дольше него самого.
type jobFetches struct {
	m      *Manager
	t      *Task
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu      sync.Mutex
	out     interface{ Write([]byte) (int, error) }
	section *section
	seq     int
	stop    context.CancelFunc // прекратить прошлую просьбу
	fetched int64              // заявлено дорожек на эту задачу, байт
}

func (m *Manager) newJobFetches(t *Task, out interface{ Write([]byte) (int, error) }) *jobFetches {
	j := &jobFetches{m: m, t: t, out: out}
	j.ctx, j.cancel = context.WithCancel(context.Background())
	j.stop = func() {}
	return j
}

func (j *jobFetches) close() {
	j.cancel()
	j.endSection()
	j.wg.Wait()
	// Готовые дорожки, которые исполнитель так и не забрал.
	for _, f := range j.m.taskFiles(j.t.ID) {
		if strings.HasSuffix(f.name, ".part-go") {
			_ = j.m.remove(f.name)
		}
	}
}

func (j *jobFetches) reply(r fetchReply) {
	line, _ := json.Marshal(r)
	j.mu.Lock()
	defer j.mu.Unlock()
	_, _ = j.out.Write(append(line, '\n'))
}

// handle — true, если событие было просьбой о загрузке.
func (j *jobFetches) handle(ev jobEvent) bool {
	switch ev.Ev {
	case "mp3":
		j.wg.Add(1)
		go func() {
			defer j.wg.Done()
			j.mp3(ev.fetchRequest)
		}()
	case "fetch":
		j.stop() // просит заново — прошлое больше не нужно
		batch, stop := context.WithCancel(j.ctx)
		j.stop = stop
		j.wg.Add(1)
		// Не в цикле событий: у чужого сайта сначала спрашиваем размер.
		go func() {
			defer j.wg.Done()
			j.start(batch, ev.fetchRequest)
		}()
	case "section":
		j.startSection(ev.fetchRequest)
	case "section_done":
		j.endSection()
	default:
		return false
	}
	return true
}

// directSizes узнаёт размеры файлов чужих сайтов; от негодных отказывается.
// Возвращает номера дорожек, которые берём.
func (j *jobFetches) directSizes(batch context.Context, q *fetchRequest) []int {
	var wg sync.WaitGroup
	for i := range q.Tracks {
		if s := &q.Tracks[i]; s.Direct {
			wg.Add(1)
			go func() {
				defer wg.Done()
				size, err := j.m.fetch.directSize(batch, *s)
				if err != nil || size < probeFrom {
					size = 0
				}
				s.Size = size
			}()
		}
	}
	wg.Wait()
	var take []int
	for i, s := range q.Tracks {
		if s.Size > 0 {
			take = append(take, i)
		} else if batch.Err() == nil {
			j.reply(fetchReply{Batch: q.Batch, Track: i, Unsupported: true})
		}
	}
	return take
}

func (j *jobFetches) start(batch context.Context, q fetchRequest) {
	// Просили склеить — ответ о склейке придёт на любом пути, иначе
	// исполнитель ждал бы его вечно.
	merging := false
	defer func() {
		if q.Merge != "" && !merging && batch.Err() == nil {
			j.reply(fetchReply{Batch: q.Batch, Merged: new(string), Unsupported: true})
		}
	}()
	take := j.directSizes(batch, &q)
	if len(take) == 0 || batch.Err() != nil {
		return
	}
	var total int64
	for _, i := range take {
		total += q.Tracks[i].Size
	}
	refuse := func(r fetchReply) {
		for _, i := range take {
			r.Batch, r.Track = q.Batch, i
			j.reply(r)
		}
	}
	// Размер известен заранее: не влезает — отказ сразу, а не после двух
	// скачанных гигабайт.
	j.mu.Lock()
	j.fetched += total
	fetched := j.fetched
	j.mu.Unlock()
	if q.MaxBytes > 0 && fetched > q.MaxBytes {
		refuse(fetchReply{Fatal: "size"})
		return
	}
	if free, ok := j.m.freeDiskMB(); ok && free-total/1048576 < int64(j.m.c.MinFreeDiskMB) {
		refuse(fetchReply{Fatal: "disk"})
		return
	}
	job := j.m.fetch.newJob(q.Page)
	var files []*os.File
	fail := func(err error) {
		for _, f := range files {
			f.Close()
			_ = os.Remove(f.Name())
		}
		log.Printf("[fetch] не начата: %v", err)
		refuse(fetchReply{Error: "не удалось начать загрузку"})
	}
	for _, i := range take {
		s := q.Tracks[i]
		j.mu.Lock()
		j.seq++
		seq := j.seq
		j.mu.Unlock()
		// «.part-» — признак недокачанного: такие файлы не отдаются и не
		// попадают в архив.
		f, err := os.OpenFile(filepath.Join(j.m.c.DownloadDir, fmt.Sprintf("%s.%d.part-go", j.t.ID, seq)),
			os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o644)
		if err == nil {
			files = append(files, f)
			err = f.Truncate(s.Size)
		}
		if err == nil {
			_, err = job.add(s, f, false)
		}
		if err != nil {
			fail(err)
			return
		}
	}
	complete := make(chan struct{}) // все дорожки закончены — удачно или нет
	if q.Merge != "" && len(take) == 2 && len(q.Tracks) == 2 {
		if sec, urls, err := j.m.sections.share(batch, job); err == nil {
			merging = true
			j.wg.Add(1)
			go func() {
				defer j.wg.Done()
				defer j.m.sections.remove(sec)
				j.merge(batch, q, urls, func() bool {
					select {
					case <-complete:
						return job.whole()
					case <-batch.Done():
						return false
					}
				})
			}()
		}
	}
	report := j.reporter(total, q.Index, false)
	report(0, 0)
	ctx, stopWatch := context.WithCancel(batch)
	j.wg.Add(1)
	go func() {
		defer j.wg.Done()
		job.watch(ctx, total, report)
	}()
	var tracks sync.WaitGroup
	for n, t := range job.tracks {
		i := take[n]
		tracks.Add(1)
		j.wg.Add(1)
		go func() {
			defer j.wg.Done()
			defer tracks.Done()
			err := t.run(batch)
			if cerr := files[n].Close(); err == nil {
				err = cerr
			}
			if err != nil {
				_ = os.Remove(files[n].Name())
				if batch.Err() == nil {
					j.reply(fetchReply{Batch: q.Batch, Track: i, Error: err.Error(), Unsupported: t.spec.Direct})
				}
				return
			}
			j.reply(fetchReply{Batch: q.Batch, Track: i, OK: true, Path: filepath.Base(files[n].Name())})
		}()
	}
	j.wg.Add(1)
	go func() {
		defer j.wg.Done()
		tracks.Wait()
		close(complete)
		stopWatch()
		report(job.received(), 0)
		j.note(job)
		if batch.Err() == nil && j.t.Playlist == 0 {
			j.m.update(j.t, func() {
				if j.t.cancelled == notCancelled && j.t.Status == "downloading" {
					j.t.Status, j.t.Phase, j.t.Speed, j.t.ETA = "processing", "", nil, nil
				}
			})
		}
	}()
}

// reporter переводит скачанные байты в прогресс задачи. section — отрезок: там
// конец работы объявляет исполнитель, и «обработку» перебивать нельзя. У
// дорожек наоборот: «обработка» от докачанных субтитров или обложки — ещё не
// конец, пока качаем мы.
func (j *jobFetches) reporter(total int64, index int, section bool) func(got int64, bps float64) {
	t, last := j.t, int64(0)
	return func(got int64, bps float64) {
		j.m.update(t, func() {
			if t.cancelled != notCancelled || !activeStatuses[t.Status] ||
				(section && t.Status == "processing") {
				return
			}
			if got == 0 {
				if t.firstByte.IsZero() {
					t.Status, t.Phase = "preparing", "connect"
				}
				return
			}
			t.Status, t.Phase, t.ETA, t.Speed = "downloading", "", nil, nil
			if got != last {
				// Только новые байты: по ним сторож отличает работу от простоя.
				last = got
				t.noteBytes(timeNow())
			}
			if bps > 0 {
				t.Speed = &bps
			}
			if total <= 0 {
				return
			}
			pct := min(100, float64(got)/float64(total)*100)
			if t.Playlist > 0 && index > 0 {
				// Общий прогресс: готовые ролики и доля текущего.
				pct = min(99.9, (float64(index-1)+pct/100)/float64(t.Playlist)*100)
			} else if bps > 0 && total > got {
				eta := int64(float64(total-got) / bps)
				t.ETA = &eta
			}
			pct = math.Round(pct*10) / 10
			t.Percent = &pct
		})
	}
}

// note складывает счётчики соединений в метрики задачи.
func (j *jobFetches) note(job *fetchJob) {
	job.stats.mu.Lock()
	ok, failed, src := job.stats.connOK, job.stats.connFail, max(1, job.stats.src)
	job.stats.mu.Unlock()
	if failed >= 20 {
		log.Printf("[fetch] %s: удачных запросов %d, неудачных %d", hostOf(j.t.URL), ok, failed)
	}
	j.m.mu.Lock()
	defer j.m.mu.Unlock()
	n := j.t.net
	if n == nil {
		n = map[string]int64{}
		j.t.net = n
	}
	n["conn_ok"] += int64(ok)
	n["conn_fail"] += int64(failed)
	n["mirrors"] = max(n["mirrors"], int64(src))
}

func (j *jobFetches) startSection(q fetchRequest) {
	j.endSection()
	sec, urls, err := j.m.sections.open(j.ctx, j.m.fetch, q.Page, q.Tracks, q.ClipBytes)
	if err != nil {
		log.Printf("[fetch] отрезок не начат: %v", err)
		j.reply(fetchReply{Batch: q.Batch, Error: "не удалось начать загрузку отрезка"})
		return
	}
	j.section = sec
	report := j.reporter(q.EstTotal, 0, true)
	j.wg.Add(1)
	go func() {
		defer j.wg.Done()
		sec.watch(report)
	}()
	j.reply(fetchReply{Batch: q.Batch, OK: true, URLs: urls})
}

func (j *jobFetches) endSection() {
	if j.section != nil {
		j.m.sections.remove(j.section)
		j.note(j.section.job)
		j.section = nil
	}
}

var mergeFormats = map[string]string{"mp4": "mp4", "mkv": "matroska", "webm": "webm"}

// merge склеивает видео (дорожка 0) и звук (1) без перекодирования, пока они
// качаются, — теми же настройками, что yt-dlp. Не вышло — склеит он сам.
func (j *jobFetches) merge(ctx context.Context, q fetchRequest, urls []string, whole func() bool) {
	name := fmt.Sprintf("%s.m%d.part-go", j.t.ID, q.Batch)
	path := filepath.Join(j.m.c.DownloadDir, name)
	format := mergeFormats[q.Merge]
	args := []string{"-nostdin", "-v", "error", "-y", "-i", urls[0], "-i", urls[1],
		"-c", "copy", "-map", "0:v:0", "-map", "1:a:0"}
	if format == "mp4" {
		args = append(args, "-movflags", "+faststart")
	}
	err := errors.New("неизвестный контейнер")
	if format != "" {
		cmd := exec.CommandContext(ctx, "ffmpeg", append(args, "-f", format, path)...)
		// Прокси окружения — не для локальных ссылок.
		cmd.Env = append(os.Environ(), "no_proxy=127.0.0.1")
		err = cmd.Run()
	}
	// Оборванный вход ffmpeg принимает за конец файла и ошибкой не считает:
	// склейка годна, только если обе дорожки скачаны до последнего байта.
	if err == nil && !whole() {
		err = errors.New("дорожка скачана не полностью")
	}
	if err != nil {
		_ = os.Remove(path)
		if ctx.Err() == nil {
			log.Printf("[fetch] склейка на ходу не вышла, склеит yt-dlp: %v", err)
			j.reply(fetchReply{Batch: q.Batch, Merged: new(string), Unsupported: true})
		}
		return
	}
	j.reply(fetchReply{Batch: q.Batch, OK: true, Merged: &name})
}
