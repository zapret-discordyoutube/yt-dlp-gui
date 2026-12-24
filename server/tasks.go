package main

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Незавершённые статусы: задача ещё может дать файл, её файлы трогать нельзя.
var activeStatuses = set("queued", "preparing", "downloading", "processing")

type cancelReason int

const (
	notCancelled   cancelReason = iota
	cancelUser                  // человек нажал «Отмена» (у эфира — «сохранить»)
	cancelStall                 // источник молчит
	cancelStuck                 // снята уборщиком по сроку
	cancelShutdown              // сервер останавливается: задача вернётся в очередь
)

// taskSpec — что скачать. Сохраняется при остановке сервера, чтобы после
// запуска задача пошла заново.
type taskSpec struct {
	ID        string     `json:"id"`
	URL       string     `json:"url"`
	Title     string     `json:"title"`
	Fmt       string     `json:"fmt"`
	Extra     extraOpts  `json:"extra"`
	Label     string     `json:"label"`
	Thumbnail *string    `json:"thumbnail"`
	Bundle    bool       `json:"bundle"`
	IsLive    bool       `json:"is_live"`
	Images    bool       `json:"images_mode"`
	UseEgress bool       `json:"use_egress"`
	Clip      *clipRange `json:"clip"`
	Playlist  int        `json:"playlist"`
	TV        bool       `json:"tv"`
	VideoSize *int64     `json:"video_size"` // ролик в лучшем качестве — для ленты
	CreatedAt float64    `json:"created_at"`
	Restarts  int        `json:"restarts"` // сколько раз начата заново после остановки
}

// Task — задача. Все изменяемые поля — под mu менеджера.
type Task struct {
	taskSpec

	Status      string
	Phase       string // connect | bypass — до первых байт; tv | tv_wait — перекодирование
	Percent     *float64
	Speed       *float64
	ETA         *int64
	Filename    string // имя на диске: <id>.<ext>
	DisplayName string
	Filesize    *int64
	Error       string
	ServedAt    float64

	metrics    map[string]any
	net        map[string]int64 // счётчики своего загрузчика (jobfetch.go)
	spawned    time.Time
	firstByte  time.Time
	dlEnd      time.Time
	worked     time.Time // сервер работает над задачей, хотя исполнитель молчит
	cancelled  cancelReason
	cancelCh   chan struct{}
	changed    chan struct{} // закрывается и заменяется при каждом изменении
	statsNoted bool
}

type publicTask struct {
	ID        string   `json:"id"`
	URL       string   `json:"url"`
	Title     string   `json:"title"`
	Label     string   `json:"label"`
	Thumbnail *string  `json:"thumbnail"`
	IsLive    bool     `json:"is_live"`
	Status    string   `json:"status"`
	Phase     *string  `json:"phase"`
	Percent   *float64 `json:"percent"`
	Speed     *float64 `json:"speed"`
	ETA       *int64   `json:"eta"`
	Filename  *string  `json:"filename"`
	Filesize  *int64   `json:"filesize"`
	Error     *string  `json:"error"`
	CreatedAt float64  `json:"created_at"`
}

func strPtr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func (t *Task) public() publicTask {
	return publicTask{ID: t.ID, URL: t.URL, Title: t.Title, Label: t.Label, Thumbnail: t.Thumbnail,
		IsLive: t.IsLive, Status: t.Status, Phase: strPtr(t.Phase), Percent: t.Percent, Speed: t.Speed,
		ETA: t.ETA, Filename: strPtr(t.DisplayName), Filesize: t.Filesize, Error: strPtr(t.Error),
		CreatedAt: t.CreatedAt}
}

// copied (под mu) — снимок задачи, который можно читать без блокировки: таблица
// замеров своя, иначе чтение столкнулось бы с записью из воркера.
func (t *Task) copied() Task {
	c := *t
	c.metrics = maps.Clone(t.metrics)
	c.net = nil
	return c
}

var errOverloaded = errors.New("overloaded")

// Manager — очередь, состояние задач и папка загрузок.
type Manager struct {
	c          *Config
	jobs       *jobPool
	cache      *infoCache
	fetch      *fetcher
	sections   sections
	onComplete func(t Task) // копия завершённой задачи — для счётчиков

	mu          sync.Mutex
	tasks       map[string]*Task
	queue       []*Task
	wake        *sync.Cond
	stopping    bool
	lastJanitor time.Time

	evictMu sync.Mutex
	workers sync.WaitGroup
	stop    chan struct{}
	tvSlots chan struct{}
}

var timeNow = time.Now

func now() float64 { return float64(time.Now().UnixMicro()) / 1e6 }

func newID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func newManager(c *Config, jobs *jobPool, cache *infoCache) *Manager {
	m := &Manager{c: c, jobs: jobs, cache: cache, tasks: map[string]*Task{},
		lastJanitor: time.Now(), stop: make(chan struct{}),
		tvSlots: make(chan struct{}, c.TVParallel)}
	m.wake = sync.NewCond(&m.mu)
	return m
}

// start поднимает воркеры и уборщика. Отдельно от newManager: сначала
// восстанавливаются задачи прошлого запуска, потом подметаются ничьи файлы.
func (m *Manager) start() {
	m.sweepOrphans()
	for range m.c.MaxConcurrent {
		m.workers.Add(1)
		go m.worker()
	}
	go m.janitorLoop()
}

func newTask(s taskSpec) *Task {
	return &Task{taskSpec: s, Status: "queued", metrics: map[string]any{},
		cancelCh: make(chan struct{}), changed: make(chan struct{})}
}

func (m *Manager) create(s taskSpec) (publicTask, error) {
	// Идентификатор — единственное, что защищает чужой файл от выдачи.
	s.ID, s.CreatedAt = newID(), now()
	t := newTask(s)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopping || len(m.tasks) >= m.c.TasksMax || len(m.queue) >= m.c.QueueMax {
		return publicTask{}, errOverloaded
	}
	m.tasks[t.ID] = t
	m.queue = append(m.queue, t)
	m.wake.Signal()
	return t.public(), nil
}

// touch (под mu) — разбудить всех, кто следит за задачей.
func (t *Task) touch() {
	close(t.changed)
	t.changed = make(chan struct{})
}

func (m *Manager) update(t *Task, f func()) {
	m.mu.Lock()
	f()
	t.touch()
	m.mu.Unlock()
}

// view — снимок задачи и канал, который закроется при следующем изменении.
func (m *Manager) view(id string) (publicTask, <-chan struct{}, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t := m.tasks[id]
	if t == nil {
		return publicTask{}, nil, false
	}
	return t.public(), t.changed, true
}

func (m *Manager) snapshot(id string) (Task, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t := m.tasks[id]
	if t == nil {
		return Task{}, false
	}
	return t.copied(), true
}

// cancelTask (под mu).
func (t *Task) cancelTask(r cancelReason) {
	if t.cancelled == notCancelled {
		t.cancelled = r
		close(t.cancelCh)
	}
}

func (m *Manager) cancel(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	t := m.tasks[id]
	if t == nil || !activeStatuses[t.Status] {
		return false
	}
	t.cancelTask(cancelUser)
	// Обычная загрузка отменяется для человека сразу. Эфир — нет: для него
	// «стоп» значит «сохранить записанное», итог будет позже.
	if !t.IsLive {
		t.Status = "cancelled"
		m.dropQueued(t)
	}
	t.touch()
	return true
}

// dropQueued (под mu): отменённая задача не занимает место в очереди.
func (m *Manager) dropQueued(t *Task) {
	if i := slices.Index(m.queue, t); i >= 0 {
		m.queue = slices.Delete(m.queue, i, i+1)
	}
}

// markServed — первая ли это выдача. Проверка и отметка атомарны: менеджеры
// загрузок шлют параллельные Range-запросы.
func (m *Manager) markServed(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	t := m.tasks[id]
	if t == nil || t.ServedAt != 0 {
		return false
	}
	t.ServedAt = now()
	return true
}

func (m *Manager) worker() {
	defer m.workers.Done()
	for {
		m.mu.Lock()
		for len(m.queue) == 0 && !m.stopping {
			m.wake.Wait()
		}
		if m.stopping {
			m.mu.Unlock()
			return
		}
		t := m.queue[0]
		m.queue = m.queue[1:]
		m.mu.Unlock()
		m.runSafe(t)
	}
}

func (m *Manager) runSafe(t *Task) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("внутренний сбой задачи (%s): %v", hostOf(t.URL), r)
			m.finish(t, jobResult{Status: "error", Error: "Внутренняя ошибка, попробуйте другой формат"})
		}
	}()
	m.mu.Lock()
	t.metrics["queue_ms"] = int64((now() - t.CreatedAt) * 1000)
	cancelled := t.cancelled != notCancelled
	m.mu.Unlock()
	if cancelled {
		m.finish(t, jobResult{Status: "cancelled"})
		return
	}
	res := m.execute(t)
	if res.Status == "finished" && t.TV {
		res = m.transcodeTV(t, res)
	}
	m.finish(t, res)
}

// finish подводит итог задачи. Мусор от сбоев убирается на всех путях: он
// считается в квоте, и иначе сервис отвечал «нет места» здоровым людям.
func (m *Manager) finish(t *Task, r jobResult) {
	var size int64
	path := ""
	if r.Status == "finished" {
		p := m.safePath(r.Filename)
		if st, err := os.Stat(p); p != "" && err == nil && strings.HasPrefix(r.Filename, t.ID) {
			path, size = p, st.Size()
		} else {
			r = jobResult{Status: "error", Error: "Файл не найден после скачивания", Metrics: r.Metrics}
		}
	}

	m.mu.Lock()
	for k, v := range r.Metrics {
		t.metrics[k] = v
	}
	if t.net != nil {
		t.metrics["engine"] = "go"
		for k, v := range t.net {
			t.metrics[k] = v
		}
	}
	if t.Playlist > 0 && r.PlDone != nil {
		t.Label += " · скачано " + itoa(*r.PlDone) + " из " + itoa(t.Playlist)
	}
	status := r.Status
	switch {
	case t.cancelled == cancelShutdown && status != "finished":
		// Сервер останавливается: задача вернётся в очередь после запуска.
		t.Status, t.Phase, t.Percent, t.Speed, t.ETA = "queued", "", nil, nil, nil
		m.mu.Unlock()
		m.cleanup(t.ID)
		return
	case t.cancelled == cancelUser && !t.IsLive:
		// Отмена могла прийти после последнего события. Публиковать такую
		// загрузку нельзя: человек уже получил подтверждение отмены.
		status = "cancelled"
	case t.cancelled == cancelStuck:
		status = "error"
	}
	t.Phase, t.Speed, t.ETA = "", nil, nil
	switch status {
	case "finished":
		t.Filename = r.Filename
		t.DisplayName = prettyFilename(t.Title, filepath.Ext(r.Filename))
		t.Filesize = &size
		hundred := 100.0
		t.Percent, t.Error = &hundred, ""
	case "cancelled":
	default:
		status = "error"
		if t.Error == "" {
			t.Error = r.Error
		}
		if t.Error == "" {
			t.Error = "Ошибка скачивания"
		}
	}
	t.Status = status
	t.finishMetrics(time.Now())
	noted := t.statsNoted
	t.statsNoted = true
	done := t.copied()
	t.touch()
	m.mu.Unlock()

	if status != "finished" {
		m.cleanup(t.ID)
	}
	_ = path
	if m.onComplete != nil && !noted {
		m.onComplete(done)
	}
}

func (t *Task) finishMetrics(end time.Time) {
	ms := func(a, b time.Time) any {
		if a.IsZero() || b.IsZero() {
			return nil
		}
		return b.Sub(a).Milliseconds()
	}
	t.metrics["prepare_ms"] = ms(t.spawned, t.firstByte)
	t.metrics["download_ms"] = ms(t.firstByte, t.dlEnd)
	t.metrics["process_ms"] = ms(t.dlEnd, end)
	t.metrics["total_ms"] = ms(t.spawned, end)
	if d, ok := t.metrics["download_ms"].(int64); ok && t.Filesize != nil && d > 0 && !t.TV {
		t.metrics["avg_speed"] = *t.Filesize * 1000 / d
	}
}

// --- файлы ---

func isPartial(name string) bool {
	switch strings.ToLower(filepath.Ext(name)) {
	case ".part", ".ytdl", ".temp":
		return true
	}
	return strings.Contains(name, ".part-")
}

type dirFile struct {
	name  string
	size  int64
	mtime time.Time
}

func (m *Manager) listFiles() []dirFile {
	entries, err := os.ReadDir(m.c.DownloadDir)
	if err != nil {
		return nil
	}
	out := make([]dirFile, 0, len(entries))
	for _, e := range entries {
		if !e.Type().IsRegular() || e.Name() == ".gitkeep" {
			continue
		}
		if st, err := e.Info(); err == nil {
			out = append(out, dirFile{e.Name(), st.Size(), st.ModTime()})
		}
	}
	return out
}

func (m *Manager) taskFiles(id string) []dirFile {
	return slices.DeleteFunc(m.listFiles(), func(f dirFile) bool {
		return !strings.HasPrefix(f.name, id+".")
	})
}

func (m *Manager) remove(name string) error {
	return os.Remove(filepath.Join(m.c.DownloadDir, name))
}

func (m *Manager) cleanup(id string) {
	for _, f := range m.taskFiles(id) {
		_ = m.remove(f.name)
	}
}

// finalizePartial превращает прерванную запись эфира в готовый файл: самый
// крупный кусок без суффикса .part (MPEG-TS остаётся проигрываемым).
func (m *Manager) finalizePartial(id string) string {
	best := dirFile{}
	for _, f := range m.taskFiles(id) {
		if ext := filepath.Ext(f.name); ext != ".ytdl" && ext != ".temp" && f.size > best.size {
			best = f
		}
	}
	if final, ok := strings.CutSuffix(best.name, ".part"); ok {
		dir := m.c.DownloadDir
		if os.Rename(filepath.Join(dir, best.name), filepath.Join(dir, final)) == nil {
			return final
		}
	}
	return best.name
}

// safePath — путь к файлу в папке загрузок: только прямой потомок, обычный
// файл, не ссылка наружу.
func (m *Manager) safePath(name string) string {
	if name == "" || strings.ContainsAny(name, "/\x00") || name == "." || name == ".." {
		return ""
	}
	p := filepath.Join(m.c.DownloadDir, name)
	if st, err := os.Lstat(p); err != nil || !st.Mode().IsRegular() {
		return ""
	}
	return p
}

func (m *Manager) freeDiskMB() (int64, bool) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(m.c.DownloadDir, &st); err != nil {
		return 0, false
	}
	return int64(st.Bavail) * int64(st.Bsize) / 1048576, true
}

func (m *Manager) dirSize() int64 {
	var n int64
	for _, f := range m.listFiles() {
		n += f.size
	}
	return n
}

// liveIDs (под mu) — задачи, чьи файлы трогать нельзя.
func (m *Manager) liveIDs() map[string]bool {
	live := map[string]bool{}
	for id, t := range m.tasks {
		if activeStatuses[t.Status] {
			live[id] = true
		}
	}
	return live
}

func fileOwner(name string) string {
	id, _, _ := strings.Cut(name, ".")
	return id
}

// sweepOrphans убирает файлы прошлого запуска, которые никому не принадлежат.
func (m *Manager) sweepOrphans() {
	m.mu.Lock()
	keep := map[string]bool{}
	for _, t := range m.tasks {
		if t.Filename != "" {
			keep[t.Filename] = true
		}
	}
	m.mu.Unlock()
	var freed int64
	for _, f := range m.listFiles() {
		if !keep[f.name] && m.remove(f.name) == nil {
			freed += f.size
		}
	}
	if freed > 0 {
		log.Printf("[janitor] подметено осиротевших файлов: %d МБ", freed/1048576)
	}
}

func (m *Manager) janitorLoop() {
	tick := time.NewTicker(time.Duration(m.c.JanitorIntervalSec) * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			m.janitorPass(time.Now())
		case <-m.stop:
			return
		}
	}
}

func (m *Manager) janitorPass(at time.Time) {
	ts := float64(at.UnixMicro()) / 1e6
	c := m.c
	var remove []string
	var stuck []Task

	m.mu.Lock()
	for _, t := range m.tasks {
		// Забранные файлы — после отсрочки на докачку.
		if c.DeleteAfterServe && t.ServedAt != 0 && t.Filename != "" &&
			ts-t.ServedAt >= float64(c.ServedGraceSec) {
			remove = append(remove, t.Filename)
			t.Status, t.Filename = "served", ""
			t.touch()
		}
		if t.CreatedAt >= ts-float64(c.TaskTTLMinutes*60) {
			continue
		}
		if !activeStatuses[t.Status] {
			delete(m.tasks, t.ID)
			t.touch()
		} else if t.CreatedAt < ts-float64(c.StuckTaskSec) && t.cancelled == notCancelled {
			if t.IsLive {
				// Долгий эфир не завис: останавливаем и сохраняем записанное.
				t.cancelTask(cancelUser)
				continue
			}
			// Зависшая задача иначе вечно занимала бы слот.
			log.Printf("снята зависшая задача, была в статусе %s", t.Status)
			t.Error, t.Status = "Задача не завершилась и была снята", "error"
			t.cancelTask(cancelStuck)
			m.dropQueued(t)
			t.statsNoted = true
			stuck = append(stuck, t.copied())
			t.touch()
		}
	}
	live := m.liveIDs()
	m.mu.Unlock()

	for _, f := range remove {
		_ = m.remove(f)
	}
	// Страховка: ни один файл не живёт дольше срока, кроме файлов идущих
	// загрузок.
	cutoff := at.Add(-time.Duration(c.FileTTLMinutes) * time.Minute)
	for _, f := range m.listFiles() {
		if !live[fileOwner(f.name)] && f.mtime.Before(cutoff) {
			_ = m.remove(f.name)
		}
	}
	m.evictForQuota()
	if m.onComplete != nil {
		for _, t := range stuck {
			m.onComplete(t)
		}
	}
	m.mu.Lock()
	m.lastJanitor = time.Now()
	m.mu.Unlock()
}

// evictForQuota: папка упёрлась в квоту — удалить самые старые готовые файлы.
// Порядок: ничьи, затем отлежавшие, затем свежие; при прочих равных забранный
// раньше незабранного, старый раньше нового. Файлы идущих загрузок не
// трогаются. Возвращает размер папки после вытеснения.
func (m *Manager) evictForQuota() int64 {
	m.evictMu.Lock()
	defer m.evictMu.Unlock()
	files := m.listFiles()
	var used int64
	for _, f := range files {
		used += f.size
	}
	need := used - int64(m.c.DiskQuotaMB)*1048576
	if need < 0 {
		return used
	}
	type ranked struct {
		dirFile
		class, unserved int
		since           float64
		task            *Task
	}
	ts := now()
	var list []ranked
	m.mu.Lock()
	live := m.liveIDs()
	for _, f := range files {
		id := fileOwner(f.name)
		if live[id] {
			continue
		}
		r := ranked{dirFile: f, since: float64(f.mtime.UnixMicro()) / 1e6}
		if t := m.tasks[id]; t != nil && t.Filename == f.name {
			r.task, r.class, r.unserved = t, 1, 1
			if t.ServedAt != 0 {
				r.since, r.unserved = t.ServedAt, 0
			}
			if ts-r.since < float64(m.c.EvictMinAgeSec) {
				r.class = 2
			}
		}
		list = append(list, r)
	}
	m.mu.Unlock()
	sort.SliceStable(list, func(i, j int) bool {
		a, b := list[i], list[j]
		if a.class != b.class {
			return a.class < b.class
		}
		if a.unserved != b.unserved {
			return a.unserved < b.unserved
		}
		return a.since < b.since
	})
	var freed int64
	count := 0
	for _, r := range list {
		if freed > need {
			break
		}
		if m.remove(r.name) != nil {
			continue
		}
		freed += r.size
		count++
		// Забранный закрываем; незабранный остаётся «готовым», и /file честно
		// ответит, что файл удалён.
		if r.task != nil {
			m.mu.Lock()
			if r.task.ServedAt != 0 {
				r.task.Status, r.task.Filename = "served", ""
				r.task.touch()
			}
			m.mu.Unlock()
		}
	}
	if count > 0 {
		log.Printf("[janitor] квота: вытеснено файлов: %d, %d МБ", count, freed/1048576)
	}
	return used - freed
}

// quotaExceeded — своя квота (после вытеснения) или нехватка места на диске.
func (m *Manager) quotaExceeded() bool {
	if m.evictForQuota() >= int64(m.c.DiskQuotaMB)*1048576 {
		return true
	}
	free, ok := m.freeDiskMB()
	return ok && free < int64(m.c.MinFreeDiskMB)
}

type health struct {
	FreeDiskMB   *int64  `json:"free_disk_mb"`
	DownloadsMB  float64 `json:"downloads_mb"`
	TasksTotal   int     `json:"tasks_total"`
	TasksActive  int     `json:"tasks_active"`
	Unserved     int     `json:"files_unserved"`
	QueuePending int     `json:"queue_pending"`
	JanitorAge   int64   `json:"janitor_age_sec"`
}

func (m *Manager) health() health {
	h := health{DownloadsMB: math.Round(float64(m.dirSize())/1048576*10) / 10}
	if free, ok := m.freeDiskMB(); ok {
		h.FreeDiskMB = &free
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	h.TasksTotal, h.QueuePending = len(m.tasks), len(m.queue)
	for _, t := range m.tasks {
		if t.Status != "queued" && activeStatuses[t.Status] {
			h.TasksActive++
		}
		if t.Status == "finished" && t.ServedAt == 0 {
			h.Unserved++
		}
	}
	h.JanitorAge = int64(time.Since(m.lastJanitor).Seconds())
	return h
}
