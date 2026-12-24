package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Загрузчик видеосерверов YouTube (googlevideo.com). Размер файла YouTube
// сообщает заранее, поэтому файл сразу делится на куски, и их качает много
// соединений: каждое по отдельности YouTube придерживает. Дорожки задачи
// (видео и звук) идут одновременно.
//
// Что бывает и что с этим делать:
//   - 403 на середине файла — негоден весь разбор (примерно 1 из 7): отдаёт
//     только первые мегабайты. Нужны новые ссылки, и сразу. Ссылки одного
//     разбора узнаём по общему параметру ei;
//   - 401/429 — слишком частые запросы: пауза. Поэтому же большие файлы идут
//     кусками по 4 МиБ (по 1 МиБ на 4K выходило 1408 отказов из 1509);
//   - медленный или молчащий сервер — новый разбор часто даёт другой;
//   - хвост: последние куски берут по второму соединению, побеждает первое.
const (
	chunkSmall    = 1 << 20
	chunkBig      = 4 << 20
	bigFile       = 64 << 20
	workersSmall  = 12
	workersBig    = 16
	workersFar    = 48      // VK: один поток из России 4,5 МБ/с, 16 — 35, 48 — 52, 96 — 46
	workersSite   = 8       // незнакомый сайт: больше соединений — повод отказать
	directStreak  = 30      // столько неудач подряд — отдаём файл штатному загрузчику
	probeFrom     = 8 << 20 // файлы меньше не проверяем: начало отдают и негодные ссылки
	refusedDead   = 4       // столько 403 подряд — ссылка негодна
	maxRefresh    = 3       // новых разборов на задачу: частые YouTube принимает за бота
	refreshPause  = 4 * time.Second
	readSilence   = 15 * time.Second // тишина внутри ответа
	slowAfter     = 2500 * time.Millisecond
	slowBytesSec  = 1.5 * 1048576
	neutralSpeed  = 2.0 * 1048576 // соединение с незнакомым сервером
	duplicateTail = 700 * time.Millisecond
	hostMemory    = 15 * time.Minute
)

type trackSpec struct {
	Format  string            `json:"format_id"`
	URL     string            `json:"url"`
	Size    int64             `json:"size"`
	Headers map[string]string `json:"headers"`
	// Direct — файл не YouTube, а любого другого сайта: размер и умение
	// отдавать куски выясняем сами, запасных ссылок нет.
	Direct bool `json:"direct"`
}

// hostStat — что известно о видеосервере; общее для всех задач.
type hostStat struct {
	speed    float64 // байт/с на соединение, сглаженно
	ok, fail int
	at       time.Time
}

type fetcher struct {
	client *http.Client
	direct *http.Client // для сайтов по ссылкам людей: не ходит на внутренние адреса
	// links — свежие ссылки ролика: «формат/размер» → адрес.
	links func(ctx context.Context, page string) (map[string]string, error)
	// allowed — подмена для тестов: качаем только с видеосерверов YouTube.
	allowed func(rawURL string) bool

	mu    sync.Mutex
	hosts map[string]*hostStat
	dead  map[string]time.Time // ei негодных разборов
}

func newFetcher(c *Config, links func(ctx context.Context, page string) (map[string]string, error)) *fetcher {
	d := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	guarded := *d
	guarded.Control = publicOnly
	if c.YTSourceIP != "" {
		d.LocalAddr = &net.TCPAddr{IP: net.ParseIP(c.YTSourceIP)}
	}
	return &fetcher{client: httpClient(d), direct: httpClient(&guarded), links: links, allowed: isVideoServer,
		hosts: map[string]*hostStat{}, dead: map[string]time.Time{}}
}

// publicOnly проверяет адрес в момент соединения: ссылка могла увести на
// внутренний адрес переадресацией или подменой DNS уже после проверки.
func publicOnly(_, address string, _ syscall.RawConn) error {
	ap, err := netip.ParseAddrPort(address)
	if err != nil || !isPublicIP(ap.Addr()) {
		return errors.New("внутренний адрес")
	}
	return nil
}

func httpClient(d *net.Dialer) *http.Client {
	tr := &http.Transport{
		// Только IPv4: ссылка привязана к адресу, с которого получена, а
		// исполнители ходят по IPv4. Прокси окружения не касаются.
		DialContext:           func(ctx context.Context, _, addr string) (net.Conn, error) { return d.DialContext(ctx, "tcp4", addr) },
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 10 * time.Second,
		MaxIdleConnsPerHost:   workersFar,
		IdleConnTimeout:       time.Minute,
		DisableCompression:    true,
		// HTTP/2 собрал бы все куски в одно соединение — а скорость даёт
		// именно их число.
		Protocols: new(http.Protocols),
	}
	tr.Protocols.SetHTTP1(true)
	return &http.Client{Transport: tr}
}

func isVideoServer(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Scheme == "https" && strings.HasSuffix(u.Hostname(), ".googlevideo.com")
}

func urlHost(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return u.Host
}

// linkSession — отпечаток разбора, которым получена ссылка.
func linkSession(raw string) string {
	if u, err := url.Parse(raw); err == nil {
		if ei := u.Query().Get("ei"); ei != "" {
			return ei
		}
	}
	return raw
}

func (f *fetcher) markDead(raw string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dead[linkSession(raw)] = time.Now()
	for k, at := range f.dead {
		if time.Since(at) > 6*time.Hour { // столько живут сами ссылки
			delete(f.dead, k)
		}
	}
}

func (f *fetcher) isDead(raw string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.dead[linkSession(raw)]
	return ok
}

// noteHost учитывает исход запроса; bps = 0 — без замера скорости.
func (f *fetcher) noteHost(host string, ok bool, bps float64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	h := f.hosts[host]
	if h == nil || time.Since(h.at) > hostMemory {
		if len(f.hosts) > 500 {
			for k, v := range f.hosts {
				if time.Since(v.at) > hostMemory {
					delete(f.hosts, k)
				}
			}
		}
		h = &hostStat{}
		f.hosts[host] = h
	}
	h.at = time.Now()
	if !ok {
		h.fail++
		return
	}
	h.ok++
	if h.ok > 50 { // старые заслуги не должны заслонять свежие сбои
		h.ok, h.fail = h.ok/2, h.fail/2
	}
	if bps > 0 {
		if h.speed == 0 {
			h.speed = bps
		} else {
			h.speed = h.speed*0.7 + bps*0.3
		}
	}
}

func (f *fetcher) score(host string) float64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	h := f.hosts[host]
	if h == nil || time.Since(h.at) > hostMemory {
		return neutralSpeed
	}
	speed := h.speed
	if speed == 0 {
		speed = neutralSpeed
	}
	return speed * float64(h.ok+1) / float64(h.ok+h.fail+1)
}

// linkRefused — отдаёт ли ссылка середину файла. true — только явный 403:
// сбой связи о самой ссылке ничего не говорит.
func (f *fetcher) linkRefused(ctx context.Context, t trackSpec) bool {
	if t.Size < probeFrom || !f.allowed(t.URL) {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	at := t.Size / 10 * 6
	r, err := f.request(ctx, t, t.URL, at, at)
	if err != nil {
		return false
	}
	_, _ = io.CopyN(io.Discard, r.Body, 1)
	r.Body.Close()
	if r.StatusCode != http.StatusForbidden {
		return false
	}
	f.markDead(t.URL)
	return true
}

func (f *fetcher) request(ctx context.Context, t trackSpec, link string, from, to int64) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, link, nil)
	if err != nil {
		return nil, err
	}
	for k, v := range t.Headers {
		if !strings.EqualFold(k, "Accept-Encoding") {
			req.Header.Set(k, v)
		}
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", from, to))
	if t.Direct {
		req.Header.Set("Accept-Encoding", "identity")
		return f.direct.Do(req)
	}
	return f.client.Do(req)
}

var totalRe = regexp.MustCompile(`^bytes \d+-\d+/(\d+)$`)

// directSize — размер файла, если сайт отдаёт его кусками.
func (f *fetcher) directSize(ctx context.Context, t trackSpec) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	r, err := f.request(ctx, t, t.URL, 0, 0)
	if err != nil {
		return 0, err
	}
	defer r.Body.Close()
	m := totalRe.FindStringSubmatch(r.Header.Get("Content-Range"))
	if r.StatusCode != http.StatusPartialContent || m == nil {
		return 0, fmt.Errorf("куски не отдаёт (HTTP %d)", r.StatusCode)
	}
	return strconv.ParseInt(m[1], 10, 64)
}

func directWorkers(host string) int {
	for _, far := range []string{".okcdn.ru", ".mycdn.me", ".vkuser.net", ".userapi.com"} {
		if strings.HasSuffix(host, far) {
			return workersFar
		}
	}
	return workersSite
}

// --- задача: несколько дорожек одного ролика ---

type source struct {
	url     string
	host    string
	refused int
	dead    bool
}

type fetchStats struct {
	mu                    sync.Mutex
	connOK, connFail, src int
}

type fetchJob struct {
	f      *fetcher
	page   string
	tracks []*track
	stats  fetchStats

	mu         sync.Mutex
	refreshes  int
	refreshing bool
	lastFresh  time.Time
	gen        int // сколько разборов уже закончено
}

var (
	errLinksDead = errors.New("ссылка на файл больше не действует (HTTP 403)")
	errRefused   = errors.New("HTTP 403")
	errTooFast   = errors.New("слишком частые запросы")
)

func (f *fetcher) newJob(page string) *fetchJob { return &fetchJob{f: f, page: page} }

func (j *fetchJob) add(s trackSpec, file *os.File, demand bool) (*track, error) {
	if s.Size <= 0 || (!s.Direct && !j.f.allowed(s.URL)) {
		return nil, fmt.Errorf("дорожка %s: не файл видеосервера", s.Format)
	}
	t := &track{job: j, spec: s, file: file, chunk: chunkSmall, workers: workersSmall, kick: make(chan struct{}),
		inflight: map[int]*pending{}, demand: demand}
	if s.Size >= bigFile {
		t.chunk, t.workers = chunkBig, workersBig
	}
	if s.Direct {
		t.workers = directWorkers(urlHost(s.URL))
		t.chunk = 2 << 20
	}
	if demand {
		// Отрезок читают подряд и ждут именно следующий кусок: куски
		// помельче приходят раньше, соединений нужно меньше.
		t.chunk, t.workers = min(t.chunk, 2<<20), 8
	}
	t.n = int((s.Size + t.chunk - 1) / t.chunk)
	t.done = make([]bool, t.n)
	t.workers = min(t.workers, max(4, 2*t.n))
	t.sources = []*source{{url: s.URL, host: urlHost(s.URL), dead: j.f.isDead(s.URL)}}
	j.tracks = append(j.tracks, t)
	return t, nil
}

func (j *fetchJob) generation() int {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.gen
}

// refresh просит новые ссылки для всех дорожек; один разбор за раз.
// urgent — качать не с чего, ждать положенной паузы незачем. gen — поколение
// ссылок, на которое жалуются: если новые уже пришли, жалоба устарела.
func (j *fetchJob) refresh(ctx context.Context, urgent bool, gen int) {
	j.mu.Lock()
	if j.refreshing || j.gen != gen || j.refreshes >= maxRefresh || j.page == "" ||
		(!urgent && time.Since(j.lastFresh) < refreshPause) {
		j.mu.Unlock()
		return
	}
	j.refreshing = true
	j.refreshes++
	j.mu.Unlock()
	go func() {
		links, err := j.f.links(ctx, j.page)
		if err == nil {
			for _, t := range j.tracks {
				if u := links[linkKey(t.spec.Format, t.spec.Size)]; u != "" {
					t.addSource(u)
				}
			}
		}
		j.mu.Lock()
		j.refreshing, j.lastFresh = false, time.Now()
		j.gen++
		j.mu.Unlock()
		for _, t := range j.tracks {
			t.wake()
		}
	}()
}

func linkKey(format string, size int64) string { return fmt.Sprintf("%s/%d", format, size) }

// hopeless — годных ссылок нет и уже не будет.
func (j *fetchJob) hopeless() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return !j.refreshing && (j.refreshes >= maxRefresh || j.page == "")
}

func (j *fetchJob) count(ok bool) {
	j.stats.mu.Lock()
	defer j.stats.mu.Unlock()
	if ok {
		j.stats.connOK++
	} else {
		j.stats.connFail++
	}
}

// whole — все дорожки скачаны до последнего байта.
func (j *fetchJob) whole() bool {
	for _, t := range j.tracks {
		t.mu.Lock()
		ok := t.err == nil && t.doneN == t.n
		t.mu.Unlock()
		if !ok {
			return false
		}
	}
	return true
}

// received — скачано байт по всем дорожкам, вместе с начатыми кусками.
func (j *fetchJob) received() int64 {
	var n int64
	for _, t := range j.tracks {
		n += t.received()
	}
	return n
}

// --- дорожка ---

type pending struct {
	attempts int
	part     int64     // получено самым успешным соединением
	touched  time.Time // когда по куску последний раз шли байты
	cancels  map[int]context.CancelFunc
}

type track struct {
	job     *fetchJob
	spec    trackSpec
	file    *os.File
	chunk   int64
	n       int
	workers int
	demand  bool

	mu       sync.Mutex
	kick     chan struct{} // закрывается и заменяется при каждой новости
	done     []bool
	doneN    int
	doneB    int64
	cursor   int
	retry    []int
	inflight map[int]*pending
	want     map[int]int // по запросу: кусок → сколько читателей ждут
	sources  []*source
	seq      int
	streak   int // неудач подряд по всей дорожке
	err      error
}

func (t *track) wake() {
	t.mu.Lock()
	t.wakeLocked()
	t.mu.Unlock()
}

func (t *track) wakeLocked() {
	close(t.kick)
	t.kick = make(chan struct{})
}

func (t *track) received() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := t.doneB
	for _, p := range t.inflight {
		n += p.part
	}
	return n
}

func (t *track) addSource(link string) {
	if !t.job.f.allowed(link) || t.job.f.isDead(link) {
		return
	}
	host := urlHost(link)
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, s := range t.sources {
		if s.url == link {
			return
		}
		// Тот же сервер: свежая ссылка заменяет негодную, а рядом с
		// рабочей второй раз не нужна.
		if s.host == host {
			if s.dead {
				s.url, s.dead, s.refused = link, false, 0
			}
			return
		}
	}
	t.sources = append(t.sources, &source{url: link, host: host})
	t.job.stats.mu.Lock()
	t.job.stats.src = max(t.job.stats.src, len(t.sources))
	t.job.stats.mu.Unlock()
}

// bestLocked — годная ссылка на самый быстрый сервер (или nil).
func (t *track) bestLocked() *source {
	var best *source
	top := -1.0
	for _, s := range t.sources {
		if s.dead {
			continue
		}
		if v := t.job.f.score(s.host); v > top {
			best, top = s, v
		}
	}
	return best
}

func (t *track) finishedLocked() bool { return t.err != nil || (!t.demand && t.doneN == t.n) }

// chooseLocked — какой кусок взять соединению; -1 — пока никакой.
func (t *track) chooseLocked() int {
	if t.demand {
		first := -1
		for c := range t.want {
			if !t.done[c] && t.inflight[c] == nil && (first < 0 || c < first) {
				first = c
			}
		}
		if first >= 0 {
			return first
		}
		for c := range t.want {
			if !t.done[c] && (first < 0 || c < first) {
				first = c
			}
		}
		// Все нужные уже в работе: дублируем тот, на котором стоит
		// читатель, — но только если по нему молчат.
		if first >= 0 {
			if p := t.inflight[first]; p.attempts < 2 && time.Since(p.touched) > time.Second {
				return first
			}
		}
		return -1
	}
	for len(t.retry) > 0 {
		c := t.retry[0]
		t.retry = t.retry[1:]
		if !t.done[c] && t.inflight[c] == nil {
			return c
		}
	}
	if t.cursor < t.n {
		t.cursor++
		return t.cursor - 1
	}
	// Хвост: дублируем кусок, от которого меньше всего получено.
	tail, least := -1, int64(0)
	for c, p := range t.inflight {
		if p.attempts < 2 && time.Since(p.touched) > duplicateTail && (tail < 0 || p.part < least) {
			tail, least = c, p.part
		}
	}
	return tail
}

// work — что делать соединению: кусок, его учётная запись и ссылка. Запись и
// адрес берутся сразу, под блокировкой: пока соединение начинается, кусок может
// закончить другое, а ссылку — заменить новый разбор.
type work struct {
	chunk int
	p     *pending
	src   *source
	link  string
}

// pick — работа для соединения. nil: пока нечего (kick разбудит) или, если
// over, дорожка закончена; noLinks — нет ни одной годной ссылки.
func (t *track) pick() (w *work, kick <-chan struct{}, noLinks, over bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.finishedLocked() {
		return nil, nil, false, true
	}
	s := t.bestLocked()
	if s == nil {
		return nil, t.kick, true, false
	}
	c := t.chooseLocked()
	if c < 0 {
		return nil, t.kick, false, false
	}
	p := t.inflight[c]
	if p == nil {
		p = &pending{cancels: map[int]context.CancelFunc{}, touched: time.Now()}
		t.inflight[c] = p
	}
	p.attempts++
	return &work{c, p, s, s.url}, nil, false, false
}

// next ждёт работу. nil — дорожка закончена.
func (t *track) next(ctx context.Context) *work {
	for ctx.Err() == nil {
		gen := t.job.generation() // до pick: иначе свежие ссылки остались бы незамеченными
		w, kick, noLinks, over := t.pick()
		if w != nil || over {
			return w
		}
		if noLinks {
			t.job.refresh(ctx, true, gen)
			if t.job.hopeless() {
				t.failIfNoLinks()
				continue
			}
		}
		select {
		case <-kick:
		case <-time.After(250 * time.Millisecond):
		case <-ctx.Done():
		}
	}
	return nil
}

// failIfNoLinks: ссылка могла прийти, пока мы проверяли, есть ли надежда.
func (t *track) failIfNoLinks() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.bestLocked() == nil {
		t.failLocked(errLinksDead)
	}
}

func (t *track) failLocked(err error) {
	if t.err == nil {
		t.err = err
	}
	for _, p := range t.inflight {
		for _, cancel := range p.cancels {
			cancel()
		}
	}
	t.wakeLocked()
}

func (t *track) fail(err error) {
	t.mu.Lock()
	t.failLocked(err)
	t.mu.Unlock()
}

// run качает дорожку. По запросу (demand) работает, пока жив ctx.
func (t *track) run(ctx context.Context) error {
	var wg sync.WaitGroup
	for range t.workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Сбой в одном соединении не должен ронять сервер с чужими
			// загрузками.
			defer func() {
				if r := recover(); r != nil {
					log.Printf("[fetch] внутренний сбой: %v\n%s", r, debug.Stack())
					t.fail(errors.New("внутренняя ошибка загрузчика"))
				}
			}()
			t.connection(ctx)
		}()
	}
	wg.Wait()
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.err != nil {
		return t.err
	}
	return ctx.Err()
}

func (t *track) connection(ctx context.Context) {
	pause := time.Duration(0)
	for {
		w := t.next(ctx)
		if w == nil {
			return
		}
		err := t.get(ctx, w)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			t.failed(err)
		}
		switch {
		case err == nil:
			pause = 0
			continue
		case errors.Is(err, errRefused):
			continue // ссылку учёл get; next дождётся годной
		case errors.Is(err, errTooFast):
			pause = 2 * time.Second
		default:
			pause = min(2*time.Second, max(200*time.Millisecond, pause*2))
			if pause >= 800*time.Millisecond { // третья неудача подряд
				t.job.refresh(ctx, false, t.job.generation())
			}
		}
		select {
		case <-time.After(pause):
		case <-ctx.Done():
			return
		}
	}
}

// failed считает неудачи подряд. Чужой сайт, который только отказывает, долго
// не мучаем: файл возьмёт штатный загрузчик.
func (t *track) failed(err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.streak++; t.spec.Direct && t.streak >= directStreak {
		t.failLocked(err)
	}
}

// get качает один кусок.
func (t *track) get(ctx context.Context, w *work) (err error) {
	c, p, s, link := w.chunk, w.p, w.src, w.link
	from := int64(c) * t.chunk
	to := min(from+t.chunk, t.spec.Size) - 1
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	silence := time.AfterFunc(readSilence, cancel)
	defer silence.Stop()

	t.mu.Lock()
	t.seq++
	id := t.seq
	p.cancels[id] = cancel
	if t.done[c] {
		cancel() // пока начинали, кусок принёс другой
	}
	t.mu.Unlock()
	won := false
	defer func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		delete(p.cancels, id)
		p.attempts--
		switch {
		case won:
			for _, stop := range p.cancels {
				stop()
			}
			if t.inflight[c] == p {
				delete(t.inflight, c)
			}
		case t.done[c]:
			err = nil // кусок уже принёс другой
		case p.attempts <= 0:
			if t.inflight[c] == p {
				delete(t.inflight, c)
			}
			if !t.demand {
				t.retry = append(t.retry, c)
			}
		}
		t.wakeLocked()
	}()

	start := time.Now()
	r, err := t.job.f.request(ctx, t.spec, link, from, to)
	if err != nil {
		t.lost(s, c)
		return err
	}
	defer r.Body.Close()
	switch r.StatusCode {
	case http.StatusPartialContent:
		if m := totalRe.FindStringSubmatch(r.Header.Get("Content-Range")); t.spec.Direct &&
			(m == nil || m[1] != strconv.FormatInt(t.spec.Size, 10)) {
			t.fail(errors.New("файл на сайте изменился во время загрузки"))
			return errors.New("другой файл")
		}
	case http.StatusOK:
		// Сервер не понял Range: тело начинается с нуля.
		if from != 0 {
			t.lost(s, c)
			return errors.New("сервер не отдаёт куски")
		}
	case http.StatusForbidden:
		t.refused(ctx, s, link)
		return errRefused
	case http.StatusUnauthorized, http.StatusTooManyRequests:
		t.job.count(false)
		return errTooFast
	default:
		t.lost(s, c)
		return fmt.Errorf("HTTP %d", r.StatusCode)
	}

	buf := bufPool.Get().(*[]byte)
	defer bufPool.Put(buf)
	pos, end := from, to+1
	for pos < end {
		n, rerr := r.Body.Read((*buf)[:min(int64(len(*buf)), end-pos)])
		if n > 0 {
			silence.Reset(readSilence)
			if _, werr := t.file.WriteAt((*buf)[:n], pos); werr != nil {
				t.fail(fmt.Errorf("запись на диск: %w", werr))
				return werr
			}
			pos += int64(n)
			t.mu.Lock()
			p.part = max(p.part, pos-from)
			p.touched = time.Now()
			t.mu.Unlock()
		}
		if rerr != nil && pos < end {
			t.lost(s, c)
			return rerr
		}
	}
	bps := 0.0
	if d := time.Since(start).Seconds(); end-from >= chunkSmall/2 && d > 0 {
		bps = float64(end-from) / d
	}
	t.job.f.noteHost(s.host, true, bps)
	t.job.count(true)
	t.mu.Lock()
	if !t.done[c] {
		won = true
		t.done[c] = true
		t.doneN++
		t.doneB += end - from
	}
	t.streak = 0
	if c != 0 { // начало файла отдают и негодные ссылки
		s.refused = 0
	}
	t.mu.Unlock()
	return nil
}

var bufPool = sync.Pool{New: func() any { b := make([]byte, 256<<10); return &b }}

// lost — соединение не удалось. Если кусок уже принёс другой, это мы сами
// его оборвали, и сервер ни при чём.
func (t *track) lost(s *source, c int) {
	t.mu.Lock()
	ours := t.done[c] || t.err != nil
	t.mu.Unlock()
	if !ours {
		t.job.f.noteHost(s.host, false, 0)
		t.job.count(false)
	}
}

func (t *track) refused(ctx context.Context, s *source, link string) {
	t.job.count(false)
	gen := t.job.generation()
	t.mu.Lock()
	dead := false
	if s.url == link && !s.dead { // ссылку могли уже заменить
		s.refused++
		dead = s.refused >= min(refusedDead, t.workers)
		s.dead = dead
	}
	t.mu.Unlock()
	if !dead {
		return
	}
	t.job.f.markDead(link)
	// Тем же разбором получены ссылки и остальных дорожек.
	for _, o := range t.job.tracks {
		o.mu.Lock()
		for _, os := range o.sources {
			os.dead = os.dead || linkSession(os.url) == linkSession(link)
		}
		o.mu.Unlock()
	}
	t.job.refresh(ctx, true, gen)
}

// watch следит за скоростью и зовёт report трижды в секунду. Медленно и до
// конца далеко — просит новые ссылки: они часто ведут на другой сервер.
func (j *fetchJob) watch(ctx context.Context, total int64, report func(got int64, bps float64)) {
	tick := time.NewTicker(300 * time.Millisecond)
	defer tick.Stop()
	start, lastAt, last, speed := time.Now(), time.Now(), int64(0), 0.0
	for {
		select {
		case <-ctx.Done():
			return
		case at := <-tick.C:
			got := j.received()
			inst := float64(max(0, got-last)) / max(at.Sub(lastAt).Seconds(), 0.001)
			if speed == 0 {
				speed = inst
			} else {
				speed = speed*0.7 + inst*0.3
			}
			lastAt, last = at, got
			if at.Sub(start) > slowAfter && speed < slowBytesSec && total-got > chunkBig {
				j.refresh(ctx, false, j.generation())
			}
			report(got, speed)
		}
	}
}
