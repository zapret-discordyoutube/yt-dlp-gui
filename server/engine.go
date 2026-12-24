package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Процессы Python с yt-dlp. Два вида:
//   - разборщики (engine.py) — постоянные, отвечают на /api/info;
//   - исполнители (jobrunner.py) — по одному на загрузку, но запускаются
//     заранее и ждут задание в stdin: импорт yt-dlp уже позади.

type pyProc struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *os.File
	exited chan struct{} // закрыт, когда процесс собран (Wait)
}

func startPython(c *Config, module string) (*pyProc, error) {
	cmd := exec.Command(c.Python, "-m", module)
	cmd.Dir = c.BaseDir
	cmd.Stderr = os.Stderr
	// Своя группа: при жёсткой остановке сигнал получает и ffmpeg.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	// Своя труба вместо StdoutPipe: Wait закрыл бы её раньше, чем дочитаны
	// последние события.
	r, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	cmd.Stdout = w
	if err = cmd.Start(); err != nil {
		r.Close()
		w.Close()
		return nil, err
	}
	w.Close()
	p := &pyProc{cmd: cmd, stdin: in, stdout: r, exited: make(chan struct{})}
	go func() {
		_ = cmd.Wait()
		close(p.exited)
	}()
	return p, nil
}

func (p *pyProc) signal(s syscall.Signal) { _ = syscall.Kill(-p.cmd.Process.Pid, s) }

func (p *pyProc) alive() bool {
	select {
	case <-p.exited:
		return false
	default:
		return true
	}
}

// --- запас исполнителей ---

type jobPool struct {
	c      *Config
	ready  chan *pyProc
	closed chan struct{}
	once   sync.Once
}

func newJobPool(c *Config) *jobPool {
	p := &jobPool{c: c, ready: make(chan *pyProc), closed: make(chan struct{})}
	for range c.WarmJobs {
		go p.keepWarm()
	}
	return p
}

// keepWarm держит один процесс наготове и сразу заводит следующий.
func (p *jobPool) keepWarm() {
	for {
		proc, err := startPython(p.c, "jobrunner")
		if err != nil {
			log.Printf("не удалось запустить исполнитель: %v", err)
			select {
			case <-time.After(5 * time.Second):
				continue
			case <-p.closed:
				return
			}
		}
		select {
		case p.ready <- proc:
		case <-proc.exited:
			log.Print("запасной исполнитель завершился сам")
			proc.stdout.Close()
			select {
			case <-time.After(5 * time.Second):
			case <-p.closed:
				return
			}
		case <-p.closed:
			proc.signal(syscall.SIGKILL)
			proc.stdout.Close()
			return
		}
	}
}

func (p *jobPool) take() (*pyProc, error) {
	select {
	case proc := <-p.ready:
		if proc.alive() {
			return proc, nil
		}
		proc.stdout.Close()
	default:
	}
	return startPython(p.c, "jobrunner")
}

func (p *jobPool) close() { p.once.Do(func() { close(p.closed) }) }

// --- разборщики ---

type multiPost struct {
	Videos  int `json:"videos"`
	Images  int `json:"images"`
	Entries int `json:"entries"`
}

type probeReply struct {
	ID        uint64          `json:"id"`
	Hello     bool            `json:"hello"`
	Version   string          `json:"version"`
	OK        bool            `json:"ok"`
	Kind      string          `json:"kind"`
	Error     string          `json:"error"`
	Result    json.RawMessage `json:"result"`
	Info      json.RawMessage `json:"info"`
	VideoSize *int64          `json:"video_size"`
	Portrait  bool            `json:"portrait"`
	Multi     *multiPost      `json:"multi"`
}

// probeError — ожидаемый отказ разбора; kind — см. engine.py.
type probeError struct{ kind, msg string }

func (e *probeError) Error() string { return e.kind + ": " + e.msg }

var errProbeGone = errors.New("разборщик завершился")

type probeWorker struct {
	c    *Config
	mu   sync.Mutex
	proc *pyProc
	wait map[uint64]chan *probeReply
	used int
}

type probers struct {
	c       *Config
	workers []*probeWorker
	next    atomic.Uint64
	ids     atomic.Uint64
	version atomic.Value
}

func newProbers(c *Config) *probers {
	p := &probers{c: c}
	p.version.Store("")
	for range c.ProbeWorkers {
		w := &probeWorker{c: c}
		p.workers = append(p.workers, w)
		go func() {
			w.mu.Lock()
			defer w.mu.Unlock()
			if err := w.ensure(p); err != nil {
				log.Printf("не удалось запустить разборщик: %v", err)
			}
		}()
	}
	return p
}

// ensure (под w.mu) — живой процесс; отработавший своё меняется на новый, а
// старый доделывает начатое и выходит сам по закрытию stdin.
func (w *probeWorker) ensure(p *probers) error {
	if w.proc != nil && w.proc.alive() && w.used < w.c.ProbeRecycle {
		return nil
	}
	if w.proc != nil {
		w.proc.stdin.Close()
	}
	proc, err := startPython(w.c, "engine")
	if err != nil {
		w.proc = nil
		return err
	}
	w.proc, w.used, w.wait = proc, 0, map[uint64]chan *probeReply{}
	go w.read(p, proc, w.wait)
	return nil
}

func (w *probeWorker) read(p *probers, proc *pyProc, wait map[uint64]chan *probeReply) {
	r := bufio.NewReaderSize(proc.stdout, 1<<16)
	for {
		line, err := r.ReadBytes('\n')
		if err != nil {
			break
		}
		var m probeReply
		if json.Unmarshal(line, &m) != nil {
			continue
		}
		if m.Hello {
			p.version.Store(m.Version)
			continue
		}
		w.mu.Lock()
		ch := wait[m.ID]
		delete(wait, m.ID)
		w.mu.Unlock()
		if ch != nil {
			ch <- &m
		}
	}
	proc.stdout.Close()
	w.mu.Lock()
	for id, ch := range wait {
		delete(wait, id)
		close(ch)
	}
	w.mu.Unlock()
}

func (w *probeWorker) ask(ctx context.Context, p *probers, op, url string) (*probeReply, error) {
	id := p.ids.Add(1)
	ch := make(chan *probeReply, 1)
	w.mu.Lock()
	if err := w.ensure(p); err != nil {
		w.mu.Unlock()
		return nil, err
	}
	wait := w.wait
	wait[id] = ch
	w.used++
	line, _ := json.Marshal(map[string]any{"id": id, "op": op, "url": url})
	_, err := w.proc.stdin.Write(append(line, '\n'))
	if err != nil {
		delete(wait, id)
		w.mu.Unlock()
		return nil, errProbeGone
	}
	w.mu.Unlock()
	select {
	case m, ok := <-ch:
		if !ok {
			return nil, errProbeGone
		}
		return m, nil
	case <-ctx.Done():
		w.mu.Lock()
		delete(wait, id)
		w.mu.Unlock()
		return nil, ctx.Err()
	}
}

func (p *probers) probe(ctx context.Context, url string) (*probeReply, error) {
	return p.ask(ctx, "probe", url)
}

// info — новый разбор ролика ради свежих ссылок на файлы.
func (p *probers) info(ctx context.Context, url string) (json.RawMessage, error) {
	m, err := p.ask(ctx, "info", url)
	if err != nil {
		return nil, err
	}
	return m.Info, nil
}

func (p *probers) ask(ctx context.Context, op, url string) (*probeReply, error) {
	var m *probeReply
	var err error
	// Процесс мог умереть вместе с чужим запросом — одна повторная попытка.
	for range 2 {
		w := p.workers[p.next.Add(1)%uint64(len(p.workers))]
		if m, err = w.ask(ctx, p, op, url); !errors.Is(err, errProbeGone) {
			break
		}
	}
	if err != nil {
		return nil, err
	}
	if !m.OK {
		return nil, &probeError{m.Kind, m.Error}
	}
	return m, nil
}

func (p *probers) close() {
	for _, w := range p.workers {
		w.mu.Lock()
		if w.proc != nil {
			w.proc.signal(syscall.SIGKILL)
		}
		w.mu.Unlock()
	}
}
