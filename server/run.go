package main

import (
	"bufio"
	"encoding/json"
	"log"
	"strconv"
	"syscall"
	"time"
)

func itoa(n int) string { return strconv.Itoa(n) }

// jobEvent — строка протокола jobrunner.
type jobEvent struct {
	Ev      string   `json:"ev"`
	Status  string   `json:"status"`
	Phase   string   `json:"phase"`
	Percent *float64 `json:"percent"`
	Speed   *float64 `json:"speed"`
	ETA     *float64 `json:"eta"`
	jobResult
	fetchRequest
}

type jobResult struct {
	Status   string         `json:"-"`
	Filename string         `json:"filename"`
	Error    string         `json:"error"`
	PlDone   *int           `json:"pl_done"`
	Metrics  map[string]any `json:"metrics"`
}

func (m *Manager) spec(t *Task) []byte {
	s := map[string]any{
		"id": t.ID, "url": t.URL, "title": t.Title, "fmt": t.Fmt, "extra": t.Extra,
		"is_live": t.IsLive, "images_mode": t.Images, "bundle": t.Bundle,
		"use_egress": t.UseEgress, "playlist": t.Playlist, "clip": nil, "info": nil,
	}
	if t.Clip != nil {
		s["clip"] = []any{t.Clip.Start, t.Clip.End}
	}
	// Готовый разбор из «Проверить»: без повторного разбора ролика.
	if !t.IsLive && !t.Images {
		if hit := m.cache.get(t.URL, t.UseEgress); hit != nil && len(hit.Info) > 0 {
			s["info"] = hit.Info
		}
	}
	line, err := json.Marshal(s)
	if err != nil {
		panic(err)
	}
	return append(line, '\n')
}

// execute отдаёт задачу исполнителю и сопровождает его до конца: отмена,
// отсутствие прогресса (источник завис), общее время обработки.
func (m *Manager) execute(t *Task) jobResult {
	line := m.spec(t)
	m.update(t, func() {
		t.spawned = time.Now()
		if t.cancelled == notCancelled {
			t.Status = "preparing"
		}
	})
	for attempt := 0; ; attempt++ {
		proc, err := m.jobs.take()
		if err != nil {
			log.Printf("исполнитель не запустился: %v", err)
			return jobResult{Status: "error", Error: "Внутренняя ошибка, попробуйте ещё раз"}
		}
		res, silent := m.follow(t, proc, line)
		// Прогретый процесс мог умереть, пока ждал: он не сказал ни слова.
		if silent && attempt == 0 {
			continue
		}
		return res
	}
}

func (m *Manager) follow(t *Task, proc *pyProc, line []byte) (res jobResult, silent bool) {
	c := m.c
	events := make(chan jobEvent, 16)
	go func() {
		defer close(events)
		sc := bufio.NewScanner(proc.stdout)
		sc.Buffer(make([]byte, 0, 1<<16), 1<<22)
		for sc.Scan() {
			var ev jobEvent
			if json.Unmarshal(sc.Bytes(), &ev) == nil {
				events <- ev
			}
		}
	}()
	go func() { _, _ = proc.stdin.Write(line) }()
	// Во время задачи исполнитель просит качать дорожки и ждёт ответа в stdin.
	fetches := m.newJobFetches(t, proc.stdin)
	defer func() {
		fetches.close()
		proc.stdin.Close()
	}()

	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	last := time.Now()
	var termAt time.Time
	var result *jobResult
	stalled, talked := false, false
	cancelCh := t.cancelCh
loop:
	for {
		select {
		case ev, ok := <-events:
			if !ok {
				break loop
			}
			talked, last = true, time.Now()
			if fetches.handle(ev) {
				continue
			}
			if r := m.apply(t, ev); r != nil {
				result = r
			}
		case <-cancelCh:
			cancelCh = nil
			termAt = time.Now()
			// Эфир просим остановиться мягко — он сохранит записанное.
			// Обычную загрузку останавливаем сразу: файлы всё равно удаляются.
			if t.IsLive {
				proc.signal(syscall.SIGTERM)
			} else {
				proc.signal(syscall.SIGKILL)
			}
		case at := <-tick.C:
			if !termAt.IsZero() {
				if at.Sub(termAt) > time.Duration(c.CancelGraceSec)*time.Second {
					proc.signal(syscall.SIGKILL)
				}
				continue
			}
			m.mu.Lock()
			for _, at := range []time.Time{t.dlEnd, t.worked} {
				if at.After(last) {
					last = at // работает сервер — исполнитель молчит законно
				}
			}
			limit := c.StallSec
			if t.Status == "processing" {
				// Пока идёт склейка, событий нет законно.
				limit = c.ProcessingTimeoutSec
			}
			m.mu.Unlock()
			if at.Sub(last) > time.Duration(limit)*time.Second {
				stalled, termAt = true, at
				if t.IsLive {
					proc.signal(syscall.SIGTERM)
				} else {
					proc.signal(syscall.SIGKILL)
				}
			}
		}
	}
	select {
	case <-proc.exited:
	case <-time.After(time.Duration(c.CancelGraceSec) * time.Second):
		proc.signal(syscall.SIGKILL)
		<-proc.exited
	}
	// Процесс мог выйти, а его ffmpeg — ещё нет.
	proc.signal(syscall.SIGKILL)
	proc.stdout.Close()

	if result != nil {
		return *result, false
	}
	if stalled {
		return jobResult{Status: "error",
			Error: "Источник перестал отдавать данные — попробуйте ещё раз позже"}, false
	}
	if cancelCh == nil {
		if t.IsLive {
			if f := m.finalizePartial(t.ID); f != "" {
				return jobResult{Status: "finished", Filename: f}, false
			}
		}
		return jobResult{Status: "cancelled"}, false
	}
	if talked {
		log.Printf("исполнитель задачи завершился без итога (%v, %s)", proc.cmd.ProcessState, hostOf(t.URL))
	}
	return jobResult{Status: "error", Error: "Внутренняя ошибка, попробуйте ещё раз"}, !talked
}

// apply — событие исполнителя в состояние задачи. Возвращает итог (done).
func (m *Manager) apply(t *Task, ev jobEvent) *jobResult {
	if ev.Ev == "done" {
		r := ev.jobResult
		r.Status = ev.Status
		return &r
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if t.cancelled != notCancelled && !t.IsLive {
		return nil // запоздалые события отменённой задачи
	}
	at := time.Now()
	switch ev.Ev {
	case "status":
		switch ev.Status {
		case "preparing", "downloading", "processing":
			t.Status = ev.Status
			if ev.Status == "downloading" {
				t.noteBytes(at)
			}
		}
	case "phase":
		if ev.Phase == "connect" || ev.Phase == "bypass" {
			t.Phase = ev.Phase
		}
	case "progress":
		if ev.Percent != nil && *ev.Percent > 0 {
			t.Phase = ""
		}
		if t.Status == "downloading" {
			t.noteBytes(at)
		}
		t.Percent, t.Speed, t.ETA = ev.Percent, ev.Speed, nil
		if ev.ETA != nil {
			n := int64(*ev.ETA)
			t.ETA = &n
		}
	default:
		return nil
	}
	t.touch()
	return nil
}

func (t *Task) noteBytes(at time.Time) {
	if t.firstByte.IsZero() {
		t.firstByte = at
	}
	t.dlEnd = at
}

func (t *Task) noteWork(at time.Time) { t.worked = at }
