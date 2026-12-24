package main

import (
	"encoding/json"
	"errors"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// Остановка без потерь. Раньше перезапуск стирал и очередь, и готовые, ещё не
// забранные файлы. Теперь при штатной остановке список задач ложится в файл
// (доступен только самому сервису), а при запуске читается и СРАЗУ удаляется:
// на диске он живёт только между остановкой и запуском.

const maxRestarts = 3 // задачу, которая каждый раз роняет сервер, не повторяем вечно

type savedTask struct {
	taskSpec
	Status      string  `json:"status"`
	Filename    string  `json:"filename"`
	DisplayName string  `json:"display_name"`
	Filesize    *int64  `json:"filesize"`
	Error       string  `json:"error"`
	ServedAt    float64 `json:"served_at"`
}

func (m *Manager) statePath() string { return filepath.Join(m.c.DataDir, "tasks.json") }

// shutdown останавливает загрузки и сохраняет задачи. Эфирам даётся время
// дописать файл; остальные прерванные задачи после запуска начнутся заново.
func (m *Manager) shutdown() {
	m.mu.Lock()
	m.stopping = true
	for _, t := range m.tasks {
		if activeStatuses[t.Status] {
			if t.IsLive {
				t.cancelTask(cancelUser)
			} else {
				t.cancelTask(cancelShutdown)
			}
		}
	}
	m.wake.Broadcast()
	m.mu.Unlock()
	close(m.stop)

	done := make(chan struct{})
	go func() { m.workers.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Duration(m.c.CancelGraceSec+5) * time.Second):
		log.Print("не все загрузки остановились вовремя")
	}
	m.jobs.close()
	if err := m.save(); err != nil {
		log.Printf("не удалось сохранить задачи: %v", err)
	}
}

func (m *Manager) save() error {
	m.mu.Lock()
	var out []savedTask
	for _, t := range m.tasks {
		out = append(out, savedTask{taskSpec: t.taskSpec, Status: t.Status, Filename: t.Filename,
			DisplayName: t.DisplayName, Filesize: t.Filesize, Error: t.Error, ServedAt: t.ServedAt})
	}
	m.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt < out[j].CreatedAt })
	if len(out) == 0 {
		return nil
	}
	data, err := json.Marshal(out)
	if err != nil {
		return err
	}
	tmp := m.statePath() + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, m.statePath())
}

// restore — до start(): иначе уборка на старте снесла бы файлы.
func (m *Manager) restore() {
	data, err := os.ReadFile(m.statePath())
	if errors.Is(err, fs.ErrNotExist) {
		return
	}
	if err == nil {
		// Удаляем до разбора: файл, на котором сервер падает, не должен
		// мешать следующему запуску.
		err = os.Remove(m.statePath())
	}
	var saved []savedTask
	if err == nil {
		err = json.Unmarshal(data, &saved)
	}
	if err != nil {
		log.Printf("задачи прошлого запуска не прочитаны: %v", err)
		return
	}
	files, again := 0, 0
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range saved {
		if s.ID == "" {
			continue
		}
		t := newTask(s.taskSpec)
		t.Status, t.Error, t.ServedAt = s.Status, s.Error, s.ServedAt
		switch {
		case s.Status == "finished":
			if m.safePath(s.Filename) == "" {
				continue
			}
			t.Filename, t.DisplayName, t.Filesize = s.Filename, s.DisplayName, s.Filesize
			hundred := 100.0
			t.Percent, t.statsNoted = &hundred, true
			files++
		case activeStatuses[s.Status]:
			t.Status = "queued"
			t.Restarts++
			if t.IsLive || t.Restarts > maxRestarts {
				t.Status, t.Error = "error", "Сервер перезапускался — запустите загрузку ещё раз"
				t.statsNoted = true
				break
			}
			m.queue = append(m.queue, t)
			again++
		default:
			t.statsNoted = true
		}
		m.tasks[t.ID] = t
	}
	log.Printf("после перезапуска: готовых файлов %d, загрузок начато заново %d", files, again)
}
