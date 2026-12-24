package main

import (
	"bufio"
	"context"
	"encoding/json"
	"log"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// «Для старого ТВ»: H.264 High@4.0 не выше 720p + AAC-LC 48 кГц стерео в MKV.
// Проверено на Philips 24PFL4228T (2013): потоки YouTube «как есть» он не
// играл, перекодированные — да, поэтому перекодируются и видео, и звук. MKV, а
// не MP4: на 70 минутах индекс MP4 (3 МБ) телевизор не осилил.
//
// Кодирует видеоядро (VA-API), а читает исходник процессор: у видеоядра один
// блок и на чтение, и на запись, и вместе они мешают друг другу. Замер
// 24.12.2026, 488 с 720p: libx264 veryfast — 38-48 с и 163 с процессора;
// всё на видеоядре — 25 с; чтение процессором + кодирование видеоядром —
// 17-19 с и 45-51 с процессора. Нет видеоядра или оно отказало — libx264.
const (
	tvAudioKbps = 160
	tvMaxKbps   = 4000
	tvMinKbps   = 300
	tvSilence   = 120 * time.Second // ffmpeg молчит дольше — завис
)

type mediaInfo struct {
	Duration float64
	HasVideo bool
	Kbps     int // общий битрейт файла
	Codec    string
}

func probeMedia(ctx context.Context, path string) mediaInfo {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ffprobe", "-v", "error", "-show_entries",
		"format=duration,bit_rate:stream=codec_type,codec_name:stream_disposition=attached_pic",
		"-of", "json", path).Output()
	var r struct {
		Format  struct{ Duration, Bit_rate string }
		Streams []struct {
			Codec_type, Codec_name string
			Disposition            struct{ Attached_pic int }
		}
	}
	if err != nil || json.Unmarshal(out, &r) != nil {
		return mediaInfo{HasVideo: true} // не смогли узнать — пробуем перекодировать
	}
	var mi mediaInfo
	mi.Duration, _ = strconv.ParseFloat(r.Format.Duration, 64)
	bps, _ := strconv.ParseFloat(r.Format.Bit_rate, 64)
	mi.Kbps = int(bps / 1000)
	for _, s := range r.Streams {
		if s.Codec_type == "video" && s.Disposition.Attached_pic == 0 && !mi.HasVideo {
			mi.HasVideo, mi.Codec = true, s.Codec_name
		}
	}
	return mi
}

// tvLimitKbps — потолок битрейта видео: результат влезает в MAX_FILESIZE_MB.
func (c *Config) tvLimitKbps(duration float64) int {
	if duration <= 0 {
		return tvMaxKbps
	}
	kbps := int(float64(c.MaxFilesizeMB)*8192*0.9/duration) - tvAudioKbps
	return max(tvMinKbps, min(tvMaxKbps, kbps))
}

// tvTargetKbps — средний битрейт для видеоядра. У него нет режима «постоянное
// качество» уровня CRF, поэтому берём от битрейта исходника с запасом: H.264
// видеоядра хуже сжимает, а AV1/VP9 на входе — экономнее H.264. Большой запас
// тоже вреден: файл растёт, и человек дольше его скачивает. При 1,2 сходство с
// исходником (SSIM) — 0,987 против 0,992 у прежнего libx264.
func tvTargetKbps(mi mediaInfo, limit int) int {
	if mi.Kbps <= 0 {
		return min(limit, 2500)
	}
	k := 1.2
	switch mi.Codec {
	case "h264", "mpeg4", "mpeg2video":
	default:
		k = 2
	}
	video := max(mi.Kbps-128, mi.Kbps/2) // без звука
	return min(limit, max(600, int(float64(video)*k)))
}

const tvScale = "scale='min(iw,if(gt(iw,ih),1280,720))':'min(ih,if(gt(iw,ih),720,1280))'" +
	":force_original_aspect_ratio=decrease:force_divisible_by=2"

func tvArgs(src, dst, device string, target, limit int) []string {
	k := func(n int) string { return strconv.Itoa(n) + "k" }
	a := []string{"-nostdin", "-v", "error", "-y"}
	if device != "" {
		a = append(a, "-vaapi_device", device)
	}
	a = append(a, "-i", src, "-map", "0:v:0", "-map", "0:a:0?", "-sn", "-dn")
	if device != "" {
		a = append(a, "-vf", tvScale+",format=nv12,hwupload",
			"-c:v", "h264_vaapi", "-profile:v", "high", "-level:v", "40", "-bf", "0",
			"-rc_mode", "VBR", "-b:v", k(target), "-maxrate", k(limit), "-bufsize", k(2*limit),
			"-async_depth", "4")
	} else {
		a = append(a, "-vf", tvScale+",format=yuv420p",
			"-c:v", "libx264", "-profile:v", "high", "-level:v", "4.0",
			"-preset", "veryfast", "-crf", "22", "-maxrate", k(limit), "-bufsize", k(2*limit))
	}
	return append(a, "-c:a", "aac", "-b:a", k(tvAudioKbps), "-ar", "48000", "-ac", "2",
		"-progress", "pipe:1", "-nostats", dst)
}

func (c *Config) vaapiReady() bool {
	if c.VAAPIDevice == "" {
		return false
	}
	f, err := os.OpenFile(c.VAAPIDevice, os.O_RDWR, 0)
	if err != nil {
		return false
	}
	f.Close()
	return true
}

// transcodeTV перекодирует готовый файл. Файл без видео остаётся как есть.
func (m *Manager) transcodeTV(t *Task, r jobResult) jobResult {
	src := m.safePath(r.Filename)
	if src == "" {
		return r // finish скажет «файл не найден»
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-t.cancelCh:
			cancel()
		case <-ctx.Done():
		}
	}()

	phase := func(p string) {
		m.update(t, func() {
			if t.cancelled == notCancelled {
				zero := 0.0
				t.Status, t.Phase, t.Percent, t.Speed, t.ETA = "processing", p, &zero, nil, nil
			}
		})
	}
	select {
	case m.tvSlots <- struct{}{}:
	default:
		phase("tv_wait")
		select {
		case m.tvSlots <- struct{}{}:
		case <-ctx.Done():
			return jobResult{Status: "cancelled", Metrics: r.Metrics}
		}
	}
	defer func() { <-m.tvSlots }()
	phase("tv")

	mi := probeMedia(ctx, src)
	if !mi.HasVideo {
		return r
	}
	limit := m.c.tvLimitKbps(mi.Duration)
	out := strings.TrimSuffix(r.Filename, filepath.Ext(r.Filename)) + ".tv.mkv"
	dst := filepath.Join(m.c.DownloadDir, out)
	devices := []string{""}
	if m.c.vaapiReady() {
		devices = []string{m.c.VAAPIDevice, ""}
	}
	for _, dev := range devices {
		start := time.Now()
		ok := m.runFFmpeg(ctx, t, mi.Duration, tvArgs(src, dst, dev, tvTargetKbps(mi, limit), limit))
		if ctx.Err() != nil {
			return jobResult{Status: "cancelled", Metrics: r.Metrics}
		}
		if st, err := os.Stat(dst); ok && err == nil && st.Size() > 0 {
			took := time.Since(start).Seconds()
			by := "видеоядро"
			if dev == "" {
				by = "процессор"
			}
			log.Printf("[tv] %s: %.0f с видео за %.0f с (в %.1f раза быстрее просмотра)",
				by, mi.Duration, took, mi.Duration/math.Max(took, 0.1))
			_ = os.Remove(src)
			r.Filename = out
			return r
		}
		_ = os.Remove(dst)
		if dev != "" {
			log.Print("[tv] видеоядро не справилось — перекодирует процессор")
			phase("tv")
		}
	}
	return jobResult{Status: "error", Error: "Не удалось подготовить файл для телевизора", Metrics: r.Metrics}
}

// runFFmpeg — один прогон с прогрессом. false — ошибка, зависание или отмена.
func (m *Manager) runFFmpeg(ctx context.Context, t *Task, duration float64, args []string) bool {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	cmd := exec.CommandContext(ctx, "ffmpeg", args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdout, err := cmd.StdoutPipe()
	if err != nil || cmd.Start() != nil {
		return false
	}
	watchdog := time.AfterFunc(tvSilence, cancel)
	defer watchdog.Stop()
	start, sent, lastOut := time.Now(), time.Time{}, int64(-1)
	sc := bufio.NewScanner(stdout)
	for sc.Scan() {
		key, val, _ := strings.Cut(strings.TrimSpace(sc.Text()), "=")
		if key != "out_time_us" {
			continue
		}
		us, err := strconv.ParseInt(val, 10, 64)
		if err != nil || us <= lastOut {
			continue
		}
		lastOut = us
		watchdog.Reset(tvSilence)
		if duration <= 0 || time.Since(sent) < 500*time.Millisecond {
			continue
		}
		sent = time.Now()
		done := min(float64(us)/1e6/duration, 0.99)
		pct := math.Round(done*1000) / 10
		m.update(t, func() {
			t.Percent = &pct
			if done > 0.01 {
				eta := int64(time.Since(start).Seconds() * (1 - done) / done)
				t.ETA = &eta
			}
		})
	}
	return cmd.Wait() == nil
}
