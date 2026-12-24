package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

// MP3 на всех ядрах. LAME кодирует в один поток (около 80 с звука за секунду),
// и часовая запись занимала почти минуту. Здесь один ffmpeg разжимает звук, а
// куски по 30 с кодируют несколько, и готовые кадры складываются подряд.
//
// Стыки бесшовные: куски режутся по границам кадров (1152 отсчёта), каждый
// начинается на mp3Lead кадров раньше — кодировщик успевает «разогнаться», — и
// эти лишние кадры выбрасываются. Резервуар битов выключен, поэтому кадры не
// ссылаются на соседей. Заголовок с длительностью допишет yt-dlp, встраивая
// метаданные.
const (
	mp3Frame   = 1152
	mp3Chunk   = 30 // секунд звука в куске
	mp3Lead    = 24 // кадров разгона
	mp3Bitrate = "192k"
	mp3MinSec  = 45 // короче — кодировать кусками незачем
)

var errMP3Unsupported = errors.New("не берёмся")

type mp3Job struct {
	index int
	skip  int // кадров разгона в начале
	keep  int // кадров оставить; -1 — все до конца
	pcm   []byte
}

func (j *jobFetches) mp3(q fetchRequest) {
	src, dst := j.m.safePath(q.Src), filepath.Join(j.m.c.DownloadDir, filepath.Base(q.Dst))
	start := time.Now()
	err := errMP3Unsupported
	if src != "" && fileOwner(q.Src) == j.t.ID && fileOwner(q.Dst) == j.t.ID {
		err = encodeMP3(j.ctx, src, dst, j.m.c.MP3Workers, func(done float64) {
			j.m.update(j.t, func() {
				if j.t.cancelled == notCancelled && j.t.Status == "processing" && j.t.Playlist == 0 {
					pct := math.Round(done*1000) / 10
					j.t.Phase, j.t.Percent = "audio", &pct
					j.t.noteWork(timeNow())
				}
			})
		})
	}
	if err != nil {
		_ = os.Remove(dst)
		if !errors.Is(err, errMP3Unsupported) && j.ctx.Err() == nil {
			log.Printf("[mp3] кусками не вышло, кодирует ffmpeg целиком: %v", err)
		}
		j.reply(fetchReply{Batch: q.Batch, Unsupported: true})
		return
	}
	log.Printf("[mp3] готово за %.1f с", time.Since(start).Seconds())
	j.reply(fetchReply{Batch: q.Batch, OK: true})
}

type audioInfo struct {
	rate, channels int
	duration       float64
}

func probeAudio(ctx context.Context, path string) (a audioInfo, err error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ffprobe", "-v", "error", "-select_streams", "a:0", "-show_entries",
		"stream=sample_rate,channels:format=duration", "-of", "json", path).Output()
	if err != nil {
		return a, err
	}
	var d struct {
		Streams []struct {
			Rate     string `json:"sample_rate"`
			Channels int    `json:"channels"`
		} `json:"streams"`
		Format struct {
			Duration string `json:"duration"`
		} `json:"format"`
	}
	if err = json.Unmarshal(out, &d); err != nil || len(d.Streams) == 0 {
		return a, errMP3Unsupported
	}
	a.rate, _ = strconv.Atoi(d.Streams[0].Rate)
	a.channels = d.Streams[0].Channels
	a.duration, _ = strconv.ParseFloat(d.Format.Duration, 64)
	return a, nil
}

func encodeMP3(ctx context.Context, src, dst string, workers int, progress func(done float64)) error {
	info, err := probeAudio(ctx, src)
	if err != nil {
		return err
	}
	if (info.rate != 44100 && info.rate != 48000) || info.channels < 1 || info.channels > 2 ||
		info.duration < mp3MinSec || workers < 2 {
		return errMP3Unsupported
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	rate, ch := strconv.Itoa(info.rate), strconv.Itoa(info.channels)
	dec := exec.CommandContext(ctx, "ffmpeg", "-nostdin", "-v", "error", "-i", src, "-map", "0:a:0",
		"-ar", rate, "-ac", ch, "-f", "f32le", "pipe:1")
	pcm, err := dec.StdoutPipe()
	if err != nil {
		return err
	}
	if err = dec.Start(); err != nil {
		return err
	}
	defer func() { cancel(); _ = dec.Wait() }()

	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer out.Close()

	jobs := make(chan mp3Job)
	results := make(chan struct {
		mp3Job
		data []byte
		err  error
	})
	// Готовых, но ещё не записанных кусков не больше двух на кодировщик.
	slots := make(chan struct{}, 2*workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for q := range jobs {
				data, err := encodeChunk(ctx, q, rate, ch)
				q.pcm = nil
				select {
				case results <- struct {
					mp3Job
					data []byte
					err  error
				}{q, data, err}:
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	readErr := make(chan error, 1)
	go func() {
		defer close(jobs)
		readErr <- cutPCM(ctx, pcm, info, slots, jobs)
	}()
	go func() { wg.Wait(); close(results) }()

	w := bufio.NewWriterSize(out, 1<<20)
	ready, next := map[int][]byte{}, 0
	total := math.Max(1, info.duration/mp3Chunk)
	for r := range results {
		if r.err != nil {
			return r.err
		}
		ready[r.index] = r.data
		for data, ok := ready[next]; ok; data, ok = ready[next] {
			if _, err := w.Write(data); err != nil {
				return err
			}
			delete(ready, next)
			next++
			<-slots
			progress(math.Min(0.99, float64(next)/total))
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := <-readErr; err != nil {
		return err
	}
	// Конец потока — ещё не конец записи: ffmpeg мог упасть на середине.
	if err := dec.Wait(); err != nil {
		return fmt.Errorf("звук прочитан не полностью: %w", err)
	}
	if next == 0 {
		return errMP3Unsupported
	}
	if err := w.Flush(); err != nil {
		return err
	}
	return out.Close()
}

// cutPCM режет поток отсчётов на куски по границам кадров, с разгоном.
func cutPCM(ctx context.Context, pcm io.Reader, info audioInfo, slots chan struct{}, jobs chan<- mp3Job) error {
	frame := mp3Frame * 4 * info.channels
	frames := mp3Chunk * info.rate / mp3Frame
	var lead []byte
	r := bufio.NewReaderSize(pcm, 1<<20)
	for i := 0; ; i++ {
		body := make([]byte, frames*frame)
		n, err := io.ReadFull(r, body)
		last := err != nil
		if last && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
			return err
		}
		if !last { // ровно на границе? тогда этот кусок и есть последний
			_, perr := r.Peek(1)
			last = errors.Is(perr, io.EOF)
		}
		if n == 0 && i > 0 {
			return nil
		}
		q := mp3Job{index: i, skip: len(lead) / frame, keep: frames, pcm: append(append([]byte(nil), lead...), body[:n]...)}
		if last {
			q.keep = -1
		} else {
			lead = append([]byte(nil), body[n-mp3Lead*frame:n]...)
			// Кодировщику нужен и взгляд вперёд: последние кадры куска
			// выходят после нескольких следующих отсчётов.
			tail, _ := r.Peek(3 * frame)
			q.pcm = append(q.pcm, tail...)
		}
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case jobs <- q:
		case <-ctx.Done():
			return ctx.Err()
		}
		if last {
			return nil
		}
	}
}

func encodeChunk(ctx context.Context, q mp3Job, rate, ch string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "ffmpeg", "-v", "error", "-f", "f32le", "-ar", rate, "-ac", ch, "-i", "pipe:0",
		"-c:a", "libmp3lame", "-b:a", mp3Bitrate, "-reservoir", "0", "-write_xing", "0", "-id3v2_version", "0",
		"-f", "mp3", "pipe:1")
	cmd.Stdin = bytes.NewReader(q.pcm)
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("кусок %d: %w", q.index, err)
	}
	return mp3Frames(out, q.skip, q.keep)
}

var mp3Rates = [4]int{44100, 48000, 32000, 0}
var mp3Bitrates = [16]int{0, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320, 0}

// mp3Frames вырезает кадры MPEG-1 Layer III: пропустить skip, взять keep.
func mp3Frames(b []byte, skip, keep int) ([]byte, error) {
	from, pos, n := -1, 0, 0
	for ; pos+4 <= len(b); n++ {
		h := binary.BigEndian.Uint32(b[pos:])
		if h>>17 != 0x7ffd { // 11 бит синхронизации, MPEG-1, Layer III
			return nil, fmt.Errorf("кадр %d: не MP3", n)
		}
		br, sr := mp3Bitrates[h>>12&15], mp3Rates[h>>10&3]
		if br == 0 || sr == 0 {
			return nil, fmt.Errorf("кадр %d: негодный заголовок", n)
		}
		if n == skip {
			from = pos
		}
		if keep >= 0 && n == skip+keep {
			return b[from:pos], nil
		}
		pos += 144*br*1000/sr + int(h>>9&1)
	}
	if from < 0 || (keep >= 0 && n < skip+keep) {
		return nil, fmt.Errorf("кадров %d, нужно %d+%d", n, skip, keep)
	}
	return b[from:min(pos, len(b))], nil
}
