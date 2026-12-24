package main

import (
	"context"
	"encoding/binary"
	"math"
	"os/exec"
	"path/filepath"
	"testing"
)

func pcmOf(t *testing.T, path string) []float64 {
	t.Helper()
	out, err := exec.Command("ffmpeg", "-v", "error", "-i", path, "-f", "f32le", "-ac", "1", "pipe:1").Output()
	if err != nil {
		t.Fatal(err)
	}
	v := make([]float64, len(out)/4)
	for i := range v {
		v[i] = float64(math.Float32frombits(binary.LittleEndian.Uint32(out[4*i:])))
	}
	return v
}

// Кодирование кусками неотличимо от обычного: та же длина, и ни на одном стыке
// нет щелчка.
func TestMP3ChunksJoinSeamlessly(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("нужен ffmpeg")
	}
	dir := t.TempDir()
	src, whole, chunked := filepath.Join(dir, "s.flac"), filepath.Join(dir, "w.mp3"), filepath.Join(dir, "c.mp3")
	run := func(args ...string) {
		if out, err := exec.Command("ffmpeg", append([]string{"-v", "error", "-y"}, args...)...).CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
	}
	// Плавно меняющийся тон: щелчок на стыке был бы виден сразу.
	run("-f", "lavfi", "-i", "aevalsrc=0.4*sin(2*PI*(220+t)*t)+0.2*sin(2*PI*1310*t):s=48000:d=100.3", "-ac", "2", src)
	run("-i", src, "-c:a", "libmp3lame", "-b:a", mp3Bitrate, "-reservoir", "0", "-write_xing", "0", "-id3v2_version", "0", whole)
	steps := 0
	if err := encodeMP3(context.Background(), src, chunked, 3, func(float64) { steps++ }); err != nil {
		t.Fatal(err)
	}
	a, b := pcmOf(t, whole), pcmOf(t, chunked)
	if len(a) != len(b) {
		t.Fatalf("длина %d вместо %d отсчётов", len(b), len(a))
	}
	worst := 0.0
	for i := 0; i+480 < len(a); i += 480 {
		sum := 0.0
		for k := i; k < i+480; k++ {
			sum += (a[k] - b[k]) * (a[k] - b[k])
		}
		worst = max(worst, math.Sqrt(sum/480))
	}
	if worst > 0.01 { // сам тон — 0,3; щелчок дал бы десятые доли
		t.Errorf("отличие от обычного кодирования: %.4f", worst)
	}
	if steps != 4 {
		t.Errorf("шагов прогресса %d", steps)
	}
	if err := encodeMP3(context.Background(), src, chunked, 1, func(float64) {}); err != errMP3Unsupported {
		t.Errorf("одно ядро: %v", err)
	}
}

func TestMP3FramesRejectsGarbage(t *testing.T) {
	if _, err := mp3Frames([]byte("это не mp3, а просто текст"), 0, -1); err == nil {
		t.Error("мусор принят за кадры")
	}
	if _, err := mp3Frames(nil, 0, 5); err == nil {
		t.Error("пустой кусок принят")
	}
}
