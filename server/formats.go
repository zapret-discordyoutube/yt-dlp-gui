package main

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"sort"
	"strings"
)

// Пресеты формата. Клиент НЕ может передать произвольные опции yt-dlp: всё
// строится из фиксированного перечня (вид, высота, кодек).

var heightSet = set("2160", "1440", "1080", "720", "480", "360")

// Код языка дорожки уходит внутрь селектора yt-dlp, поэтому проверка строгая.
var langRe = regexp.MustCompile(`^[A-Za-z]{2,3}(-[A-Za-z]{2,8})?$`)

type acodecPreset struct{ codec, label string }
type vcodecPreset struct{ filter, container, label string }

var acodecs = map[string]acodecPreset{
	"best": {"best", "Оригинал"},
	"mp3":  {"mp3", "MP3"},
	"aac":  {"aac", "AAC"},
	"opus": {"opus", "Opus"},
}

// Фильтры yt-dlp регистрозависимы, а сайты отдают и avc1, и AVC1 — отсюда
// локальная флаг-группа (?i:...). VP9 приходит и как vp9, и как vp09.
var vcodecs = map[string]vcodecPreset{
	"auto": {"", "mp4", "Все кодеки"},
	"h264": {"[vcodec~='(?i:^(avc1|h264))']", "mp4", "H.264"},
	"av1":  {"[vcodec~='(?i:^av01)']", "mp4", "AV1"},
	"vp9":  {"[vcodec~='(?i:^vp0?9)']", "webm", "VP9"},
}

var videoAudio = map[string]acodecPreset{
	"auto": {"", "Все кодеки"},
	"aac":  {"[acodec~='(?i:^mp4a)']", "AAC"},
	"opus": {"[acodec~='(?i:^opus)']", "Opus"},
}

// Запас под звук при отборе видео по размеру: лимит — на файл целиком, а
// фильтры yt-dlp видят дорожки по отдельности.
const audioReserveKbps = 192

// Флаги исполнителю внутри extra (jobrunner).
const (
	splitKey      = "ytg_split"
	postImagesKey = "ytg_post_images"
	tvMaxHeight   = "720"
)

type extraOpts map[string]any

type formatChoice struct {
	Kind, Height, ACodec, VCodec, VAudio, ALang string
	Portrait                                    bool
	Duration                                    float64 // 0 — неизвестна
	SizeCap                                     bool
}

// sizeFilter — «видео влезет в MAX_FILESIZE_MB вместе со звуком». Размер у
// формата бывает точным, примерным или только битрейтом — ограничиваем все
// три; '?' не выбрасывает форматы без этих данных.
func (c *Config) sizeFilter(duration float64) string {
	d := duration
	if d == 0 {
		d = float64(c.MaxDurationSec)
	}
	limit := float64(c.MaxFilesizeMB) * 1024 * 1024
	limitCap := int64((limit - d*audioReserveKbps*125) * 0.97)
	if limitCap <= 0 {
		return ""
	}
	f := fmt.Sprintf("[filesize<?%d][filesize_approx<?%d]", limitCap, limitCap)
	if duration != 0 {
		f += fmt.Sprintf("[tbr<?%d]", int64(float64(limitCap)/125/duration))
	}
	return f
}

func (c *Config) buildFormat(q formatChoice) (string, extraOpts, string, error) {
	alang := strings.TrimSpace(q.ALang)
	langF := ""
	if alang != "" {
		if !langRe.MatchString(alang) {
			return "", nil, "", errors.New("unknown_lang")
		}
		langF = "[language=" + alang + "]"
	}
	switch q.Kind {
	case "audio":
		a, ok := acodecs[q.ACodec]
		if !ok {
			return "", nil, "", errors.New("unknown_acodec")
		}
		pp := map[string]any{"key": "FFmpegExtractAudio", "preferredcodec": a.codec}
		if a.codec != "best" {
			pp["preferredquality"] = "192"
		}
		// Дорожка в том же кодеке, что и цель: тогда поток копируется, а не
		// пережимается. Для MP3 это невозможно: источники его не отдают.
		var sel string
		switch q.ACodec {
		case "aac":
			sel = "bestaudio" + langF + "[acodec^=mp4a]/bestaudio" + langF + "/bestaudio/best"
		case "opus":
			sel = "bestaudio" + langF + "[acodec^=opus]/bestaudio" + langF + "/bestaudio/best"
		default:
			sel = "bestaudio" + langF + "/bestaudio/best"
		}
		extra := extraOpts{"postprocessors": []map[string]any{pp}}
		if q.ACodec == "mp3" {
			// Проводник Windows показывает обложку MP3 только у ID3v2.3.
			extra["postprocessor_args"] = map[string]any{"default": []string{"-id3v2_version", "3"}}
		}
		label := a.label
		if alang != "" {
			label += " · " + alang
		}
		return sel, extra, label, nil

	case "video":
		v, ok := vcodecs[q.VCodec]
		if !ok {
			return "", nil, "", errors.New("unknown_vcodec")
		}
		a, ok := videoAudio[q.VAudio]
		if !ok {
			return "", nil, "", errors.New("unknown_vaudio")
		}
		hf, hl := "", "Авто"
		if q.Height != "auto" {
			if !heightSet[q.Height] {
				return "", nil, "", errors.New("unknown_height")
			}
			// У вертикального видео «1080p» — это ширина.
			side := "height"
			if q.Portrait {
				side = "width"
			}
			hf, hl = "["+side+"<=?"+q.Height+"]", q.Height+"p"
		}
		var sel []string
		add := func(s string) {
			if !slices.Contains(sel, s) {
				sel = append(sel, s)
			}
		}
		// Каскад: от точного совпадения к послаблениям, сначала в пределах
		// лимита размера, затем без него.
		steps := func(sf string) {
			vs := "bv*" + hf + v.filter + sf
			if langF != "" || a.codec != "" {
				add(vs + "+ba" + langF + a.codec)
			}
			if langF != "" {
				add(vs + "+ba" + langF)
			}
			add(vs + "+ba")
			if v.filter != "" {
				add("bv*" + hf + sf + "+ba")
				add("best" + hf + v.filter + sf)
			}
			add("best" + hf + sf)
		}
		if q.SizeCap {
			if sf := c.sizeFilter(q.Duration); sf != "" {
				steps(sf)
			}
		}
		steps("")
		if hf != "" {
			add("worst")
		} else {
			add("best")
		}
		parts := []string{hl, v.label}
		if q.VAudio != "auto" {
			parts = append(parts, a.label)
		}
		if alang != "" {
			parts = append(parts, alang)
		}
		return strings.Join(sel, "/"), extraOpts{"merge_output_format": v.container},
			strings.Join(parts, " · "), nil
	}
	return "", nil, "", errors.New("unknown_kind")
}

var mergeContainers = set("mp4", "webm", "mkv", "mov")

// Только идентификаторы (и связка через '+'), никакого синтаксиса селекторов.
var formatIDRe = regexp.MustCompile(`^[A-Za-z0-9_\-.=:@~]{1,64}(\+[A-Za-z0-9_\-.=:@~]{1,64})?$`)

// Ключевые слова селектора под видом идентификатора: 'all' заставлял yt-dlp
// скачать все дорожки сразу.
var formatKeywords = set("all", "mergeall", "best", "worst", "b", "w",
	"bestvideo", "worstvideo", "bv", "wv", "bestaudio", "worstaudio", "ba", "wa",
	"bestvideo*", "bv*", "b*")

func buildFromFormatID(formatID, container string) (string, extraOpts, string, error) {
	fid := strings.TrimSpace(formatID)
	if !formatIDRe.MatchString(fid) {
		return "", nil, "", errors.New("bad_format_id")
	}
	for _, part := range strings.Split(fid, "+") {
		if formatKeywords[strings.ToLower(part)] {
			return "", nil, "", errors.New("bad_format_id")
		}
	}
	extra := extraOpts{}
	if strings.Contains(fid, "+") {
		// mkv принимает любое сочетание кодеков — безопасный выбор.
		if !mergeContainers[container] {
			container = "mkv"
		}
		extra["merge_output_format"] = container
	}
	return fid, extra, "формат " + fid, nil
}

// Постобработка: строгий белый список булевых флагов.
var featureKeys = []struct{ key, label string }{
	{"embed_subs", "субтитры"},
	{"embed_thumbnail", "обложка"},
	{"write_thumbnail", "обложка-файл"},
	{"write_description", "описание"},
	{"embed_metadata", "метаданные"},
	{"embed_chapters", "главы"},
	{"sponsorblock", "без рекламы"},
	{"no_merge", "без склейки"},
}

// Порядок постпроцессоров, как у самого yt-dlp: обложка — последней, иначе
// ffmpeg падает, перепаковывая аудио с огромным тегом картинки.
var ppOrder = map[string]int{"FFmpegExtractAudio": 0, "FFmpegVideoRemuxer": 1, "SponsorBlock": 2,
	"ModifyChapters": 3, "FFmpegMetadata": 4, "FFmpegEmbedSubtitle": 5, "EmbedThumbnail": 6}

func applyFeatures(sel string, in extraOpts, f map[string]bool, kind string) (string, extraOpts, string, bool) {
	if len(f) == 0 {
		return sel, in, "", false
	}
	extra := extraOpts{}
	for k, v := range in {
		extra[k] = v
	}
	var pps []map[string]any
	if old, ok := extra["postprocessors"].([]map[string]any); ok {
		pps = slices.Clone(old)
	}
	isAudio := kind == "audio"

	if f["embed_subs"] && !isAudio {
		extra["writesubtitles"] = true
		extra["subtitleslangs"] = []string{"all", "-live_chat"}
		pps = append(pps, map[string]any{"key": "FFmpegEmbedSubtitle", "already_have_subtitle": false})
	}
	if f["embed_thumbnail"] {
		extra["writethumbnail"] = true
		pps = append(pps, map[string]any{"key": "EmbedThumbnail",
			"already_have_thumbnail": f["write_thumbnail"]})
		// В webm обложку не встроить: склейка в mkv, готовый webm — в mkv.
		if !isAudio {
			if extra["merge_output_format"] == "webm" {
				extra["merge_output_format"] = "mkv"
			}
			pps = append(pps, map[string]any{"key": "FFmpegVideoRemuxer", "preferedformat": "webm>mkv"})
		}
	}
	if f["embed_metadata"] || f["embed_chapters"] {
		var chapters any
		if f["embed_chapters"] {
			chapters = true
		}
		pps = append(pps, map[string]any{"key": "FFmpegMetadata",
			"add_metadata": f["embed_metadata"], "add_chapters": chapters})
	}
	if f["sponsorblock"] {
		pps = append(pps,
			map[string]any{"key": "SponsorBlock", "categories": []string{"sponsor"},
				"api": "https://sponsor.ajay.app"},
			map[string]any{"key": "ModifyChapters", "remove_sponsor_segments": []string{"sponsor"}})
	}
	if f["write_thumbnail"] {
		extra["writethumbnail"] = true
	}
	if f["write_description"] {
		extra["writedescription"] = true
	}
	// Не объединять: явная связка a+b — через запятую; в каскаде запятая
	// сломала бы запасные варианты, поэтому там — флаг исполнителю.
	if f["no_merge"] && strings.Contains(sel, "+") {
		if !strings.Contains(sel, "/") {
			sel = strings.ReplaceAll(sel, "+", ",")
		} else {
			extra[splitKey] = true
		}
		delete(extra, "merge_output_format")
	}
	if len(pps) > 0 {
		rank := func(pp map[string]any) int {
			if n, ok := ppOrder[pp["key"].(string)]; ok {
				return n
			}
			return -1
		}
		sort.SliceStable(pps, func(i, j int) bool { return rank(pps[i]) < rank(pps[j]) })
		extra["postprocessors"] = pps
	}
	var labels []string
	for _, k := range featureKeys {
		if f[k.key] {
			labels = append(labels, k.label)
		}
	}
	bundle := f["write_thumbnail"] || f["write_description"] || f["no_merge"]
	return sel, extra, strings.Join(labels, ", "), bundle
}

// --- отрезок ---

type clipRange struct {
	Start float64  `json:"start"`
	End   *float64 `json:"end"` // nil — до конца
}

var timecodeRe = regexp.MustCompile(`^\d{1,3}(:[0-5]?\d){0,2}(\.\d{1,3})?$`)

func parseTimecode(s string) (float64, bool) {
	s = strings.TrimSpace(s)
	if !timecodeRe.MatchString(s) {
		return 0, false
	}
	sec := 0.0
	for _, part := range strings.Split(s, ":") {
		var v float64
		if _, err := fmt.Sscanf(part, "%g", &v); err != nil {
			return 0, false
		}
		sec = sec*60 + v
	}
	return sec, true
}

func parseClip(from, to string) (*clipRange, error) {
	start, okS := parseTimecode(from)
	end, okE := parseTimecode(to)
	if !okS && !okE {
		return nil, nil
	}
	c := &clipRange{Start: start}
	if okE {
		if end <= start {
			return nil, errors.New("bad_clip")
		}
		c.End = &end
	}
	return c, nil
}

func (c clipRange) label() string {
	t := func(x float64) string {
		n := int(math.Floor(x))
		if n >= 3600 {
			return fmt.Sprintf("%d:%02d:%02d", n/3600, n%3600/60, n%60)
		}
		return fmt.Sprintf("%d:%02d", n/60, n%60)
	}
	end := "конец"
	if c.End != nil {
		end = t(*c.End)
	}
	return t(c.Start) + "–" + end
}

// --- имена файлов ---

var (
	badNameRe = regexp.MustCompile("[\\\\/:*?\"<>|\\x00-\\x1f]")
	spacesRe  = regexp.MustCompile(`[\s\p{Z}]+`)
)

// prettyFilename — имя, которое увидит пользователь: кириллицу сохраняем,
// убираем только то, что ломает файловые системы.
func prettyFilename(title, ext string) string {
	name := strings.TrimSpace(title)
	name = badNameRe.ReplaceAllString(name, "")
	name = strings.Trim(spacesRe.ReplaceAllString(name, " "), " .")
	if name == "" {
		name = "видео"
	}
	if r := []rune(name); len(r) > 120 {
		name = string(r[:120])
	}
	return name + ext
}
