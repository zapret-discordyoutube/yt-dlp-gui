package main

import (
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Config — настройки сервиса. Имена переменных и значения по умолчанию те же,
// что у config.py: исполнители на Python читают то же окружение.
type Config struct {
	BaseDir, DownloadDir, DataDir, Python string
	Bind                                  []string

	MaxConcurrent, QueueMax, TasksMax                            int
	StallSec, ProcessingTimeoutSec, CancelGraceSec               int
	MaxFilesizeMB, PlaylistMax, MaxDurationSec                   int
	DiskQuotaMB, MinFreeDiskMB, EvictMinAgeSec                   int
	DeleteAfterServe                                             bool
	ServedGraceSec, JanitorIntervalSec                           int
	FileTTLMinutes, TaskTTLMinutes, StuckTaskSec                 int
	RateWindowSec, RateMaxInfo, RateMaxDownload                  int
	TrustProxy                                                   bool
	SSEMaxSeconds                                                int
	FeedEnabled                                                  bool
	FeedPageSize                                                 int
	EventRetentionDays, FeedRetentionDays                        int
	DailyRetentionDays, PerfRetentionDays                        int
	YTSourceIP, Proxy, EgressProxy                               string
	YTReachCheck                                                 bool
	LinksURL                                                     string
	WarmJobs, ProbeWorkers, ProbeRecycle, TVParallel, MP3Workers int
	VAAPIDevice                                                  string
}

func envStr(k, d string) string {
	if v, ok := os.LookupEnv(k); ok {
		return strings.TrimSpace(v)
	}
	return d
}

func envInt(k string, d int) int {
	v, ok := os.LookupEnv(k)
	if !ok {
		return d
	}
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		log.Fatalf("%s: нужно целое число", k)
	}
	return n
}

func envBool(k string, d bool) bool {
	v, ok := os.LookupEnv(k)
	if !ok {
		return d
	}
	return strings.TrimSpace(v) == "1"
}

func loadConfig() *Config {
	wd, err := os.Getwd()
	if err != nil {
		log.Fatal(err)
	}
	base := envStr("YTG_BASE_DIR", wd)
	c := &Config{
		BaseDir:     base,
		DownloadDir: envStr("YTG_DOWNLOAD_DIR", filepath.Join(base, "downloads")),
		DataDir:     envStr("YTG_DATA_DIR", filepath.Join(base, "data")),
		Python:      envStr("YTG_PYTHON", filepath.Join(base, ".venv", "bin", "python")),

		MaxConcurrent: envInt("YTG_MAX_CONCURRENT", 3),
		QueueMax:      envInt("YTG_QUEUE_MAX", 50),
		TasksMax:      envInt("YTG_TASKS_MAX", 500),

		StallSec:             envInt("YTG_STALL_SEC", 180),
		ProcessingTimeoutSec: envInt("YTG_PROCESSING_TIMEOUT_SEC", 3600),
		CancelGraceSec:       envInt("YTG_CANCEL_GRACE_SEC", 15),

		MaxFilesizeMB:  envInt("YTG_MAX_FILESIZE_MB", 2048),
		PlaylistMax:    envInt("YTG_PLAYLIST_DL_MAX", 50),
		MaxDurationSec: envInt("YTG_MAX_DURATION_SEC", 4*3600),
		DiskQuotaMB:    envInt("YTG_DISK_QUOTA_MB", 5120),
		MinFreeDiskMB:  envInt("YTG_MIN_FREE_DISK_MB", 10240),
		EvictMinAgeSec: envInt("YTG_EVICT_MIN_AGE_SEC", 300),

		DeleteAfterServe:   envBool("YTG_DELETE_AFTER_SERVE", true),
		ServedGraceSec:     envInt("YTG_SERVED_GRACE_SEC", 1800),
		JanitorIntervalSec: envInt("YTG_JANITOR_INTERVAL_SEC", 30),
		FileTTLMinutes:     envInt("YTG_FILE_TTL_MINUTES", 120),
		TaskTTLMinutes:     envInt("YTG_TASK_TTL_MINUTES", 240),
		StuckTaskSec:       envInt("YTG_STUCK_TASK_SEC", 8*3600),

		RateWindowSec:   envInt("YTG_RATE_WINDOW_SEC", 60),
		RateMaxInfo:     envInt("YTG_RATE_MAX_INFO", 20),
		RateMaxDownload: envInt("YTG_RATE_MAX_DOWNLOAD", 6),
		TrustProxy:      envBool("YTG_TRUST_PROXY", true),
		SSEMaxSeconds:   envInt("YTG_SSE_MAX_SECONDS", 900),

		FeedEnabled:        envBool("YTG_FEED_ENABLED", true),
		FeedPageSize:       envInt("YTG_FEED_PAGE_SIZE", 50),
		EventRetentionDays: envInt("YTG_EVENT_RETENTION_DAYS", 365),
		FeedRetentionDays:  envInt("YTG_FEED_RETENTION_DAYS", 365),
		DailyRetentionDays: envInt("YTG_DAILY_RETENTION_DAYS", 730),
		PerfRetentionDays:  envInt("YTG_PERF_RETENTION_DAYS", 30),

		YTSourceIP:   envStr("YTG_YT_SOURCE_IP", ""),
		Proxy:        envStr("YTG_PROXY", ""),
		EgressProxy:  envStr("YTG_EGRESS_PROXY", ""),
		YTReachCheck: envBool("YTG_YT_REACH_CHECK", true),
		LinksURL:     envStr("YTG_LINKS_URL", "https://wiki3.zapret.moe/_sites/links.json"),

		// Сколько исполнителей держать запущенными заранее: импорт yt-dlp —
		// 0,4-0,5 с, и без запаса их платила бы каждая загрузка.
		WarmJobs:     envInt("YTG_WARM_JOBS", 3),
		ProbeWorkers: envInt("YTG_PROBE_WORKERS", 2),
		// После стольких разборов процесс разбора заменяется новым: память
		// Python за недели работы только росла.
		ProbeRecycle: envInt("YTG_PROBE_RECYCLE", 500),
		// Одновременных перекодирований «для ТВ»; остальные ждут. Видеоблок
		// один, и больше задач его не ускорят. Отдавать лишние процессору
		// пробовали: он отбирал ядра у чтения исходников, и партия шла дольше.
		TVParallel: envInt("YTG_TV_PARALLEL", 2),
		// Ядер на кодирование MP3 (mp3.go); 1 — одним потоком, как в yt-dlp.
		MP3Workers: envInt("YTG_MP3_WORKERS", 8),
		// Видеоядро для «для ТВ». Пусто — всегда процессор (libx264).
		VAAPIDevice: envStr("YTG_VAAPI_DEVICE", "/dev/dri/renderD128"),
	}
	if b := envStr("YTG_BIND", ""); b != "" {
		for _, a := range strings.Split(b, ",") {
			if a = strings.TrimSpace(a); a != "" {
				c.Bind = append(c.Bind, a)
			}
		}
	} else {
		c.Bind = []string{envStr("YTG_HOST", "127.0.0.1") + ":" + envStr("YTG_PORT", "8090")}
	}
	if c.MaxConcurrent < 1 {
		c.MaxConcurrent = 1
	}
	if c.ProbeWorkers < 1 {
		c.ProbeWorkers = 1
	}
	if c.TVParallel < 1 {
		c.TVParallel = 1
	}
	return c
}
