// ytgrab — сервер yt.zapret.moe: веб-лицо yt-dlp.
//
//	ytgrab            запустить сервер
//	ytgrab perf [ч]   сводка производительности загрузок
package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

func main() {
	log.SetFlags(0) // время ставит журнал systemd
	c := loadConfig()
	if len(os.Args) > 1 {
		if os.Args[1] != "perf" {
			log.Fatalf("неизвестная команда %q: есть только perf [часов]", os.Args[1])
		}
		hours := 24
		if len(os.Args) > 2 {
			var err error
			if hours, err = strconv.Atoi(os.Args[2]); err != nil {
				log.Fatal("perf: число часов")
			}
		}
		if err := openStats(c).perfReport(hours); err != nil {
			log.Fatal(err)
		}
		return
	}
	if err := serve(c); err != nil {
		log.Fatal(err)
	}
}

func serve(c *Config) error {
	if err := os.MkdirAll(c.DownloadDir, 0o755); err != nil {
		return err
	}
	// Порты — до всего остального: занятый порт (второй экземпляр) не должен
	// успеть подмести чужие загрузки.
	var lns []net.Listener
	for _, a := range c.Bind {
		ln, err := net.Listen("tcp", a)
		// При загрузке контейнера адрес появляется чуть позже службы.
		for i := 0; i < 60 && errors.Is(err, syscall.EADDRNOTAVAIL); i++ {
			time.Sleep(500 * time.Millisecond)
			ln, err = net.Listen("tcp", a)
		}
		if err != nil {
			return err
		}
		lns = append(lns, ln)
	}
	s := newServer(c)
	s.m.restore()
	s.m.start()
	go s.git.loop(c.LinksURL)
	if c.YTReachCheck {
		go s.reach.loop()
	}
	go func() {
		for {
			s.stats.prune()
			time.Sleep(24 * time.Hour)
		}
	}()

	hs := &http.Server{Handler: s.handler(), ReadHeaderTimeout: 15 * time.Second, IdleTimeout: 2 * time.Minute}
	errs := make(chan error, len(lns))
	for _, ln := range lns {
		go func() { errs <- hs.Serve(ln) }()
	}
	log.Printf("сервер запущен: %v, загрузок одновременно %d, видеоядро %v", c.Bind, c.MaxConcurrent, c.vaapiReady())

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	select {
	case err := <-errs:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-sig:
	}
	log.Print("останавливаюсь: сохраняю задачи")
	close(s.closing) // потоки прогресса закрываются сами, браузер переподключится
	s.m.shutdown()
	s.probers.close()
	// Отдача файлов: коротко ждём, дальше браузер докачает по Range.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if hs.Shutdown(ctx) != nil {
		hs.Close()
	}
	return nil
}
