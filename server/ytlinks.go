package main

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"
)

// videoFiles — файлы видеосерверов из разбора: по ним и качаем, и проверяем,
// годен ли разбор.
func videoFiles(info json.RawMessage) []trackSpec {
	var d struct {
		Formats []struct {
			ID       string            `json:"format_id"`
			URL      string            `json:"url"`
			Protocol string            `json:"protocol"`
			Size     float64           `json:"filesize"`
			Headers  map[string]string `json:"http_headers"`
		} `json:"formats"`
	}
	if json.Unmarshal(info, &d) != nil {
		return nil
	}
	var out []trackSpec
	for _, f := range d.Formats {
		size := int64(f.Size)
		if size == 0 {
			size = clenOf(f.URL)
		}
		if f.Protocol == "https" && size > 0 && isVideoServer(f.URL) {
			out = append(out, trackSpec{Format: f.ID, URL: f.URL, Size: size, Headers: f.Headers})
		}
	}
	return out
}

func clenOf(raw string) int64 {
	for _, q := range parseQuery(parseURL(raw).Query) {
		if q.k == "clen" {
			n, _ := strconv.ParseInt(q.v, 10, 64)
			return n
		}
	}
	return 0
}

// infoRefused — негоден ли разбор: 403 на середине самого большого файла.
func (f *fetcher) infoRefused(ctx context.Context, files []trackSpec) bool {
	var big trackSpec
	for _, t := range files {
		if t.Size > big.Size {
			big = t
		}
	}
	return big.Size > 0 && f.linkRefused(ctx, big)
}

// freshLinks разбирает ролик заново, пока ссылки не окажутся годными, и
// обновляет кэш: следующей загрузке достанутся уже они.
func (s *server) freshLinks(ctx context.Context, page string) (map[string]string, error) {
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	for range 2 {
		info, err := s.info(ctx, page)
		if err != nil {
			return nil, err
		}
		files := videoFiles(info)
		if s.m.fetch.infoRefused(ctx, files) {
			continue
		}
		s.cache.refresh(page, info)
		out := map[string]string{}
		for _, f := range files {
			out[linkKey(f.Format, f.Size)] = f.URL
		}
		return out, nil
	}
	return nil, errors.New("YouTube не дал годных ссылок")
}

// verifyLinks проверяет разбор сразу после ответа странице: пока человек
// выбирает качество, негодные ссылки заменяются. Страница этого не ждёт.
func (s *server) verifyLinks(link string, p *cachedProbe) {
	if len(p.Info) == 0 || p.Egress || s.c.Proxy != "" || !isYouTube(link) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if s.m.fetch.infoRefused(ctx, videoFiles(p.Info)) {
		_, _ = s.freshLinks(ctx, link)
	}
}
