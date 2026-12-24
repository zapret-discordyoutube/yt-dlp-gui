package main

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// splitURL разбирает адрес так же, как urllib.parse.urlparse: терпимо к
// битым %-последовательностям и пробелам. net/url такие ссылки отвергает, а
// люди их вставляют, и yt-dlp их понимает.
type splitURL struct {
	Scheme, Netloc, Path, Query, Fragment string
}

var schemeRe = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9+.\-]*$`)

func parseURL(raw string) splitURL {
	raw = strings.TrimLeft(raw, "\x00\x01\x02\x03\x04\x05\x06\x07\x08\t\n\x0b\x0c\r\x0e\x0f\x10\x11\x12\x13\x14\x15\x16\x17\x18\x19\x1a\x1b\x1c\x1d\x1e\x1f ")
	raw = strings.NewReplacer("\t", "", "\r", "", "\n", "").Replace(raw)
	var u splitURL
	if i := strings.IndexByte(raw, ':'); i > 0 && schemeRe.MatchString(raw[:i]) {
		u.Scheme, raw = strings.ToLower(raw[:i]), raw[i+1:]
	}
	if strings.HasPrefix(raw, "//") {
		raw = raw[2:]
		end := strings.IndexAny(raw, "/?#")
		if end < 0 {
			end = len(raw)
		}
		u.Netloc, raw = raw[:end], raw[end:]
	}
	if i := strings.IndexByte(raw, '#'); i >= 0 {
		u.Fragment, raw = raw[i+1:], raw[:i]
	}
	if i := strings.IndexByte(raw, '?'); i >= 0 {
		u.Query, raw = raw[i+1:], raw[:i]
	}
	// ;params последнего сегмента urlparse отделяет от пути.
	seg := strings.LastIndexByte(raw, '/') + 1
	if i := strings.IndexByte(raw[seg:], ';'); i >= 0 {
		raw = raw[:seg+i]
	}
	u.Path = raw
	return u
}

// hostPort — имя хоста (строчными, без скобок IPv6) и порт.
func (u splitURL) hostPort() (host string, port int, err error) {
	h := u.Netloc
	if i := strings.LastIndexByte(h, '@'); i >= 0 {
		h = h[i+1:]
	}
	p := ""
	if strings.HasPrefix(h, "[") {
		end := strings.IndexByte(h, ']')
		if end < 0 {
			return "", 0, errors.New("bad host")
		}
		p, h = strings.TrimPrefix(h[end+1:], ":"), h[1:end]
	} else if i := strings.IndexByte(h, ':'); i >= 0 {
		h, p = h[:i], h[i+1:]
	}
	if p != "" {
		port, err = strconv.Atoi(p)
		if err != nil || port < 0 || port > 65535 {
			return strings.ToLower(h), 0, errors.New("bad port")
		}
	}
	return strings.ToLower(h), port, nil
}

func hostOf(raw string) string {
	h, _, _ := parseURL(raw).hostPort()
	if h == "" {
		return "?"
	}
	return h
}

type kv struct{ k, v string }

func unquotePlus(s string) string {
	s = strings.ReplaceAll(s, "+", " ")
	if strings.IndexByte(s, '%') >= 0 {
		b := make([]byte, 0, len(s))
		for i := 0; i < len(s); i++ {
			if s[i] == '%' && i+2 < len(s) {
				if n, err := strconv.ParseUint(s[i+1:i+3], 16, 8); err == nil {
					b = append(b, byte(n))
					i += 2
					continue
				}
			}
			b = append(b, s[i])
		}
		s = string(b)
	}
	return string([]rune(s)) // негодные байты — в U+FFFD, по одному на байт
}

// parseQuery — пары параметров; пустые значения отбрасываются.
func parseQuery(q string) []kv {
	var out []kv
	for _, part := range strings.Split(q, "&") {
		k, v, ok := strings.Cut(part, "=")
		if !ok || v == "" {
			continue
		}
		out = append(out, kv{unquotePlus(k), unquotePlus(v)})
	}
	return out
}

// Параметры, не влияющие на то, какой это ролик: метки переходов, тайм-коды,
// идентификаторы сессий. Их нельзя публиковать и нельзя учитывать при
// сравнении ссылок. Похожее на секреты выбрасываем всегда: лучше потерять
// работоспособность ссылки в ленте, чем опубликовать чужой токен.
var junkQuery = set(
	"utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content",
	"feature", "fbclid", "gclid", "yclid", "si", "pp", "t", "start",
	"ref", "ref_src", "referrer", "from", "app", "_r", "rtc", "list", "index",
	"token", "access_token", "auth", "authorization", "key", "api_key",
	"apikey", "session", "sessionid", "sid", "signature", "sig", "hash",
	"password", "pwd", "secret", "expires", "policy", "key-pair-id", "googleaccessid",
	"awsaccesskeyid", "jwt", "hdnea", "hdnts", "hmac")

var (
	ytHosts   = set("youtube.com", "m.youtube.com", "music.youtube.com", "youtu.be")
	vkHosts   = set("vk.com", "vk.ru", "m.vk.com", "vkvideo.ru")
	ytPathRe  = regexp.MustCompile(`^/(?:shorts|embed|live|v)/([\p{L}\p{N}_-]+)`)
	ytIDRe    = regexp.MustCompile(`^[\p{L}\p{N}_-]{6,20}$`)
	vkVideoRe = regexp.MustCompile(`^/(?:video|clip)(-?\d+_\d+)`)
)

func set(items ...string) map[string]bool {
	m := make(map[string]bool, len(items))
	for _, i := range items {
		m[i] = true
	}
	return m
}

func siteHost(h string) string { return strings.TrimPrefix(strings.ToLower(h), "www.") }

// canonicalURL приводит ссылку к единому виду для публичной ленты и кэша:
// один ролик — одна запись, без меток перехода, тайм-кодов и токенов.
func canonicalURL(raw string) string {
	p := parseURL(strings.TrimSpace(raw))
	h, port, err := p.hostPort()
	if err != nil || h == "" {
		return raw // не адрес: проверку ссылки такое не проходит
	}
	host := siteHost(h)
	path := strings.TrimRight(p.Path, "/")

	if ytHosts[host] {
		vid := ""
		switch {
		case host == "youtu.be":
			vid, _, _ = strings.Cut(strings.TrimLeft(path, "/"), "/")
		case path == "/watch":
			for _, q := range parseQuery(p.Query) {
				if q.k == "v" {
					vid = q.v
					break
				}
			}
		default:
			if m := ytPathRe.FindStringSubmatch(path); m != nil {
				vid = m[1]
			}
		}
		if ytIDRe.MatchString(vid) {
			return "https://www.youtube.com/watch?v=" + vid
		}
	}
	if vkHosts[host] {
		if m := vkVideoRe.FindStringSubmatch(path); m != nil {
			return "https://vkvideo.ru/video" + m[1]
		}
	}

	// Общий случай: регистр хоста и порядок параметров приводим, а порт,
	// схему и якорь сохраняем — они отличают один ресурс от другого.
	keep := slices.DeleteFunc(parseQuery(p.Query), func(q kv) bool {
		k := strings.ToLower(q.k)
		// x-amz-*, x-goog-* — подпись временной ссылки на чужой файл: с ней в
		// публичной ленте его скачал бы кто угодно.
		return junkQuery[k] || hasAnyPrefix(k, "x-amz-", "x-goog-", "x-oss-", "x-cos-")
	})
	sort.SliceStable(keep, func(i, j int) bool {
		if keep[i].k != keep[j].k {
			return keep[i].k < keep[j].k
		}
		return keep[i].v < keep[j].v
	})
	var b strings.Builder
	scheme := p.Scheme
	if scheme != "http" && scheme != "https" {
		scheme = "https"
	}
	b.WriteString(scheme + "://")
	if strings.Contains(host, ":") {
		b.WriteString("[" + host + "]")
	} else {
		b.WriteString(host)
	}
	if port != 0 {
		b.WriteString(":" + strconv.Itoa(port))
	}
	if path == "" {
		path = "/"
	} else if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	b.WriteString(path)
	for i, q := range keep {
		if i == 0 {
			b.WriteByte('?')
		} else {
			b.WriteByte('&')
		}
		b.WriteString(url.QueryEscape(q.k) + "=" + url.QueryEscape(q.v))
	}
	if p.Fragment != "" {
		b.WriteString("#" + p.Fragment)
	}
	return b.String()
}

// cacheKey — ключ кэша разборов. Приведённая ссылка годится только там, где в
// ней есть идентификатор ролика (YouTube, VK). У прочих сайтов она теряет
// параметры вроде key, hash, token — и два разных ролика стали бы одним.
func cacheKey(raw string) string {
	c := canonicalURL(raw)
	if hasAnyPrefix(c, "https://www.youtube.com/watch?v=", "https://vkvideo.ru/video") {
		return c
	}
	return strings.TrimSpace(raw)
}

func isYouTube(raw string) bool {
	h, _, err := parseURL(raw).hostPort()
	if err != nil {
		return false
	}
	h = siteHost(h)
	return ytHosts[h] || strings.HasSuffix(h, ".youtube.com")
}

// isYouTubeList — ссылка на плейлист или канал, а не на конкретный ролик.
func isYouTubeList(raw string) bool {
	if !isYouTube(raw) {
		return false
	}
	p := parseURL(raw)
	h, _, _ := p.hostPort()
	hasList := false
	for _, q := range parseQuery(p.Query) {
		if q.k == "v" {
			return false
		}
		hasList = hasList || q.k == "list"
	}
	if hasAnyPrefix(p.Path, "/watch", "/shorts/", "/live/") || strings.HasSuffix(h, "youtu.be") {
		return false
	}
	return hasList || hasAnyPrefix(p.Path, "/playlist", "/@", "/channel/", "/c/", "/user/")
}

func hasAnyPrefix(s string, ps ...string) bool {
	for _, p := range ps {
		if strings.HasPrefix(s, p) {
			return true
		}
	}
	return false
}

// Непубличные сети. Без этой проверки yt-dlp сходил бы по любому адресу: на
// метаданные облака, на localhost и к соседним контейнерам (SSRF).
var privateNets = func() []netip.Prefix {
	var out []netip.Prefix
	for _, s := range []string{
		"0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8", "169.254.0.0/16",
		"172.16.0.0/12", "192.0.0.0/24", "192.0.2.0/24", "192.168.0.0/16", "198.18.0.0/15",
		"198.51.100.0/24", "203.0.113.0/24", "224.0.0.0/4", "240.0.0.0/4",
		"::/128", "::1/128", "64:ff9b::/96", "64:ff9b:1::/48", "100::/64", "2001:db8::/32",
		"2002::/16", "fc00::/7", "fe80::/10", "fec0::/10", "ff00::/8",
	} {
		out = append(out, netip.MustParsePrefix(s))
	}
	return out
}()

func isPublicIP(ip netip.Addr) bool {
	ip = ip.Unmap().WithZone("")
	if !ip.IsValid() {
		return false
	}
	for _, n := range privateNets {
		if n.Contains(ip) {
			return false
		}
	}
	return true
}

// lookupHost — подмена для тестов.
var lookupHost = func(ctx context.Context, host string) ([]netip.Addr, error) {
	return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
}

// isPublicHost: ВСЕ адреса имени обязаны быть публичными.
func isPublicHost(ctx context.Context, host string) bool {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ips, err := lookupHost(ctx, host)
	if err != nil || len(ips) == 0 {
		return false
	}
	for _, ip := range ips {
		if !isPublicIP(ip) {
			return false
		}
	}
	return true
}

func validateURL(ctx context.Context, raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" || len([]rune(raw)) > 2048 {
		return "", errors.New("empty_or_too_long")
	}
	p := parseURL(raw)
	if (p.Scheme != "http" && p.Scheme != "https") || p.Netloc == "" {
		return "", errors.New("bad_scheme")
	}
	host, _, err := p.hostPort()
	if err != nil || host == "" {
		return "", errors.New("bad_scheme")
	}
	if !isPublicHost(ctx, host) {
		return "", errors.New("private_host")
	}
	return raw, nil
}
