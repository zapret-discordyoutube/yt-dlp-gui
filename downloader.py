"""Работа с yt-dlp: разбор ссылок, пресеты форматов, файлы задачи.

Очередь, состояние задач и HTTP — в сервере на Go (server/)."""
from __future__ import annotations

import logging
import random
import re
import socket
import ssl
import threading
import time
from collections import OrderedDict
from pathlib import Path
from urllib.parse import parse_qs, parse_qsl, urlencode, urlparse, urlunparse

import yt_dlp

import config

# --- Пресеты формата (клиент НЕ может передать произвольные опции yt-dlp) ---
# Всё строится из фиксированного перечня: kind + height + codec.
_HEIGHTS = {"2160", "1440", "1080", "720", "480", "360"}

# Код языка аудиодорожки (дубляж YouTube): en, ru, pt-BR, zh-Hans и т.п.
# Строгая проверка: код уходит внутрь селектора формата yt-dlp, и без неё
# это была бы инъекция произвольного селектора.
_LANG_RE = re.compile(r"^[A-Za-z]{2,3}(-[A-Za-z]{2,8})?$")

# Аудио-кодеки для режима «только аудио».
# 'best' = оставить оригинальную дорожку без перекодирования (без потерь и быстро).
_ACODECS = {
    "best": ("best", "Оригинал"),
    "mp3":  ("mp3",  "MP3"),
    "aac":  ("aac",  "AAC"),
    "opus": ("opus", "Opus"),
}

# Видеокодеки: ключ -> (фильтр формата, контейнер для склейки, подпись).
#
# Тонкости синтаксиса фильтров yt-dlp:
#  * фильтры РЕГИСТРОЗАВИСИМЫ, а сайты отдают и 'avc1.640028', и 'AVC1.640028',
#    поэтому сравниваем регистронезависимым regex;
#  * '(?i)' в начале выражения падает с PatternError — допустима только
#    локальная флаг-группа '(?i:...)';
#  * VP9 приходит и как 'vp9' (HLS), и как 'vp09.xx' (DASH), при этом '^=vp'
#    зацепил бы ещё и vp8 — отсюда '^vp0?9';
#  * значение с символами вне [\w.-] обязано быть в кавычках.
_VCODECS = {
    "auto": ("",                                      "mp4",  "Все кодеки"),
    "h264": (r"[vcodec~='(?i:^(avc1|h264))']",        "mp4",  "H.264"),
    "av1":  (r"[vcodec~='(?i:^av01)']",               "mp4",  "AV1"),
    "vp9":  (r"[vcodec~='(?i:^vp0?9)']",              "webm", "VP9"),
}

# Предпочтения по аудиодорожке внутри видео.
# AAC — это 'mp4a.40.2' (LC) и 'mp4a.40.5' (HE-AAC).
_VIDEO_AUDIO = {
    "auto": ("",                              "Все кодеки"),
    "aac":  (r"[acodec~='(?i:^mp4a)']",        "AAC"),
    "opus": (r"[acodec~='(?i:^opus)']",        "Opus"),
}


# YouTube: что считать «лучшим» (format_sort для yt-dlp; ставит исполнитель,
# по нему же probe показывает, что выберет «Авто»). Поля пользователя идут
# раньше дефолтных yt-dlp, где первым по кодеку стоит AV1, а YouTube отдаёт
# AV1 с самым урезанным битрейтом: 1080p — 0,75 Мбит/с против 1,44 у H.264,
# 4K — 10,5 против 16,2 у VP9. Поэтому при равных разрешении и fps решает
# битрейт ВИДЕО, а не имя кодека.
#  * hdr:sdr — SDR выше HDR того же разрешения: HDR10 на обычном экране и в
#    Telegram выглядит блёклым, а SDR-вариант есть почти всегда с тем же
#    битрейтом. Ролик только в HDR всё равно берётся в HDR.
#  * proto:https — премиальные HLS-форматы (616) идут штатным загрузчиком
#    без racefd и висли на заблокированных видеосерверах.
#  * vbr, а не br/tbr/size: у звука vbr нет (0), и он по-прежнему выбирается
#    дефолтом (lang, quality, acodec) — с br выбирался дубляж или DRC-дорожка
#    вместо оригинала. lang и quality — до vbr по той же причине.
YT_FORMAT_SORT = ("res", "fps", "hdr:sdr", "proto:https", "lang", "quality", "vbr")

# Запас под звук при отборе видео по размеру: Opus/AAC YouTube — до ~160
# кбит/с, с запасом. Лимит размера — на файл целиком, а фильтры yt-dlp
# видят дорожки по отдельности.
_AUDIO_RESERVE_KBPS = 192


def size_filter(duration: float | None) -> str:
    """Фильтр видеодорожки «влезет в MAX_FILESIZE_MB вместе со звуком».

    Без него «Авто» брало 4K и на ролике длиннее ~12 минут падало, скачав
    2 ГБ: max_filesize yt-dlp смотрит каждую дорожку отдельно, а racefd его
    не читает вовсе — срабатывал только сторож размера в исполнителе.
    Размер у формата бывает точным (filesize), примерным (filesize_approx)
    или только битрейтом (tbr — HLS), поэтому ограничиваем все три; '?' —
    формат без этих данных не выбрасывается. Длительность неизвестна — запас
    под звук на максимальную длину ролика, без фильтра по битрейту.
    """
    limit = config.MAX_FILESIZE_MB * 1024 * 1024
    audio = (duration or config.MAX_DURATION_SEC) * _AUDIO_RESERVE_KBPS * 125
    cap = int((limit - audio) * 0.97)
    if cap <= 0:
        return ""
    f = f"[filesize<?{cap}][filesize_approx<?{cap}]"
    if duration:
        f += f"[tbr<?{int(cap / 125 / duration)}]"
    return f


def build_format(kind: str, height: str = "auto", acodec: str = "best",
                 vcodec: str = "auto", vaudio: str = "auto",
                 alang: str = "", portrait: bool = False,
                 duration: float | None = None,
                 size_cap: bool = False) -> tuple[str, dict, str]:
    """Возвращает (format_selector, extra_opts, label) по безопасному выбору.

    kind='audio': acodec in {best,mp3,aac,opus}
    kind='video': height in {auto,2160..360}, vcodec in {auto,h264,av1,vp9},
                  vaudio in {auto,aac,opus}
    alang: код языка аудиодорожки (дубляж), напр. 'ru'; '' = как в источнике.
    portrait: вертикальное видео — «1080p» относится к короткой стороне,
              то есть к ширине (иначе Shorts 1080x1920 на «1080p» урезался
              до 480x854).
    size_cap: сначала искать видео, влезающее в лимит размера (size_filter
              по duration); не влезло ничего — каскад без ограничения.
    """
    alang = (alang or "").strip()
    if alang and not _LANG_RE.fullmatch(alang):
        raise ValueError("unknown_lang")
    # Фильтр языка для селектора аудио. Без языка — пусто.
    lang_f = f"[language={alang}]" if alang else ""

    if kind == "audio":
        if acodec not in _ACODECS:
            raise ValueError("unknown_acodec")
        pref, label = _ACODECS[acodec]
        pp = {"key": "FFmpegExtractAudio", "preferredcodec": pref}
        if pref != "best":
            pp["preferredquality"] = "192"

        # Берём исходную дорожку в том же кодеке, что и цель: тогда
        # FFmpegExtractAudio просто скопирует поток вместо перекодирования.
        # Без этого выбор AAC приводил к пережатию Opus-дорожки впустую —
        # это и потеря качества, и минуты ожидания на длинном ролике.
        # Для MP3 копирование невозможно: источники его не отдают.
        prefer = {
            "aac":  f"bestaudio{lang_f}[acodec^=mp4a]/bestaudio{lang_f}/bestaudio/best",
            "opus": f"bestaudio{lang_f}[acodec^=opus]/bestaudio{lang_f}/bestaudio/best",
        }.get(acodec, f"bestaudio{lang_f}/bestaudio/best")
        extra: dict = {"postprocessors": [pp]}
        if acodec == "mp3":
            # ffmpeg по умолчанию пишет ID3v2.4, а Windows Explorer показывает
            # встроенную обложку MP3 только у ID3v2.3. Форсируем 2.3.
            extra["postprocessor_args"] = {"default": ["-id3v2_version", "3"]}
        if alang:
            label = f"{label} · {alang}"
        return prefer, extra, label

    if kind == "video":
        if vcodec not in _VCODECS:
            raise ValueError("unknown_vcodec")
        if vaudio not in _VIDEO_AUDIO:
            raise ValueError("unknown_vaudio")
        vfilter, container, vlabel = _VCODECS[vcodec]
        afilter, alabel = _VIDEO_AUDIO[vaudio]

        if height == "auto":
            hfilter, hlabel = "", "Авто"
        elif height in _HEIGHTS:
            # '?' после оператора обязателен: иначе форматы, у которых height
            # неизвестен (None), молча выбрасываются из выборки.
            side = "width" if portrait else "height"
            hfilter, hlabel = f"[{side}<=?{height}]", f"{height}p"
        else:
            raise ValueError("unknown_height")

        def steps(sf: str) -> list[str | None]:
            # bv*, а не bestvideo: bestvideo видит только дорожки без звука и
            # на сайтах, где лучшее — готовый файл со звуком (муксованный
            # 1080p при раздельных 720p), брал худшее. Если bv* выбрал файл
            # со звуком, yt-dlp отбрасывает лишнюю звуковую дорожку сам.
            v = f"bv*{hfilter}{vfilter}{sf}"
            return [
                # Сначала выбранный язык (+ кодек), затем язык без кодека, затем
                # дорожка как в источнике, затем общие послабления.
                f"{v}+ba{lang_f}{afilter}" if (lang_f or afilter) else None,
                f"{v}+ba{lang_f}" if lang_f else None,
                f"{v}+ba",
                f"bv*{hfilter}{sf}+ba" if vfilter else None,
                f"best{hfilter}{vfilter}{sf}" if vfilter else None,
                f"best{hfilter}{sf}",
            ]

        # Каскад запасных вариантов: от точного совпадения к послаблениям.
        # Важны две ступени, которых не хватало:
        #  * «снять фильтр кодека, но оставить склейку» — без неё на сайтах
        #    с раздельными дорожками (DASH/HLS, YouTube выше 1080p) выбор
        #    проваливался мимо склейки к муксованному 360p, и пользователь
        #    молча получал не то, что заказывал, с верной подписью;
        #  * замыкающий вариант обязан уважать ограничение высоты: прежний
        #    голый `best` отдавал 1080p на запрос 360p, то есть кратно
        #    больше трафика и диска, чем просили.
        # С лимитом размера каскад проходится дважды: сначала только то, что
        # влезает (сортировка по разрешению берёт самое высокое из таких),
        # затем без ограничения — не влезло ничего, и сторож размера в
        # исполнителе отдаст понятную ошибку.
        sf = size_filter(duration) if size_cap else ""
        sel = "/".join(dict.fromkeys(filter(None, [
            *(steps(sf) if sf else []),
            *steps(""),
            "worst" if hfilter else "best",
        ])))
        parts = [hlabel, vlabel] + ([alabel] if vaudio != "auto" else [])
        if alang:
            parts.append(alang)
        return sel, {"merge_output_format": container}, " · ".join(parts)

    raise ValueError("unknown_kind")


def is_youtube(url: str) -> bool:
    """YouTube: свой IP, свой загрузчик (racefd), отрезок — «по запросу»
    (racefd.SectionPP). Проверяем хост, а не подстроку, чтобы не ловить
    чужие домены."""
    host = (urlparse(url).hostname or "").lower().removeprefix("www.")
    return host in _YT_HOSTS or host.endswith(".youtube.com") or host == "youtu.be"


def clip_range_opts(start: float, end: float | None) -> dict:
    """Опции yt-dlp для частичного скачивания только отрезка (сайты с прямыми
    форматами: X, Vimeo и т.п.). YouTube — те же опции, но без
    перекодирования, и ffmpeg читает через racefd.SectionSession (см.
    jobrunner.ydl_opts); HLS там откатывается на целый ролик + trim_file."""
    rng_end = end if end is not None else float("inf")
    return {
        "download_ranges": yt_dlp.utils.download_range_func(None, [(start, rng_end)]),
        # Точная резка по границам: без этого концы съезжают к ключевым кадрам.
        "force_keyframes_at_cuts": True,
    }


# --- Флаги сервера исполнителю ---


# Флаг в extra: «выбрать по каскаду, скачать дорожки раздельно» (jobrunner).
SPLIT_KEY = "ytg_split"
# Флаг в extra: смешанная карусель — к роликам добавить фото поста (jobrunner).
POST_IMAGES_KEY = "ytg_post_images"


# Параметры, не влияющие на то, какой это ролик: метки переходов, тайм-коды,
# идентификаторы сессий. Их нельзя публиковать и нельзя учитывать при
# сравнении ссылок.
_JUNK_QUERY = {
    "utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content",
    "feature", "fbclid", "gclid", "yclid", "si", "pp", "t", "start",
    "ref", "ref_src", "referrer", "from", "app", "_r", "rtc", "list", "index",
    # Похожее на секреты выбрасываем всегда: лучше потерять работоспособность
    # ссылки в ленте, чем опубликовать чужой токен доступа.
    "token", "access_token", "auth", "authorization", "key", "api_key",
    "apikey", "session", "sessionid", "sid", "signature", "sig", "hash",
    "password", "pwd", "secret",
}

_YT_HOSTS = {"youtube.com", "m.youtube.com", "music.youtube.com", "youtu.be"}
_VK_HOSTS = {"vk.com", "vk.ru", "m.vk.com", "vkvideo.ru"}


def canonical_url(url: str) -> str:
    """Привести ссылку к единому виду для публичной ленты.

    Решает две задачи сразу:
    * один ролик — одна запись. Без этого `youtu.be/X`, `youtube.com/watch?v=X`
      и та же ссылка с тайм-кодом считались тремя разными роликами, и счётчик
      популярности размазывался;
    * из ссылки убирается всё лишнее. Query-строка может нести метки перехода
      и идентификаторы сессии, а лента публичная — публиковать их нельзя.
    """
    try:
        p = urlparse((url or "").strip())
    except ValueError:
        return url
    host = (p.hostname or "").lower().removeprefix("www.")
    path = p.path.rstrip("/")

    if host in _YT_HOSTS:
        vid = None
        if host == "youtu.be":
            vid = path.lstrip("/").split("/")[0] or None
        elif path == "/watch":
            vid = parse_qs(p.query).get("v", [None])[0]
        else:
            m = re.match(r"^/(?:shorts|embed|live|v)/([\w-]+)", path)
            if m:
                vid = m.group(1)
        if vid and re.fullmatch(r"[\w-]{6,20}", vid):
            return f"https://www.youtube.com/watch?v={vid}"

    if host in _VK_HOSTS:
        m = re.match(r"^/(?:video|clip)(-?\d+_\d+)", path)
        if m:
            return f"https://vkvideo.ru/video{m.group(1)}"

    # Общий случай: приводим регистр хоста и порядок параметров, но
    # сохраняем то, что отличает один ресурс от другого.
    #
    # Раньше здесь терялись порт, схема и фрагмент. Из-за этого
    # example.com:8080/v/1 и example.com:9090/v/1 считались одной записью,
    # http-only сайт получал нерабочую https-ссылку, а одностраничные
    # приложения, где идентификатор живёт в якоре (site/#/video/111),
    # схлопывались все в одну строку.
    keep = sorted((k, v) for k, v in parse_qsl(p.query, keep_blank_values=False)
                  if k.lower() not in _JUNK_QUERY)
    query = urlencode(keep)

    netloc = host
    if ":" in host and not host.startswith("["):
        netloc = f"[{host}]"          # IPv6-литерал без скобок нечитаем
    if p.port:
        netloc = f"{netloc}:{p.port}"
    scheme = p.scheme if p.scheme in ("http", "https") else "https"
    return urlunparse((scheme, netloc, path or "/", "", query, p.fragment))


# --- Извлечение метаданных без скачивания ---
def _best_image(entry: dict) -> str | None:
    """Лучший URL картинки записи: yt-dlp сортирует thumbnails от худшей к
    лучшей, берём последнюю с http-адресом."""
    for t in reversed(entry.get("thumbnails") or []):
        u = t.get("url")
        if u and u.startswith(("http://", "https://")):
            return u
    u = entry.get("display_url") or entry.get("url")
    return u if u and str(u).startswith(("http://", "https://")) else None


def collect_images_indexed(info: dict) -> list[tuple[int, str]]:
    """Картинки поста с их местом в карусели (с 1): [(номер, URL)].

    Берём только записи без видеоформатов, чтобы не хватать превью настоящих
    роликов. Номер — позиция записи, как playlist_index у видео той же
    карусели: по нему архив смешанного поста идёт в исходном порядке.
    """
    entries = info.get("entries")
    src = entries if entries is not None else [info]
    out, seen = [], set()
    for i, e in enumerate(src or [], 1):
        if not isinstance(e, dict) or (e.get("formats") or []):
            continue
        u = _best_image(e)
        if u and u not in seen:
            seen.add(u)
            out.append((i, u))
    return out


def collect_images(info: dict) -> list[str]:
    """URL картинок из поста без видео (галереи Instagram/Twitter)."""
    return [u for _, u in collect_images_indexed(info)]


def _img_ext(content_type: str | None, url: str) -> str:
    """Расширение картинки по Content-Type, с запасным разбором URL."""
    ct = (content_type or "").split(";")[0].strip().lower()
    by_ct = {"image/jpeg": "jpg", "image/jpg": "jpg", "image/png": "png",
             "image/webp": "webp", "image/gif": "gif", "image/heic": "heic"}
    if ct in by_ct:
        return by_ct[ct]
    m = re.search(r"\.(jpe?g|png|webp|gif|heic)(?:[?&]|$)", url, re.I)
    return (m.group(1).lower().replace("jpeg", "jpg")) if m else "jpg"


# Признаки того, что контент забанен/недоступен ИМЕННО с этого IP или в
# регионе — тогда осмысленно повторить через запасной egress-прокси.
# Только явный бан по IP/региону. 403 сюда НЕ входит: у YouTube он часто
# транзиентный, и повтор через медленный egress лишь замедлял бы загрузку.
_BAN_SIGNATURES = (
    "your ip address is blocked", "ip address is blocked",
    "not available in your country", "not available from your location",
    "not available in your region", "geo restricted", "geo-restricted",
    "blocked it in your country", "this content is not available in your",
    "video is not available from your",
    # YouTube: «Sign in to confirm you're not a bot» — IP сервера попал под
    # антибот-проверку; с egress-узла тот же ролик открывается.
    "not a bot",
)


def _is_ban_error(msg: str) -> bool:
    m = (msg or "").lower()
    return any(s in m for s in _BAN_SIGNATURES)


# --- YouTube напрямую: жив ли путь ------------------------------------------
# Блокировка по SNI не даёт ошибки: TCP проходит, TLS молчит. Бан сайта мы
# узнаём по тексту (_BAN_SIGNATURES), а здесь узнавать нечего — yt-dlp просто
# ждёт. Поэтому путь проверяется отдельно, коротким запросом с жёстким
# таймаутом, а результат держится в памяти: проверку обновляет уборщик, и
# разбор ссылки её почти никогда не ждёт.
YT_REACH_HOST = "www.youtube.com"
YT_REACH_TIMEOUT_SEC = 4.0
YT_REACH_OK_TTL_SEC = 60        # «отвечает» перепроверяем раз в минуту
YT_REACH_FAIL_TTL_SEC = 20      # «не отвечает» — чаще, чтобы быстро вернуться


def _https_alive(host: str, source_ip: str = "", timeout: float = YT_REACH_TIMEOUT_SEC,
                 connect_to: tuple[str, int] | None = None) -> bool:
    """Отвечает ли хост по HTTPS: рукопожатие И первые байты ответа.

    Одного рукопожатия мало: бывает, что провайдер пропускает ClientHello и
    глушит поток следом (так было с x.com). Только IPv4 — как и загрузки.
    """
    try:
        addr = connect_to or socket.getaddrinfo(
            host, 443, socket.AF_INET, socket.SOCK_STREAM)[0][4]
        with socket.create_connection(
                addr, timeout=timeout,
                source_address=(source_ip, 0) if source_ip else None) as raw:
            with ssl.create_default_context().wrap_socket(raw, server_hostname=host) as tls:
                tls.sendall(f"HEAD /generate_204 HTTP/1.1\r\nHost: {host}\r\n"
                            "Connection: close\r\n\r\n".encode())
                return tls.recv(16).startswith(b"HTTP/")
    except (OSError, ValueError):
        return False


def _yt_direct_check() -> bool:
    return _https_alive(YT_REACH_HOST, config.YT_SOURCE_IP)


class _YtReach:
    def __init__(self):
        self.lock = threading.Lock()
        self.ok: bool | None = None     # None — ещё не проверяли
        self.checked_at = 0.0
        self.since = 0.0                # когда состояние сменилось

    def fresh(self) -> bool:
        ttl = YT_REACH_OK_TTL_SEC if self.ok else YT_REACH_FAIL_TTL_SEC
        return self.ok is not None and time.time() - self.checked_at < ttl


_yt_reach = _YtReach()


def yt_direct_ok() -> bool:
    """YouTube отвечает напрямую (с YT_SOURCE_IP)? Результат кэшируется."""
    r = _yt_reach
    if r.fresh():
        return bool(r.ok)
    with r.lock:
        if r.fresh():                   # пока ждали блокировку, проверил другой
            return bool(r.ok)
        # Одна неудача бывает случайной — отказом считаем две подряд.
        ok = _yt_direct_check() or _yt_direct_check()
        now = time.time()
        if ok != r.ok:
            if not ok:
                print(f"[youtube] напрямую не отвечает ({YT_REACH_HOST}: TLS молчит "
                      "или рвётся) — похоже на блокировку по SNI, см. AGENTS.md. "
                      + ("Разбор и загрузки идут через egress."
                         if config.EGRESS_PROXY else "Запасного пути нет."), flush=True)
            elif r.ok is False:
                print("[youtube] напрямую снова отвечает (не отвечал "
                      f"{(now - r.since) / 60:.0f} мин)", flush=True)
            r.since = now
        r.ok, r.checked_at = ok, now
        return ok


def yt_egress_fallback(url: str) -> bool:
    """YouTube напрямую не отвечает — эту ссылку надо вести через egress.

    Спрашивает сервер, а не клиент: страницу могли открыть до поломки, и
    тогда признак via_egress из прошлого разбора уже неверен.
    """
    return bool(config.YT_REACH_CHECK and config.EGRESS_PROXY and not config.PROXY
                and is_youtube(url) and not yt_direct_ok())


def _tunnel_alive(proxy: str, timeout: float = 3.0) -> bool:
    """SOCKS-туннель доносит соединение до YouTube? Порт туннеля отвечает
    всегда — проверяем дальний конец."""
    import socks                      # PySocks: нужен только с пулом туннелей
    u = urlparse(proxy)
    s = socks.socksocket()
    try:
        s.set_proxy(socks.SOCKS5, u.hostname, u.port, rdns=u.scheme == "socks5h")
        s.settimeout(timeout)
        s.connect((YT_REACH_HOST, 443))
        return True
    except (OSError, ValueError):
        return False
    finally:
        s.close()


def egress_pool_proxy() -> str:
    """Живой туннель пула — для разбора ролика через egress (куски racefd
    раздаёт по туннелям сам и мёртвые обходит).

    Раньше брался первый туннель. 13.10.2026 именно он оказался «живым
    трупом»: ssh держит связь (ServerAlive проходит), а данные не идут — и
    вся загрузка через egress висела на подготовке при 31 рабочем туннеле.
    Начинаем со случайного, чтобы разборы не садились на один туннель.
    """
    pool = config.EGRESS_POOL
    start = random.randrange(len(pool))
    for i in range(min(len(pool), 4)):
        proxy = pool[(start + i) % len(pool)]
        if _tunnel_alive(proxy):
            return proxy
    return pool[start]


def task_proxy(url: str, use_egress: bool) -> str | None:
    """Прокси загрузки: запасной egress при бане, иначе основной PROXY. YouTube
    через egress идёт через пул туннелей (racefd раздаёт их потокам): один
    туннель провайдер режет до ~300 КБ/с."""
    if use_egress:
        if config.EGRESS_POOL and is_youtube(url):
            return egress_pool_proxy()
        if config.EGRESS_PROXY:
            return config.EGRESS_PROXY
    return config.PROXY or None


def is_youtube_list(url: str) -> bool:
    """Ссылка на плейлист или канал YouTube (а не на конкретный ролик)."""
    if not is_youtube(url):
        return False
    p = urlparse(url)
    q = parse_qs(p.query)
    if "v" in q or p.path.startswith(("/watch", "/shorts/", "/live/")) or \
            (p.hostname or "").endswith("youtu.be"):
        return False
    return "list" in q or p.path.startswith(("/playlist", "/@", "/channel/", "/c/", "/user/"))


PLAYLIST_MAX = 200     # сколько роликов списка показываем


def probe_list(url: str) -> dict:
    """Плейлист/канал: только список роликов, без разбора каждого (быстро).
    Раньше yt-dlp разбирал ВСЕ ролики списка — минуты «Проверяем…», а
    потом ошибка «нет форматов»."""
    via_egress = yt_egress_fallback(url)
    opts = {
        "quiet": True, "no_warnings": True, "skip_download": True,
        "extract_flat": "in_playlist", "playlistend": PLAYLIST_MAX,
        "socket_timeout": 30, "logger": _QuietLogger(),
        **({"proxy": config.EGRESS_PROXY} if via_egress
           else {"source_address": config.YT_SOURCE_IP} if config.YT_SOURCE_IP else {}),
    }
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.sanitize_info(ydl.extract_info(url, download=False))
    entries = []
    for e in info.get("entries") or []:
        if not isinstance(e, dict):
            continue
        vid = e.get("id")
        u = e.get("url") or e.get("webpage_url")
        if vid and not (u or "").startswith("http"):
            u = f"https://www.youtube.com/watch?v={vid}"
        if not u or not u.startswith("https://"):
            continue
        thumbs = e.get("thumbnails") or []
        entries.append({
            "url": u,
            "title": (e.get("title") or "Без названия")[:200],
            "duration": e.get("duration"),
            "thumbnail": (thumbs[-1].get("url") if thumbs else None),
        })
    return {
        "is_playlist": True,
        "title": info.get("title") or "Плейлист",
        "uploader": info.get("uploader") or info.get("channel"),
        "count": info.get("playlist_count") or len(entries),
        "entries": entries,
        "webpage_url": info.get("webpage_url") or url,
        "via_egress": via_egress,
    }


def _probe_extract(url: str, proxy: str | None) -> dict:
    opts = {
        "quiet": True,
        "no_warnings": True,
        "skip_download": True,
        # Посты с одними картинками (Instagram/Twitter) иначе валят extract_info
        # ошибкой «No video formats found»; так мы их разбираем и предлагаем фото.
        "ignore_no_formats_error": True,
        "noplaylist": True,
        # 30с, а не 20: некоторые сайты (pornhub и пр.) отвечают медленно из
        # дата-центра и делают несколько запросов подряд — на 20с не укладывались.
        "socket_timeout": 30,
        # без своего логгера yt-dlp печатает ошибки со ссылкой в stderr
        "logger": _QuietLogger(),
        **({"proxy": proxy} if proxy else {}),
        # YouTube напрямую — со своего IP (config.YT_SOURCE_IP).
        **({"source_address": config.YT_SOURCE_IP}
           if not proxy and config.YT_SOURCE_IP and is_youtube(url) else {}),
    }
    with yt_dlp.YoutubeDL(opts) as ydl:
        return ydl.sanitize_info(ydl.extract_info(url, download=False))


# --- Кэш разбора: загрузка берёт готовый результат «Проверить» ------------
# Без него загрузка разбирала ролик заново (~2 с и лишний запрос к YouTube,
# а частые запросы с нашего IP YouTube принимает за бота). Только память
# процесса, не диск: ~130 КБ на ролик (автосубтитры вырезаны), не больше
# INFO_CACHE_MAX записей, каждая живёт INFO_CACHE_SEC. Кладёт сюда только
# сервер — от клиента разбор не принимается.
INFO_CACHE_SEC = 600
INFO_CACHE_MAX = 50
_info_cache: "OrderedDict[str, tuple[float, bool, dict]]" = OrderedDict()
_info_lock = threading.Lock()
# Тяжёлые поля, не нужные для скачивания (автосубтитры — сотни языков).
_INFO_DROP = ("automatic_captions", "heatmap")


def _cache_key(url: str) -> str:
    """Приведённая ссылка — только там, где в ней есть идентификатор ролика. У
    прочих сайтов она теряет параметры вроде key, hash, token, и два разных
    ролика стали бы одним (то же правило — cacheKey в server/urls.go)."""
    try:
        c = canonical_url(url)
    except Exception:                      # noqa: BLE001
        return url
    if c.startswith(("https://www.youtube.com/watch?v=", "https://vkvideo.ru/video")):
        return c
    return url.strip()


# Итог выбора формата при разборе (по умолчанию 'bv*+ba'): yt-dlp кладёт
# поля выбранного формата и requested_formats прямо в корень разбора. Если
# их оставить, загрузка аудио наследовала requested_formats=[видео, звук] и
# склеивала звук с несуществующим файлом видео (FileNotFoundError .f401).
_INFO_SELECTION = frozenset((
    "requested_formats", "requested_downloads", "requested_subtitles",
    "format", "format_id", "stretched_ratio",
))


def unselected_info(info: dict) -> dict:
    """Разбор без результата выбора формата — как его отдаёт экстрактор.
    Полей форматов у самого ролика экстракторы не задают (проверено на
    YouTube и SoundCloud): в корне они только от выбора."""
    fmt_keys = set().union(*(f.keys() for f in info.get("formats") or []
                             if isinstance(f, dict)))
    return {k: v for k, v in info.items()
            if k not in _INFO_DROP and k not in _INFO_SELECTION and k not in fmt_keys}


def cache_info(urls, via_egress: bool, info: dict) -> None:
    slim = unselected_info(info)
    now = time.time()
    with _info_lock:
        for u in {_cache_key(u) for u in urls if u}:
            _info_cache[u] = (now, via_egress, slim)
            _info_cache.move_to_end(u)
        while len(_info_cache) > INFO_CACHE_MAX:
            _info_cache.popitem(last=False)


def cached_info(url: str, via_egress: bool) -> dict | None:
    """Свежий разбор этой ссылки, сделанный тем же путём (напрямую/egress):
    ссылки на файлы привязаны к IP, с которого их получили."""
    with _info_lock:
        hit = _info_cache.get(_cache_key(url))
    if not hit:
        return None
    at, via, info = hit
    if time.time() - at > INFO_CACHE_SEC or via != via_egress:
        return None
    return info


# Посты с несколькими видео (и, может быть, фото), найденные разбором:
# ссылка -> (когда, {"videos", "images", "entries"}). Сервер берёт числа
# отсюда, а не от клиента (живёт как кэш разбора).
_multi_posts: "OrderedDict[str, tuple[float, dict]]" = OrderedDict()


def remember_multi(url: str, page: str | None, post: dict) -> None:
    now = time.time()
    with _info_lock:
        for u in {_cache_key(u) for u in (url, page) if u}:
            _multi_posts[u] = (now, post)
            _multi_posts.move_to_end(u)
        while len(_multi_posts) > INFO_CACHE_MAX:
            _multi_posts.popitem(last=False)


def multi_post(url: str) -> dict | None:
    """Состав поста по свежему разбору: {"videos", "images", "entries"}
    (None — не пост с несколькими видео или разбор устарел)."""
    with _info_lock:
        hit = _multi_posts.get(_cache_key(url))
    if not hit or time.time() - hit[0] > INFO_CACHE_SEC:
        return None
    return hit[1]


def probe(url: str) -> dict:
    if is_youtube_list(url):
        return probe_list(url)
    # Прямой доступ; при бане (IP-блок/гео/403) — повтор через egress-прокси.
    # YouTube, который напрямую молчит (блокировка по SNI), — сразу через
    # egress: ошибки там не дождаться, только таймаутов.
    via_egress = yt_egress_fallback(url)
    try:
        info = _probe_extract(url, config.EGRESS_PROXY if via_egress
                              else config.PROXY or None)
    except yt_dlp.utils.DownloadError as e:
        if not via_egress and config.EGRESS_PROXY and _is_ban_error(str(e)):
            info = _probe_extract(url, config.EGRESS_PROXY)
            via_egress = True
        else:
            raise
    # Прямого пути нет, а egress вернул ролик без форматов: туннель бывает
    # медленным, и часть запросов yt-dlp молча не доходит. Ещё одна попытка —
    # идти больше некуда, а без неё разовый сбой становился ошибкой.
    if via_egress and not info.get("formats") and not info.get("entries"):
        try:
            info = _probe_extract(url, config.EGRESS_PROXY)
        except yt_dlp.utils.DownloadError:
            pass
    # Ролик без единого формата — часто тот же бан, только молчаливый:
    # при ignore_no_formats_error YouTube-антибот («Sign in to confirm you're
    # not a bot») не бросает ошибку, а отдаёт страницу без форматов.
    if (not via_egress and config.EGRESS_PROXY and not info.get("formats")
            and (info.get("duration") or is_youtube(url))):
        try:
            alt = _probe_extract(url, config.EGRESS_PROXY)
            if alt.get("formats"):
                info, via_egress = alt, True
        except yt_dlp.utils.DownloadError:
            pass

    # Прямые эфиры: идущий можно записывать, будущий — ещё нельзя.
    live_status = info.get("live_status")
    is_live = bool(info.get("is_live")) or live_status == "is_live"
    # Готовый разбор — загрузке (кроме эфира: его ссылки живут недолго).
    if info.get("formats") and not is_live:
        cache_info((url, info.get("webpage_url")), via_egress, info)
    if live_status == "is_upcoming":
        raise ValueError("upcoming")

    duration = info.get("duration")
    # У идущего эфира длительности нет — ограничение по времени к нему
    # неприменимо (его границу задаёт размер файла и ручная остановка).
    if duration and not is_live and duration > config.MAX_DURATION_SEC:
        raise ValueError("too_long")

    # Пост с несколькими видео (твит, карусель Instagram, пост boosty): у
    # разбора нет своих форматов, они у записей. Раньше это выглядело как
    # обычный ролик, а загрузка падала «Файл не найден после скачивания» —
    # записи писались в один файл. Теперь качаем все записи архивом.
    video_entries = [e for e in info.get("entries") or []
                     if isinstance(e, dict) and e.get("formats")]
    multi = bool(video_entries) and not info.get("formats")
    all_formats = ([f for e in video_entries for f in e["formats"]] if multi
                   else info.get("formats") or [])

    # доступные высоты видео -> для простого селектора качества. «Высота» —
    # короткая сторона: у вертикального 1080x1920 это 1080, а не 1920 (иначе
    # в списке у Shorts не оставалось почти ничего).
    heights = set()
    for f in all_formats:
        h = short_side(f)
        # None = кодек неизвестен, но видео у формата есть; отбрасываем
        # только явное "none" (см. пояснение ниже про два разных значения).
        if h and f.get("vcodec") != "none":
            heights.add(h)
    avail = [str(h) for h in sorted(heights, reverse=True) if str(h) in _HEIGHTS]

    # полный список форматов -> продвинутый режим «всё что есть»
    formats = []
    for f in info.get("formats") or []:
        fid = f.get("format_id")
        if not fid or f.get("format_note") == "storyboard":
            continue
        # Различаем два разных значения: строка "none" означает, что дорожки
        # точно нет, а None — что кодек просто неизвестен. Многие экстракторы
        # (кроме YouTube) кодеки не сообщают, и прежняя запись
        # `f.get("vcodec") or "none"` превращала неизвестный в отсутствующий,
        # из-за чего выбрасывались ВСЕ форматы таких сайтов.
        v, a = f.get("vcodec"), f.get("acodec")
        if v == "none" and a == "none":
            continue
        has_v, has_a = v != "none", a != "none"
        kind = "both" if (has_v and has_a) else ("video" if has_v else "audio")
        formats.append({
            "format_id": fid,
            "kind": kind,
            "ext": f.get("ext"),
            "height": f.get("height"),
            "width": f.get("width"),
            "fps": f.get("fps"),
            "resolution": f.get("resolution") or (
                f"{f.get('width')}x{f.get('height')}" if f.get("height") else None),
            # v/a может быть None (кодек неизвестен) — тогда split() упал бы
            "vcodec": v.split(".")[0] if v and v != "none" else None,
            "acodec": a.split(".")[0] if a and a != "none" else None,
            "abr": f.get("abr"),
            "tbr": f.get("tbr"),
            "filesize": f.get("filesize") or f.get("filesize_approx"),
            "note": f.get("format_note"),
        })
    # крупные/качественные сверху
    formats.sort(key=lambda x: (x["height"] or 0, x["tbr"] or 0), reverse=True)

    # Пост без видео, но с картинками -> предлагаем скачать фото (галерея).
    # Но ролик (есть длительность, или это YouTube) галереей не бывает: у него
    # форматов нет по другой причине — чаще всего возрастное ограничение, и
    # раньше такой ролик предлагалось «скачать фото» — его обложку.
    images = collect_images(info)
    is_video_page = bool(info.get("duration")) or is_youtube(url)
    # Смешанная карусель (фото и видео) — не галерея: качаем и то и другое.
    is_gallery = bool(images) and not formats and not is_video_page and not multi
    multi_count = len(video_entries) if multi else 0
    if multi_count:
        remember_multi(url, info.get("webpage_url"), {
            "videos": multi_count, "images": len(images),
            "entries": len(info.get("entries") or [])})
    if not formats and is_video_page:
        if (info.get("age_limit") or 0) >= 18:
            raise ValueError("age_restricted")
        raise ValueError("no_formats")

    # Языки аудиодорожек (дубляж YouTube). Показываем выбор только если их >1.
    audio_langs, seen_langs = [], set()
    for f in info.get("formats") or []:
        if f.get("acodec") in (None, "none") or f.get("vcodec") not in (None, "none"):
            continue
        code = f.get("language")
        if not code or code in seen_langs or not _LANG_RE.fullmatch(code):
            continue
        seen_langs.add(code)
        note = f.get("format_note") or ""
        # «Russian, low» -> «Russian»; «English original (default), low» -> ...
        lbl = note.split(",")[0].strip() or code
        audio_langs.append({"code": code, "label": lbl,
                            "original": "original" in note.lower()})
    if len(audio_langs) < 2:
        audio_langs = []
    else:
        # Оригинал наверх, остальные — по алфавиту.
        audio_langs.sort(key=lambda x: (not x["original"], x["label"].lower()))

    return {
        "formats": formats,
        "id": info.get("id"),
        "title": info.get("title") or "Без названия",
        "uploader": info.get("uploader") or info.get("channel") or "",
        "duration": duration,
        "thumbnail": (info.get("thumbnail") or (images[0] if images else None)
                      or next((e.get("thumbnail") for e in video_entries if e.get("thumbnail")), None)),
        "webpage_url": info.get("webpage_url") or url,
        "extractor": info.get("extractor_key") or info.get("extractor"),
        "heights": avail,
        # Что выберет сервер на «Авто» и на каждую высоту (подпись и размер
        # в интерфейсе — по ним, а не по своей оценке).
        "picks": preview_picks(info, url, avail) if info.get("formats") and not is_live else {},
        "is_live": is_live,
        "is_gallery": is_gallery,
        "image_count": len(images),
        "via_egress": via_egress,
        "audio_langs": audio_langs,
        # Звука нет ни в одном формате (acodec точно "none", не неизвестен):
        # немые ролики Instagram/Pinterest. Вкладку «Аудио» не предлагаем —
        # извлечение звука падало на ffprobe.
        "has_audio": any(f.get("acodec") != "none" for f in all_formats),
        # Видео в посте несколько — скачаются все, архивом.
        "multi_count": multi_count,
        # ...и фото в той же карусели (смешанный пост): они войдут в архив.
        "multi_images": len(images) if multi_count else 0,
    }


# ---- файлы задачи на диске ----
_PARTIAL_SUFFIXES = {".part", ".ytdl", ".temp"}


def video_size(info: dict | None, url: str = "") -> int | None:
    """Размер ролика в лучшем качестве — как «Примерный размер» на главной
    при авто-качестве. Со ссылкой — ровно выбор «Авто» (preview_picks: та же
    сортировка и лимит размера); без неё или если подсказка не построилась —
    самое высокое разрешение (при равном — больший битрейт) плюс лучший звук;
    нет раздельных дорожек — лучший общий файл. Размер — из разбора
    (filesize / filesize_approx / битрейт × длительность)."""
    if not info:
        return None
    if url and info.get("formats"):
        auto = preview_picks(info, url, []).get("auto") or {}
        if auto.get("size"):
            return auto["size"]
    dur = info.get("duration") or 0

    def size_of(f):
        s = f.get("filesize") or f.get("filesize_approx")
        if not s and f.get("tbr") and dur:
            s = f["tbr"] * 125 * dur
        return int(s) if s else 0
    fmts = [f for f in info.get("formats") or [] if size_of(f)]
    has_v = lambda f: (f.get("vcodec") or "none") != "none"
    has_a = lambda f: (f.get("acodec") or "none") != "none"
    video = [f for f in fmts if has_v(f)]
    if not video:
        audio = [f for f in fmts if has_a(f)]
        return max(map(size_of, audio)) if audio else None
    best = max(video, key=lambda f: (f.get("height") or 0, f.get("tbr") or 0))
    total = size_of(best)
    if not has_a(best):
        audio = [f for f in fmts if has_a(f) and not has_v(f)]
        if audio:
            total += size_of(max(audio, key=lambda f: f.get("abr") or f.get("tbr") or 0))
    return total or None


def short_side(f: dict) -> int | None:
    """«Высота» в смысле 1080p — короткая сторона кадра (как поле res в
    сортировке yt-dlp): у вертикального 1080x1920 это 1080."""
    w, h = f.get("width"), f.get("height")
    if w and h:
        return int(min(w, h))
    return int(h) if h else None


def is_portrait(info: dict | None) -> bool:
    """Вертикальный ролик: у большинства видеоформатов ширина меньше высоты."""
    vs = [f for f in (info or {}).get("formats") or []
          if f.get("width") and f.get("height") and f.get("vcodec") != "none"]
    return bool(vs) and 2 * sum(f["width"] < f["height"] for f in vs) > len(vs)


def format_sort_for(url: str) -> list[str]:
    """format_sort исполнителя: свой порядок для YouTube, дефолт yt-dlp — для
    остальных сайтов."""
    return list(YT_FORMAT_SORT) if is_youtube(url) else []


def preview_picks(info: dict, url: str, heights: list[str]) -> dict:
    """Подсказка для интерфейса — её сбой не должен ронять разбор ссылки."""
    try:
        return _preview_picks(info, url, heights)
    except Exception:                         # noqa: BLE001
        logging.warning("подсказка выбора формата не построилась", exc_info=True)
        return {}


def _preview_picks(info: dict, url: str, heights: list[str]) -> dict:
    """Что сервер выберет на «Авто» и на каждую высоту при кодеках «Любой» —
    тем же селектором (build_format, с лимитом размера) и той же сортировкой,
    что у исполнителя. Интерфейс показывает по этому подпись и размер; раньше
    он считал «лучшее» сам, по высоте и tbr, и расходился с сервером.

    {"auto": {...}, "1080": {...}, ...}; у «auto» ещё capped=True, если лучшее
    не влезло в лимит размера и выбрано разрешение ниже. Нет форматов — {}."""
    fmts = list(info.get("formats") or [])
    if not fmts:
        return {}
    dur = info.get("duration")
    portrait = is_portrait(info)
    ydl = yt_dlp.YoutubeDL({"quiet": True, "logger": _QuietLogger(),
                            "format_sort": format_sort_for(url)})
    ydl.sort_formats({"formats": fmts,
                      "_format_sort_fields": info.get("_format_sort_fields")})
    ctx = {
        "formats": fmts,
        "has_merged_format": any("none" not in (f.get("acodec"), f.get("vcodec"))
                                 for f in fmts),
        "incomplete_formats": (all(f.get("vcodec") == "none" for f in fmts)
                               or all(f.get("acodec") == "none" for f in fmts)),
    }

    def size_of(f):
        s = f.get("filesize") or f.get("filesize_approx")
        if not s and f.get("tbr") and dur:
            s = f["tbr"] * 125 * dur
        return int(s) if s else 0

    def pick(height: str, cap: bool) -> dict | None:
        sel, _, _ = build_format("video", height=height, portrait=portrait,
                                 duration=dur, size_cap=cap)
        try:
            chosen = next(iter(ydl.build_format_selector(sel)(dict(ctx))), None)
        except Exception:                     # noqa: BLE001 — подсказка, не загрузка
            return None
        if not chosen:
            return None
        parts = chosen.get("requested_formats") or [chosen]
        v = next((p for p in parts if p.get("vcodec") != "none"), parts[0])
        vc = v.get("vcodec")
        sizes = [size_of(p) for p in parts]
        return {
            "res": short_side(v),
            "fps": round(v["fps"]) if v.get("fps") else None,
            "vcodec": vc.split(".")[0] if vc and vc != "none" else None,
            "hdr": (v.get("dynamic_range") or "SDR") != "SDR",
            "size": sum(sizes) if all(sizes) else None,
        }

    out = {}
    for h in ["auto", *heights]:
        p = pick(h, cap=True)
        if p:
            out[h] = p
    best = pick("auto", cap=False)
    if "auto" in out and best and (best["res"] or 0) > (out["auto"]["res"] or 0):
        out["auto"]["capped"] = True
    return out


def task_files(tid: str) -> list[Path]:
    """Готовые файлы задачи (без недокачанных кусков), по порядку."""
    return [p for p in sorted(config.DOWNLOAD_DIR.glob(f"{tid}.*"))
            if p.is_file() and p.suffix.lower() not in _PARTIAL_SUFFIXES
            and ".part-" not in p.name]


def finalize_partial(tid: str) -> str | None:
    """Превратить прерванную запись эфира в готовый файл: берём самый
    крупный кусок и снимаем суффикс .part (MPEG-TS остаётся проигрываемым)."""
    best, best_size = None, 0
    for p in config.DOWNLOAD_DIR.glob(f"{tid}.*"):
        if p.suffix in (".ytdl", ".temp"):
            continue
        try:
            sz = p.stat().st_size
        except OSError:
            continue
        if sz > best_size:
            best, best_size = p, sz
    if not best:
        return None
    if best.name.endswith(".part"):
        final = best.with_name(best.name[:-len(".part")])
        try:
            best.replace(final)
            return str(final)
        except OSError:
            return str(best)
    return str(best)


class _QuietLogger:
    """Перехватывает вывод yt-dlp, чтобы ссылки не попадали в журнал.

    Опции quiet и no_warnings глушат обычные сообщения, но ОШИБКИ yt-dlp
    всё равно печатает в stderr — вместе с полным адресом, который вставил
    пользователь. systemd подхватывает stderr, и ссылки оседают в journald,
    хотя сервис обещает их не записывать.

    Текст ошибки нам всё равно возвращается через исключение, поэтому
    здесь достаточно ничего не печатать; для диагностики оставляем только
    домен, без пути и параметров.
    """

    def debug(self, msg):
        pass

    def info(self, msg):
        pass

    def warning(self, msg):
        pass

    def error(self, msg):
        # Не логируем НИЧЕГО из текста ошибки. Вырезать оттуда ссылку
        # недостаточно: yt-dlp подставляет в сообщение идентификатор,
        # выкроенный из пути, и в нём может оказаться токен из адреса
        # (проверено на реальной ссылке). Домен и класс ошибки пишутся
        # отдельно (jobrunner) — этого хватает для диагностики.
        pass


def _host_of(url: str) -> str:
    """Домен для журнала. Полный URL не пишем — это приватность пользователя."""
    try:
        return urlparse(url).hostname or "?"
    except ValueError:
        return "?"


def _clean_err(msg: str) -> str:
    """Подготовить текст ошибки yt-dlp для показа пользователю.

    Сообщения yt-dlp/ffmpeg полезны, но могут содержать локальные пути,
    имя пользователя и внутренние адреса — наружу это отдавать нельзя.
    """
    msg = re.sub(r"\x1b\[[0-9;]*m", "", msg)                 # ANSI
    msg = msg.replace("ERROR:", "").strip()
    # Только пути в файловой системе. Общая регулярка на «слэши» съедала
    # путь внутри URL и превращала ссылку пользователя в «https:/<путь>»,
    # делая сообщение бесполезным.
    msg = re.sub(r"(?<![\w/:])/(?:home|root|tmp|var|etc|usr|opt|srv|proc)"
                 r"(?:/[\w.\-]+)*", "<путь>", msg)
    msg = re.sub(r"\b\d{1,3}(\.\d{1,3}){3}\b", "<адрес>", msg)   # IPv4
    msg = re.sub(r"\b(?:127\.0\.0\.1|localhost)(?::\d+)?\b", "<адрес>", msg)

    # Самая частая ошибка — ссылка, для которой у yt-dlp нет экстрактора
    # (например, аудио ВКонтакте). Сырая формулировка ничего не объясняет.
    if "Unsupported URL" in msg:
        return ("Этот сайт или тип ссылки не поддерживается. "
                "Проверьте, что это страница видео, а не аудио или плейлиста.")
    if "Private video" in msg or "private" in msg.lower():
        return "Это приватное видео — доступ к нему закрыт"
    if "Video unavailable" in msg:
        return "Видео недоступно"
    if "unable to obtain file audio codec" in msg:
        return "В этом ролике нет звука — его можно скачать только как видео"
    if "age" in msg.lower() and "restrict" in msg.lower():
        return "Видео с возрастным ограничением — скачать нельзя"
    return msg[:300] if msg else "Ошибка скачивания"


def pretty_filename(title: str, ext: str) -> str:
    """Имя, которое увидит пользователь. Кириллицу сохраняем — её корректно
    закодирует Content-Disposition (RFC 5987). Убираем только то, что ломает
    файловые системы."""
    name = (title or "видео").strip()
    name = re.sub(r"[\\/:*?\"<>|\x00-\x1f]", "", name)   # запрещённые символы
    name = re.sub(r"\s+", " ", name).strip(" .")          # схлопнуть пробелы, снять точки по краям
    if not name:
        name = "видео"
    return name[:120] + ext
