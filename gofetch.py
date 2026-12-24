"""Дорожки YouTube качает сервер на Go, а не yt-dlp.

yt-dlp выбирает форматы, склеивает и встраивает обложки; байты с
googlevideo.com приносит server/fetch.go: много соединений, замена негодных
ссылок, видео и звук одновременно. Разговор идёт по тем же трубам, что и вся
задача: просьба — событием в stdout, ответ — строкой в stdin (протокол описан
в server/jobfetch.go).

Прочие сайты, HLS и загрузки через прокси остаются штатным загрузчикам yt-dlp.
"""
from __future__ import annotations

import json
import os
import re
import sys
from urllib.parse import urlparse

import yt_dlp
from yt_dlp.downloader.common import FileDownloader
from yt_dlp.postprocessor.common import PostProcessor

import config


def size_of(info: dict) -> int | None:
    size = info.get("filesize")
    if size:
        return int(size)
    m = re.search(r"[?&]clen=(\d+)", info.get("url") or "")
    return int(m.group(1)) if m else None


def is_video_server(info: dict, params: dict) -> bool:
    """Прямой https-файл с googlevideo известного размера и без прокси:
    ссылка привязана к адресу, а сервер ходит только со своего."""
    if params.get("proxy") or info.get("protocol") != "https":
        return False
    host = urlparse(info.get("url") or "").hostname or ""
    return host.endswith(".googlevideo.com") and bool(size_of(info))


# Меньше — одним запросом быстрее: много соединений не успевают разогнаться.
DIRECT_MIN_BYTES = 8 << 20


def is_direct(info: dict, params: dict) -> bool:
    """Большой прямой файл любого другого сайта (VK и т.п.): yt-dlp тянул бы
    его одним соединением. Умеет ли сайт отдавать куски, проверит сервер; нет —
    файл качает штатный загрузчик (Unsupported)."""
    if (params.get("proxy") or info.get("protocol") not in ("https", "http") or info.get("is_live")
            or info.get("impersonate") or info.get("fragments") or info.get("request_data")
            or not (info.get("url") or "").startswith(("https://", "http://"))):
        return False
    host = urlparse(info["url"]).hostname or ""
    if host.endswith(".googlevideo.com"):
        return False
    # Ни размера, ни битрейта (так у VK) — прикидываем по высоте кадра; точный
    # размер сервер спросит у сайта.
    kbps = info.get("tbr") or (info.get("height") or 0) * 2
    size = (info.get("filesize") or info.get("filesize_approx")
            or kbps * 125 * (info.get("duration") or 0))
    return size >= DIRECT_MIN_BYTES


def suitable(info: dict, params: dict) -> bool:
    return is_video_server(info, params) or is_direct(info, params)


def section_formats(info: dict) -> list[dict]:
    """Выбранные дорожки с полями ролика (как их видит загрузчик одной)."""
    reqs = info.get("requested_formats")
    if not reqs:
        return [info]
    base = {k: v for k, v in info.items() if k != "requested_formats"}
    return [{**base, **f} for f in reqs]


def partial_ok(formats: list[dict], params: dict) -> bool:
    """Отрезок можно качать «по запросу»: все дорожки — файлы googlevideo."""
    return bool(formats) and all(is_video_server(f, params) for f in formats)


def _track(f: dict, cookies=lambda url: None) -> dict:
    direct = not (urlparse(f["url"]).hostname or "").endswith(".googlevideo.com")
    headers = {k: str(v) for k, v in (f.get("http_headers") or {}).items()}
    if direct and (cookie := cookies(f["url"])):
        headers["Cookie"] = cookie
    return {"format_id": f.get("format_id") or "", "url": f["url"], "direct": direct,
            "size": 0 if direct else size_of(f), "headers": headers}


def merge_container(info: dict, ours: list[dict]) -> str:
    """Контейнер, если дорожки можно склеить на ходу: ровно видео и звук, оба
    качает сервер, и yt-dlp собирался их именно склеить."""
    reqs = info.get("requested_formats") or []
    if len(reqs) != 2 or len(ours) != 2 or info.get("ext") not in ("mp4", "mkv", "webm"):
        return ""
    v, a = reqs
    if (v.get("vcodec") in (None, "none") or v.get("acodec") != "none"
            or a.get("acodec") in (None, "none") or a.get("vcodec") != "none"):
        return ""
    return info["ext"]


class Refused(yt_dlp.utils.DownloadCancelled):
    """Сервер отказал по пределу: "size" (размер) или "disk" (место). Отмена, а
    не ошибка: пробовать следующий ролик плейлиста тоже незачем."""


class Unsupported(Exception):
    """Сервер не взялся за этот файл — его качает штатный загрузчик."""


class Server:
    """Разговор с сервером. Ответы ждём в том же потоке, что и просили."""

    def __init__(self, emit, readline=None) -> None:
        self._emit = emit
        self._readline = readline or sys.stdin.readline
        self._no = 0                        # номер просьбы: ответы на старую — мимо
        self._batch: list[tuple | None] = []
        self._ready: dict[tuple, str] = {}  # дорожка -> имя готового файла
        self._declined: set[tuple] = set()  # от этих сервер отказался
        self._merged: str | None = None     # склеенный на ходу файл; "" — ещё ждём
        self.max_bytes = 0
        self.cookies = lambda url: None     # заголовок Cookie для ссылки

    @staticmethod
    def _key(f: dict) -> tuple:
        return f.get("id"), f.get("format_id"), f.get("url")

    def _reply(self) -> dict:
        line = self._readline()
        if not line:
            raise EOFError("сервер закрыл связь")
        return json.loads(line)

    def start(self, formats: list[dict], merge: str = "") -> None:
        """Начать все дорожки сразу: видео и звук качаются одновременно, а с
        merge ("mp4", "mkv", "webm") ещё и склеиваются на ходу."""
        self._merged = "" if merge else None
        self._no += 1
        self._batch = [self._key(f) for f in formats]
        self._ready.clear()
        self._declined.clear()
        first = formats[0]
        self._emit(ev="fetch", batch=self._no, merge=merge, page=first.get("webpage_url") or first.get("original_url") or "",
                   index=int(first.get("playlist_index") or 0), max_bytes=self.max_bytes,
                   tracks=[_track(f, self.cookies) for f in formats])

    def take(self, f: dict) -> str:
        """Дождаться дорожки. Возвращает имя файла в папке загрузок."""
        key = self._key(f)
        if key in self._declined:
            self._declined.discard(key)
            raise Unsupported
        if key not in self._batch:
            self.start([f])
        while key not in self._ready:
            r = self._reply()
            if r.get("batch") != self._no:
                continue
            if "merged" in r:
                if self._merged is not None:
                    self._merged = r["merged"] or None
                continue
            if r.get("fatal"):
                raise Refused(r["fatal"])
            if r.get("unsupported"):
                self._merged = None         # без этой дорожки склейка на ходу невозможна
                k = self._batch[r["track"]]
                self._batch[r["track"]] = None
                if k == key:
                    raise Unsupported
                self._declined.add(k)
                continue
            if not r.get("ok"):
                self._batch = []
                raise OSError(r.get("error") or "загрузка не удалась")
            self._ready[self._batch[r["track"]]] = r["path"]
        self._batch[self._batch.index(key)] = None
        return self._ready.pop(key)

    def merged(self) -> str | None:
        """Имя файла, склеенного на ходу, или None — клеить самим."""
        while self._merged == "":
            r = self._reply()
            if r.get("batch") == self._no and "merged" in r:
                self._merged = r["merged"] or None
        name, self._merged = self._merged, None
        return name

    def section(self, formats: list[dict], clip_bytes: list[int], est_total: int) -> list[str]:
        first = formats[0]
        self._no += 1
        self._emit(ev="section", batch=self._no, page=first.get("webpage_url") or "", est_total=est_total,
                   clip_bytes=clip_bytes, tracks=[_track(f) for f in formats])
        r = self._reply()
        while r.get("batch") != self._no:
            r = self._reply()
        if not r.get("ok"):
            raise OSError(r.get("error") or "загрузка не удалась")
        return r["urls"]

    def mp3(self, src: str, dst: str) -> bool:
        """Закодировать MP3 на всех ядрах (server/mp3.go). False — не взялся."""
        self._no += 1
        self._emit(ev="mp3", batch=self._no, src=os.path.basename(src), dst=os.path.basename(dst))
        r = self._reply()
        while r.get("batch") != self._no:
            r = self._reply()
        return bool(r.get("ok"))

    def section_done(self) -> None:
        self._emit(ev="section_done")


_server: Server | None = None
_original = None        # выбор загрузчика самого yt-dlp


class GoFD(FileDownloader):
    """Загрузчик yt-dlp, который просит сервер. Прогресс сервер ведёт сам."""

    def real_download(self, filename, info_dict):
        try:
            path = _server.take(info_dict)
        except Unsupported:
            fd = _original(info_dict, self.params)(self.ydl, self.params)
            for hook in self._progress_hooks:
                if hook != self.report_progress:        # свой у него уже есть
                    fd.add_progress_hook(hook)
            return fd.real_download(filename, info_dict)
        except (OSError, EOFError, ValueError) as e:
            self.report_error(str(e))
            return False
        os.replace(config.DOWNLOAD_DIR / os.path.basename(path), filename)
        return True


def install(server: Server) -> None:
    """Подставить GoFD в выбор загрузчика yt-dlp (в этом процессе)."""
    global _server, _original
    _server = server
    if _original is not None:
        return
    ydl_mod = sys.modules["yt_dlp.YoutubeDL"]
    _original = ydl_mod.get_suitable_downloader

    def pick(info_dict, params=None, *args, **kwargs):
        # Отрезок (section_*) режет ffmpeg, читая ссылку сам.
        if (params is not None and suitable(info_dict, params)
                and info_dict.get("section_start") is None and info_dict.get("section_end") is None):
            return GoFD
        return _original(info_dict, params, *args, **kwargs)

    ydl_mod.get_suitable_downloader = pick

    from yt_dlp.postprocessor.ffmpeg import FFmpegExtractAudioPP, FFmpegMergerPP

    class GoMergerPP(FFmpegMergerPP):
        def run(self, info):
            name = _server.merged()
            if not name:
                return super().run(info)
            os.replace(config.DOWNLOAD_DIR / os.path.basename(name), info["filepath"])
            return info["__files_to_merge"], info

    ydl_mod.FFmpegMergerPP = GoMergerPP
    encode = FFmpegExtractAudioPP.run_ffmpeg

    def run_ffmpeg(self, path, out_path, codec, more_opts):
        if codec == "libmp3lame" and list(more_opts) == ["-b:a", "192.0k"] and _server.mp3(path, out_path):
            return None
        return encode(self, path, out_path, codec, more_opts)

    FFmpegExtractAudioPP.run_ffmpeg = run_ffmpeg


class FetchPP(PostProcessor):
    """Перед скачиванием (before_dl): начать все дорожки ролика сразу, а
    отрезок перевести на локальные ссылки.

    Отрезок режет один ffmpeg (FFmpegFD), читая по индексу файла только нужное;
    байты ему отдаёт сервер. Дорожки для этого не годятся (HLS и т.п.) — отрезок
    снимается: ролик качается целиком, а режет его исполнитель (on_fallback)."""

    def __init__(self, ydl, server: Server, full_duration: float | None = None,
                 on_fallback=lambda: None, on_start=lambda info: None,
                 sections: bool = False) -> None:
        super().__init__(ydl)
        self._ydl = ydl
        self._server = server
        self.full_duration = full_duration
        self.on_fallback = on_fallback
        self.on_start = on_start
        # Отрезки берём на себя только у YouTube: прочим сайтам их режет сам
        # yt-dlp — ffmpeg читает ссылку, скачивая только нужное.
        self.sections = sections
        server.cookies = ydl.cookiejar.get_cookie_header
        self._open = False

    def run(self, info: dict):
        self.on_start(info)
        start, end = info.get("section_start"), info.get("section_end")
        formats = section_formats(info)
        if start is None and end is None:
            ours = [f for f in formats if suitable(f, self._ydl.params)]
            if ours:
                self._server.start(ours, merge_container(info, ours))
            return [], info
        if not self.sections:
            return [], info
        if not partial_ok(formats, self._ydl.params):
            for k in ("section_start", "section_end", "section_title", "section_number"):
                info.pop(k, None)
            self.on_fallback()
            return self.run(info)
        self.close()                        # прошлая попытка (повторный разбор)
        clip_len = (end if end not in (None, float("inf")) else (self.full_duration or 0)) - (start or 0)
        clip = [int(size_of(f) * min(1.0, clip_len / self.full_duration))
                if self.full_duration and clip_len > 0 else 0 for f in formats]
        # FFmpegFD передаёт ffmpeg прокси через окружение; к серверу — напрямую.
        np = os.environ.get("no_proxy", "")
        if "127.0.0.1" not in np:
            os.environ["no_proxy"] = ",".join(x for x in (np, "127.0.0.1", "localhost") if x)
        urls = self._server.section(formats, clip, sum(clip))
        self._open = True
        local = [{**f, "url": u, "protocol": "http", "http_headers": {}}
                 for f, u in zip(info.get("requested_formats") or [info], urls)]
        if info.get("requested_formats"):
            info["requested_formats"] = local
        else:
            info.update(url=urls[0], protocol="http", http_headers={})
        return [], info

    def close(self) -> None:
        if self._open:
            self._open = False
            self._server.section_done()
