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


def suitable(info: dict, params: dict) -> bool:
    """Прямой https-файл с googlevideo известного размера и без прокси:
    ссылка привязана к адресу, а сервер ходит только со своего."""
    if params.get("proxy") or info.get("protocol") != "https":
        return False
    host = urlparse(info.get("url") or "").hostname or ""
    return host.endswith(".googlevideo.com") and bool(size_of(info))


def section_formats(info: dict) -> list[dict]:
    """Выбранные дорожки с полями ролика (как их видит загрузчик одной)."""
    reqs = info.get("requested_formats")
    if not reqs:
        return [info]
    base = {k: v for k, v in info.items() if k != "requested_formats"}
    return [{**base, **f} for f in reqs]


def partial_ok(formats: list[dict], params: dict) -> bool:
    """Отрезок можно качать «по запросу»: все дорожки — файлы googlevideo."""
    return bool(formats) and all(suitable(f, params) for f in formats)


def _track(f: dict) -> dict:
    return {"format_id": f.get("format_id") or "", "url": f["url"], "size": size_of(f),
            "headers": {k: str(v) for k, v in (f.get("http_headers") or {}).items()}}


class Refused(yt_dlp.utils.DownloadCancelled):
    """Сервер отказал по пределу: "size" (размер) или "disk" (место). Отмена, а
    не ошибка: пробовать следующий ролик плейлиста тоже незачем."""


class Server:
    """Разговор с сервером. Ответы ждём в том же потоке, что и просили."""

    def __init__(self, emit, readline=None) -> None:
        self._emit = emit
        self._readline = readline or sys.stdin.readline
        self._no = 0                        # номер просьбы: ответы на старую — мимо
        self._batch: list[tuple | None] = []
        self._ready: dict[tuple, str] = {}  # дорожка -> имя готового файла
        self.max_bytes = 0

    @staticmethod
    def _key(f: dict) -> tuple:
        return f.get("id"), f.get("format_id"), size_of(f)

    def _reply(self) -> dict:
        line = self._readline()
        if not line:
            raise EOFError("сервер закрыл связь")
        return json.loads(line)

    def start(self, formats: list[dict]) -> None:
        """Начать все дорожки сразу: видео и звук качаются одновременно."""
        self._no += 1
        self._batch = [self._key(f) for f in formats]
        self._ready.clear()
        first = formats[0]
        self._emit(ev="fetch", batch=self._no, page=first.get("webpage_url") or first.get("original_url") or "",
                   index=int(first.get("playlist_index") or 0), max_bytes=self.max_bytes,
                   tracks=[_track(f) for f in formats])

    def take(self, f: dict) -> str:
        """Дождаться дорожки. Возвращает имя файла в папке загрузок."""
        key = self._key(f)
        if key not in self._batch:
            self.start([f])
        while key not in self._ready:
            r = self._reply()
            if r.get("batch") != self._no:
                continue
            if r.get("fatal"):
                raise Refused(r["fatal"])
            if not r.get("ok"):
                self._batch = []
                raise OSError(r.get("error") or "загрузка не удалась")
            self._ready[self._batch[r["track"]]] = r["path"]
        self._batch[self._batch.index(key)] = None
        return self._ready.pop(key)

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

    def section_done(self) -> None:
        self._emit(ev="section_done")


_server: Server | None = None


class GoFD(FileDownloader):
    """Загрузчик yt-dlp, который просит сервер. Прогресс сервер ведёт сам."""

    def real_download(self, filename, info_dict):
        try:
            path = _server.take(info_dict)
        except (OSError, EOFError, ValueError) as e:
            self.report_error(str(e))
            return False
        os.replace(config.DOWNLOAD_DIR / os.path.basename(path), filename)
        return True


def install(server: Server) -> None:
    """Подставить GoFD в выбор загрузчика yt-dlp (в этом процессе)."""
    global _server
    first = _server is None
    _server = server
    if not first:
        return
    ydl_mod = sys.modules["yt_dlp.YoutubeDL"]
    original = ydl_mod.get_suitable_downloader

    def pick(info_dict, params=None, *args, **kwargs):
        if params is not None and suitable(info_dict, params):
            return GoFD
        return original(info_dict, params, *args, **kwargs)

    ydl_mod.get_suitable_downloader = pick


class FetchPP(PostProcessor):
    """Перед скачиванием (before_dl): начать все дорожки ролика сразу, а
    отрезок перевести на локальные ссылки.

    Отрезок режет один ffmpeg (FFmpegFD), читая по индексу файла только нужное;
    байты ему отдаёт сервер. Дорожки для этого не годятся (HLS и т.п.) — отрезок
    снимается: ролик качается целиком, а режет его исполнитель (on_fallback)."""

    def __init__(self, ydl, server: Server, full_duration: float | None = None,
                 on_fallback=lambda: None, on_start=lambda info: None) -> None:
        super().__init__(ydl)
        self._ydl = ydl
        self._server = server
        self.full_duration = full_duration
        self.on_fallback = on_fallback
        self.on_start = on_start
        self._open = False

    def run(self, info: dict):
        self.on_start(info)
        start, end = info.get("section_start"), info.get("section_end")
        formats = section_formats(info)
        if start is None and end is None:
            ours = [f for f in formats if suitable(f, self._ydl.params)]
            if ours:
                self._server.start(ours)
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
