"""Разбор ссылок для Go-сервера: постоянный процесс с yt-dlp в памяти.

Сервер (server/engine.go) держит несколько таких процессов и обменивается с
ними JSON-строками: запрос {"id", "op": "probe", "url"} — ответ с тем же id.
Загрузки сюда не ходят: их выполняет jobrunner, по процессу на задачу.

Ответ: {"id", "ok": true, "result": <для страницы>, "info": <разбор для
загрузки или null>, "video_size", "portrait", "multi"} либо
{"id", "ok": false, "kind": "value" | "download" | "internal", "error"}.

Вдогонку может прийти {"refresh": true, "url", "info"}: ссылки разбора оказались
негодными (см. racefd.link_ok), вот свежие. Ответ странице проверки не ждёт.
"""
from __future__ import annotations

import json
import os
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import yt_dlp

import downloader as dl
import racefd

THREADS = int(os.environ.get("YTG_PROBE_THREADS", "16"))


def probe(url: str) -> dict:
    result = dl.probe(url)
    if result.get("is_playlist"):
        return {"result": result}
    info = dl.cached_info(url, bool(result.get("via_egress")))
    return {
        "result": result,
        "info": info,
        # Размер ролика «в лучшем качестве» для ленты: считается селектором
        # yt-dlp, поэтому здесь, а не в Go.
        "video_size": dl.video_size(info, url) if info else None,
        "portrait": dl.is_portrait(info) if info else False,
        "multi": dl.multi_post(url),
    }


def refresh(url: str, info: dict | None) -> dict | None:
    """Свежий разбор, если по ссылкам этого YouTube не отдаёт файл целиком."""
    if not info or not dl.is_youtube(url):
        return None
    for attempt in range(3):
        files = [f for f in info.get("formats") or [] if racefd.suitable(f, {})]
        f = max(files, key=lambda f: racefd._size_of(f) or 0, default=None)
        if f is None or racefd.link_ok(f["url"], racefd._size_of(f), f.get("http_headers")):
            return info if attempt else None
        try:
            info = dl.unselected_info(dl._probe_extract(url, None))
        except yt_dlp.utils.DownloadError:
            return None
    return None


def handle(req: dict) -> dict:
    try:
        return {"id": req.get("id"), "ok": True, **probe(req["url"])}
    except ValueError as e:
        return {"id": req.get("id"), "ok": False, "kind": "value", "error": str(e)}
    except yt_dlp.utils.DownloadError as e:
        return {"id": req.get("id"), "ok": False, "kind": "download",
                "error": dl._clean_err(str(e))}
    except Exception as e:                       # noqa: BLE001
        # Без текста: в нём бывает ссылка пользователя.
        print(f"[probe] внутренний сбой: {type(e).__name__}", file=sys.stderr, flush=True)
        return {"id": req.get("id"), "ok": False, "kind": "internal", "error": ""}


def main() -> int:
    # stdout занят протоколом: случайная печать библиотек уходит в /dev/null.
    out = os.fdopen(os.dup(1), "w", encoding="utf-8")
    devnull = os.open(os.devnull, os.O_WRONLY)
    os.dup2(devnull, 1)
    lock = threading.Lock()

    def send(msg: dict) -> None:
        line = json.dumps(msg, ensure_ascii=False)
        with lock:
            out.write(line + "\n")
            out.flush()

    def work(req: dict) -> None:
        try:
            reply = handle(req)
            send(reply)
        except (BrokenPipeError, ValueError):
            return
        except TypeError:                        # разбор не сериализуется
            send({"id": req.get("id"), "ok": False, "kind": "internal", "error": ""})
            return
        try:
            if reply["ok"] and not reply["result"].get("via_egress"):
                fresh = refresh(req["url"], reply.get("info"))
                if fresh:
                    send({"refresh": True, "url": req["url"], "info": fresh})
        except Exception as e:                   # noqa: BLE001 — забота, не обязанность
            print(f"[probe] проверка ссылок не удалась: {type(e).__name__}",
                  file=sys.stderr, flush=True)

    send({"hello": True, "version": yt_dlp.version.__version__})
    with ThreadPoolExecutor(THREADS) as pool:
        for line in sys.stdin:
            try:
                req = json.loads(line)
            except ValueError:
                continue
            pool.submit(work, req)
    return 0


if __name__ == "__main__":
    sys.exit(main())
