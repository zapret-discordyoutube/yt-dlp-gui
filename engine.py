"""Разбор ссылок для Go-сервера: постоянный процесс с yt-dlp в памяти.

Сервер (server/engine.go) держит несколько таких процессов и обменивается с
ними JSON-строками: запрос {"id", "op": "probe", "url"} — ответ с тем же id.
Загрузки сюда не ходят: их выполняет jobrunner, по процессу на задачу.

Ответ: {"id", "ok": true, "result": <для страницы>, "info": <разбор для
загрузки или null>, "video_size", "portrait", "multi"} либо
{"id", "ok": false, "kind": "value" | "download" | "internal", "error"}.

Запрос с "op": "info" — разбор без ответа для страницы, только ради ссылок.
"""
from __future__ import annotations

import json
import os
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import yt_dlp

import config
import downloader as dl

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


def fresh_info(url: str) -> dict:
    """Новый разбор ролика ради свежих ссылок (просит server/ytlinks.go)."""
    return {"info": dl.unselected_info(dl._probe_extract(url, config.PROXY or None))}


def handle(req: dict) -> dict:
    try:
        return {"id": req.get("id"), "ok": True,
                **(fresh_info if req.get("op") == "info" else probe)(req["url"])}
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
            send(handle(req))
        except (BrokenPipeError, ValueError):
            pass
        except TypeError:                        # разбор не сериализуется
            send({"id": req.get("id"), "ok": False, "kind": "internal", "error": ""})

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
