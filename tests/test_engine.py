"""Протокол разборщика (engine.py) — то, что читает сервер на Go."""
import json

import config
import downloader as dl
import engine


def test_probe_gives_page_answer_and_info_for_download(monkeypatch, fake_info):
    monkeypatch.setattr(dl, "_probe_extract", lambda url, proxy: dict(fake_info))
    r = engine.handle({"id": 7, "op": "probe", "url": "https://example.com/watch?v=abc123"})
    assert r["ok"] and r["id"] == 7
    assert r["result"]["title"] == "Тестовый ролик"
    assert r["info"]["formats"] and "requested_formats" not in r["info"]
    assert r["multi"] is None and r["portrait"] is False
    json.dumps(r)                              # уходит в трубу одной строкой


def test_expected_refusals_keep_their_code(monkeypatch, fake_info):
    monkeypatch.setattr(dl, "_probe_extract",
                        lambda url, proxy: {**fake_info, "duration": config.MAX_DURATION_SEC + 1})
    r = engine.handle({"id": 1, "url": "https://example.com/v"})
    assert (r["ok"], r["kind"], r["error"]) == (False, "value", "too_long")


def test_internal_failure_does_not_leak_the_link(monkeypatch, capsys):
    def boom(url):
        raise RuntimeError(url)
    monkeypatch.setattr(dl, "probe", boom)
    r = engine.handle({"id": 1, "url": "https://example.com/SECRET"})
    assert r["kind"] == "internal" and "SECRET" not in json.dumps(r)
    assert "SECRET" not in capsys.readouterr().err


def test_task_proxy_uses_egress_only_when_asked(monkeypatch):
    monkeypatch.setattr(config, "EGRESS_PROXY", "socks5h://127.0.0.1:1")
    monkeypatch.setattr(config, "PROXY", "")
    assert dl.task_proxy("https://example.com/v", False) is None
    assert dl.task_proxy("https://example.com/v", True) == "socks5h://127.0.0.1:1"


def test_cache_keeps_different_videos_apart():
    """Параметр key — часть адреса ролика, а не мусор (в ленту он не идёт)."""
    assert dl._cache_key("https://example.com/w?key=1") != dl._cache_key("https://example.com/w?key=2")
    assert dl._cache_key("https://youtu.be/aqz-KE-bpKQ?si=1") == \
        dl._cache_key("https://www.youtube.com/watch?v=aqz-KE-bpKQ&t=5")


def test_info_op_returns_only_the_extraction(monkeypatch, fake_info):
    monkeypatch.setattr(dl, "_probe_extract", lambda url, proxy: dict(fake_info))
    r = engine.handle({"id": 3, "op": "info", "url": "https://example.com/v"})
    assert r["ok"] and r["info"]["formats"] and "result" not in r
