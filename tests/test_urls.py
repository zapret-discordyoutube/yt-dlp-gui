"""Разбор ссылок, защита от SSRF и path traversal, имена файлов."""
import pytest

import config
import downloader as dl


# --- validate_url -----------------------------------------------------------


# --- canonical_url ----------------------------------------------------------

@pytest.mark.parametrize("given,expected", [
    ("https://www.youtube.com/watch?v=aqz-KE-bpKQ",
     "https://www.youtube.com/watch?v=aqz-KE-bpKQ"),
    ("https://youtu.be/aqz-KE-bpKQ?t=30",
     "https://www.youtube.com/watch?v=aqz-KE-bpKQ"),
    ("https://m.youtube.com/watch?v=aqz-KE-bpKQ&list=PL1&index=4",
     "https://www.youtube.com/watch?v=aqz-KE-bpKQ"),
    ("https://www.youtube.com/shorts/abc123DEF45",
     "https://www.youtube.com/watch?v=abc123DEF45"),
    ("https://vk.ru/video-20225241_456251102",
     "https://vkvideo.ru/video-20225241_456251102"),
    ("https://vkvideo.ru/video-20225241_456251102?t=5",
     "https://vkvideo.ru/video-20225241_456251102"),
])
def test_canonical_url_collapses_same_video(given, expected):
    assert dl.canonical_url(given) == expected


def test_canonical_url_strips_secrets():
    """Лента публичная: токены из ссылки публиковать нельзя."""
    out = dl.canonical_url(
        "https://example.com/v?token=SECRET&api_key=K&id=7&utm_source=tg")
    assert "SECRET" not in out and "api_key" not in out
    assert "id=7" in out


def test_canonical_url_is_stable():
    """Порядок параметров и регистр хоста не должны плодить дубликаты."""
    a = dl.canonical_url("https://Example.com/p?b=2&a=1")
    b = dl.canonical_url("https://example.com/p/?a=1&b=2")
    assert a == b


def test_canonical_url_keeps_what_identifies_resource():
    """Порт, схема и якорь отличают один ресурс от другого.

    Раньше все три отбрасывались: ролики с разных портов схлопывались в
    одну запись ленты, http-only сайт получал нерабочую https-ссылку, а
    одностраничные приложения, где идентификатор живёт в якоре, сливались
    все вместе.
    """
    assert dl.canonical_url("https://e.com:8443/v/1") != \
           dl.canonical_url("https://e.com:9090/v/1")
    assert dl.canonical_url("http://e.com/v/1").startswith("http://")
    assert dl.canonical_url("https://s.com/#/video/111") != \
           dl.canonical_url("https://s.com/#/video/222")


def test_canonical_url_brackets_ipv6():
    out = dl.canonical_url("http://[2001:db8::1]:8080/v")
    assert out == "http://[2001:db8::1]:8080/v"


def test_canonical_url_survives_garbage():
    for bad in ["", "не ссылка", "https://"]:
        dl.canonical_url(bad)      # не должно бросать


# --- safe_download_path -----------------------------------------------------


# --- pretty_filename --------------------------------------------------------

def test_pretty_filename_keeps_cyrillic():
    assert dl.pretty_filename("Ролик про кота", ".mp4") == "Ролик про кота.mp4"


def test_pretty_filename_handles_trailing_dots():
    """Заголовок, кончающийся точками, когда-то вырождался в '..' и ломал
    выдачу файла — регрессия на этот случай."""
    out = dl.pretty_filename("стало еще хуже..", ".mp4")
    assert out == "стало еще хуже.mp4"
    assert not out.startswith(".")


def test_pretty_filename_strips_dangerous_chars():
    out = dl.pretty_filename('a/b\\c:d*e?f"g<h>i|j\r\n', ".mp3")
    for ch in '/\\:*?"<>|\r\n':
        assert ch not in out


def test_pretty_filename_never_empty():
    assert dl.pretty_filename("", ".mp4").endswith(".mp4")
    assert len(dl.pretty_filename("", ".mp4")) > 4
    assert dl.pretty_filename("///", ".mp4").endswith(".mp4")


def test_pretty_filename_truncates():
    out = dl.pretty_filename("я" * 500, ".mp4")
    assert len(out) <= 124
