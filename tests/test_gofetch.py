"""Разговор исполнителя с сервером: просьба в stdout, ответ в stdin."""
import json

import pytest
import yt_dlp

import config
import gofetch

HOST = "https://rr1---sn-x.googlevideo.com/videoplayback"


def track(fid, size=1000, **kw):
    return {"id": "v", "format_id": fid, "protocol": "https", "filesize": size, "url": f"{HOST}?itag={fid}", **kw}


class Pipe:
    """Сервер понарошку: запоминает просьбы и отдаёт заготовленные ответы."""

    def __init__(self):
        self.asked, self.answers = [], []

    def emit(self, **ev):
        self.asked.append(ev)

    def readline(self):
        return json.dumps(self.answers.pop(0)) + "\n" if self.answers else ""


@pytest.fixture
def pipe():
    return Pipe()


@pytest.fixture
def server(pipe):
    return gofetch.Server(pipe.emit, pipe.readline)


@pytest.mark.parametrize("info,params,expected", [
    (track("137"), {}, True),
    ({"protocol": "https", "url": f"{HOST}?clen=300000"}, {}, True),
    ({"protocol": "https", "url": HOST}, {}, False),                      # размер неизвестен
    (track("616", protocol="m3u8_native"), {}, False),
    (track("1", url="https://example.com/v.mp4"), {}, False),
    (track("1", url="https://googlevideo.com.evil.example/v"), {}, False),
    (track("137"), {"proxy": "socks5h://127.0.0.1:1"}, False),            # сервер ходит только напрямую
])
def test_suitable(info, params, expected):
    assert gofetch.suitable(info, params) is expected


def test_tracks_are_asked_together_and_taken_in_any_order(server, pipe):
    v, a = track("137", 5000), track("140", 700)
    server.start([v, a])
    assert [t["format_id"] for t in pipe.asked[0]["tracks"]] == ["137", "140"]
    pipe.answers = [{"batch": 1, "track": 1, "ok": True, "path": "t.2.part-go"},
                    {"batch": 1, "track": 0, "ok": True, "path": "t.1.part-go"}]
    assert server.take(v) == "t.1.part-go" and server.take(a) == "t.2.part-go"
    assert len(pipe.asked) == 1


def test_answers_to_an_old_request_are_skipped(server, pipe):
    v = track("137")
    server.start([v])
    pipe.answers = [{"batch": 1, "track": 0, "ok": False, "error": "нет"}]
    with pytest.raises(OSError):
        server.take(v)
    pipe.answers = [{"batch": 1, "track": 0, "ok": True, "path": "old"},
                    {"batch": 2, "track": 0, "ok": True, "path": "new"}]
    assert server.take(v) == "new"            # дорожку просят заново


def test_limits_stop_the_whole_task(server, pipe):
    pipe.answers = [{"batch": 1, "track": 0, "ok": False, "fatal": "size"}]
    with pytest.raises(yt_dlp.utils.DownloadCancelled) as e:
        server.take(track("137"))
    assert isinstance(e.value, gofetch.Refused) and str(e.value) == "size"


def test_server_gone_is_an_error_not_a_hang(server):
    with pytest.raises(EOFError):
        server.take(track("137"))


def test_downloader_moves_the_ready_file(server, pipe, tmp_path):
    (config.DOWNLOAD_DIR / "t.1.part-go").write_bytes(b"data")
    pipe.answers = [{"batch": 1, "track": 0, "ok": True, "path": "t.1.part-go"}]
    gofetch._server = server
    ydl = yt_dlp.YoutubeDL({"quiet": True, "no_warnings": True})
    out = tmp_path / "v.mp4"
    assert gofetch.GoFD(ydl, ydl.params).real_download(str(out), track("137"))
    assert out.read_bytes() == b"data"


def test_section_gets_local_links(server, pipe):
    ydl = yt_dlp.YoutubeDL({"quiet": True, "no_warnings": True})
    pp = gofetch.FetchPP(ydl, server, full_duration=100)
    info = {"id": "v", "webpage_url": "https://www.youtube.com/watch?v=v", "section_start": 10, "section_end": 20,
            "requested_formats": [track("137", 10000), track("140", 1000)]}
    pipe.answers = [{"batch": 1, "ok": True, "urls": ["http://127.0.0.1:1/x/0", "http://127.0.0.1:1/x/1"]}]
    pp.run(info)
    assert pipe.asked[0]["ev"] == "section" and pipe.asked[0]["clip_bytes"] == [1000, 100]
    assert [(f["protocol"], f["url"][-1]) for f in info["requested_formats"]] == [("http", "0"), ("http", "1")]
    pp.close()
    pp.close()
    assert [e["ev"] for e in pipe.asked] == ["section", "section_done"]


def test_section_falls_back_to_the_whole_video_on_hls(server, pipe):
    ydl = yt_dlp.YoutubeDL({"quiet": True, "no_warnings": True})
    fell = []
    pp = gofetch.FetchPP(ydl, server, 100, on_fallback=lambda: fell.append(1))
    info = {"id": "v", "section_start": 10, "section_end": 20,
            "requested_formats": [track("616", protocol="m3u8_native"), track("140")]}
    pp.run(info)
    assert fell and "section_start" not in info
    # Звук при этом качает сервер, видео — штатный загрузчик.
    assert [t["format_id"] for t in pipe.asked[0]["tracks"]] == ["140"]
