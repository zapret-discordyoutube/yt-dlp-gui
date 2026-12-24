"""Разговор исполнителя с сервером: просьба в stdout, ответ в stdin."""
import json
import sys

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
    pp = gofetch.FetchPP(ydl, server, full_duration=100, sections=True)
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
    pp = gofetch.FetchPP(ydl, server, 100, on_fallback=lambda: fell.append(1), sections=True)
    info = {"id": "v", "section_start": 10, "section_end": 20,
            "requested_formats": [track("616", protocol="m3u8_native"), track("140")]}
    pp.run(info)
    assert fell and "section_start" not in info
    # Звук при этом качает сервер, видео — штатный загрузчик.
    assert [t["format_id"] for t in pipe.asked[0]["tracks"]] == ["140"]


def test_sections_of_other_sites_stay_with_ytdlp(server, pipe):
    """Отрезок с X или Vimeo режет сам yt-dlp, скачивая только нужное: его
    нельзя превращать в «скачать целиком»."""
    ydl = yt_dlp.YoutubeDL({"quiet": True, "no_warnings": True})
    fell = []
    info = {"id": "v", "section_start": 10, "section_end": 20, "protocol": "https", "format_id": "1",
            "url": "https://video.example/v.mp4", "filesize": 1 << 26}
    gofetch.FetchPP(ydl, server, 100, on_fallback=lambda: fell.append(1)).run(info)
    assert info["section_start"] == 10 and not fell and not pipe.asked
    gofetch.install(server)
    pick = sys.modules["yt_dlp.YoutubeDL"].get_suitable_downloader
    assert pick(info, {}) is not gofetch.GoFD
    whole = {k: v for k, v in info.items() if not k.startswith("section")}
    assert pick(whole, {}) is gofetch.GoFD


@pytest.mark.parametrize("extra,params,expected", [
    ({}, {}, True),
    ({"filesize": 1000}, {}, False),                                     # мелочь — одним запросом
    ({"filesize": None, "tbr": 2000, "duration": 600}, {}, True),        # размер — по битрейту
    ({"filesize": None}, {}, False),
    ({"filesize": None, "height": 720, "duration": 390}, {}, True),      # VK: известна только высота
    ({"filesize": None, "height": 720, "duration": 20}, {}, False),
    ({"protocol": "m3u8_native"}, {}, False),
    ({"is_live": True}, {}, False),
    ({"impersonate": "chrome"}, {}, False),                              # сайт проверяет отпечаток браузера
    ({}, {"proxy": "socks5://127.0.0.1:1"}, False),
])
def test_big_direct_files_of_any_site(extra, params, expected):
    f = {"id": "v", "format_id": "1", "protocol": "https", "filesize": 1 << 26, "url": "https://video.example/v.mp4", **extra}
    assert gofetch.suitable(f, params) is expected
    assert not gofetch.partial_ok([f], params)


def test_refused_file_goes_to_the_stock_downloader(server, pipe, tmp_path, monkeypatch):
    f = {"id": "v", "format_id": "1", "protocol": "https", "filesize": 1 << 26, "url": "https://video.example/v.mp4"}
    pipe.answers = [{"batch": 1, "track": 0, "unsupported": True}]
    called = []

    def mine(d):
        pass

    class Stock(gofetch.FileDownloader):
        def real_download(self, filename, info):
            called.append((filename, mine in self._progress_hooks))
            return True
    gofetch.install(server)
    monkeypatch.setattr(gofetch, "_original", lambda info, params: Stock)
    ydl = yt_dlp.YoutubeDL({"quiet": True, "no_warnings": True})
    fd = gofetch.GoFD(ydl, ydl.params)
    fd.add_progress_hook(mine)
    assert fd.real_download("out", f) and called == [("out", True)]
    assert pipe.asked[0]["tracks"][0]["direct"] is True


def test_cookies_go_only_with_direct_files(server, pipe):
    server.cookies = lambda url: "a=b"
    server.start([track("137"), {"id": "v", "format_id": "1", "url": "https://video.example/v.mp4"}])
    yt, other = pipe.asked[0]["tracks"]
    assert "Cookie" not in yt["headers"] and other["headers"]["Cookie"] == "a=b"


def test_mp3_is_offered_to_the_server_first(server, pipe, monkeypatch):
    from yt_dlp.postprocessor.ffmpeg import FFmpegExtractAudioPP, FFmpegPostProcessor
    stock = []
    monkeypatch.setattr(FFmpegPostProcessor, "run_ffmpeg", lambda self, *a: stock.append(a))
    gofetch.install(server)
    pp = FFmpegExtractAudioPP(None, "mp3", "192")
    opts = pp._quality_args("libmp3lame")
    pipe.answers = [{"batch": 1, "ok": True}, {"batch": 2, "unsupported": True}]
    pp.run_ffmpeg("/d/t.webm", "/d/t.mp3", "libmp3lame", opts)
    assert not stock and pipe.asked[0]["src"] == "t.webm" and pipe.asked[0]["dst"] == "t.mp3"
    pp.run_ffmpeg("/d/t.webm", "/d/t.mp3", "libmp3lame", opts)
    assert len(stock) == 1                    # сервер не взялся — обычный ffmpeg
    pp.run_ffmpeg("/d/t.webm", "/d/t.opus", None, [])
    assert len(stock) == 2 and len(pipe.asked) == 2


def _pair(**kw):
    return {"id": "v", "ext": "mp4", "requested_formats": [
        track("137", 1 << 26, vcodec="avc1", acodec="none"), track("140", vcodec="none", acodec="mp4a")], **kw}


def test_tracks_are_merged_on_the_fly(server, pipe):
    ydl = yt_dlp.YoutubeDL({"quiet": True, "no_warnings": True})
    gofetch.install(server)
    info = _pair()
    gofetch.FetchPP(ydl, server).run(info)
    assert pipe.asked[0]["merge"] == "mp4"
    # Склейка может ответить и раньше, и позже дорожек.
    pipe.answers = [{"batch": 1, "track": 1, "ok": True, "path": "a"}, {"batch": 1, "track": 0, "merged": "t.m1.part-go", "ok": True},
                    {"batch": 1, "track": 0, "ok": True, "path": "v"}]
    v, a = gofetch.section_formats(info)
    assert (server.take(v), server.take(a)) == ("v", "a")
    (config.DOWNLOAD_DIR / "t.m1.part-go").write_bytes(b"merged")
    out = config.DOWNLOAD_DIR / "t.mp4"
    merger = sys.modules["yt_dlp.YoutubeDL"].FFmpegMergerPP(ydl)
    assert merger.run({"filepath": str(out), "__files_to_merge": ["v", "a"]})[0] == ["v", "a"]
    assert out.read_bytes() == b"merged"


def test_failed_merge_is_left_to_ytdlp(server, pipe):
    server.start([track("137"), track("140")], "mp4")
    pipe.answers = [{"batch": 1, "track": 0, "merged": "", "unsupported": True}]
    assert server.merged() is None and server.merged() is None


@pytest.mark.parametrize("change", [
    {"ext": "mov"}, {"requested_formats": None},
    {"requested_formats": [track("137", acodec="none", vcodec="avc1"), track("616", acodec="opus", vcodec="none", protocol="m3u8_native")]},
    {"requested_formats": [track("18", acodec="mp4a", vcodec="avc1"), track("140", acodec="mp4a", vcodec="none")]},
])
def test_unusual_sets_are_not_merged_on_the_fly(change):
    info = _pair(**change)
    ours = [f for f in gofetch.section_formats(info) if gofetch.suitable(f, {})]
    assert gofetch.merge_container(info, ours) == ""


def test_no_merge_after_a_declined_track(server, pipe):
    """Одну дорожку докачал yt-dlp — склеенное сервером уже не годится, и ждать
    ответа о склейке нельзя."""
    v, a = track("1", url="https://a.example/v"), track("2", url="https://a.example/a")
    server.start([v, a], "mp4")
    pipe.answers = [{"batch": 1, "track": 0, "unsupported": True}, {"batch": 1, "track": 0, "merged": "half", "ok": True},
                    {"batch": 1, "track": 1, "ok": True, "path": "a"}]
    with pytest.raises(gofetch.Unsupported):
        server.take(v)
    assert server.take(a) == "a" and server.merged() is None
