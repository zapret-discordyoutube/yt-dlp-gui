"""Гарантии приватности, заявленные пользователю на самих страницах.

Каждая из них закрывала реальную утечку, но ни одна не проверялась: любая
из этих поломок прошла бы мимо набора тестов незамеченной.
"""
import logging

import pytest

import downloader as dl


# --- ссылки не попадают в журнал --------------------------------------------

def test_ytdlp_logger_stays_silent(caplog):
    """yt-dlp печатает ошибки в stderr вместе с адресом, и systemd их
    записывает. Вырезать ссылку из текста мало: yt-dlp подставляет
    идентификатор, выкроенный из пути, а в нём может быть токен."""
    logger = dl._QuietLogger()
    with caplog.at_level(logging.DEBUG):
        logger.debug("https://vk.ru/audio1_2_SECRETTOKEN")
        logger.info("https://vk.ru/audio1_2_SECRETTOKEN")
        logger.warning("https://vk.ru/audio1_2_SECRETTOKEN")
        logger.error("ERROR: [generic] audio1_2_SECRETTOKEN: не удалось")
    assert "SECRETTOKEN" not in caplog.text
    assert caplog.text.strip() == ""


def test_host_logged_without_path():
    """Для диагностики пишется домен, но не путь и не параметры."""
    out = dl._host_of("https://example.com/private/video?token=SECRET")
    assert out == "example.com"
    assert "SECRET" not in out and "private" not in out


@pytest.mark.parametrize("msg,forbidden", [
    ("unable to open /home/codex-pve/ytdlp-gui/downloads/a.mp4", "codex-pve"),
    ("ffmpeg failed: /tmp/xyz/file.mkv", "/tmp/xyz"),
    ("Failed to connect to 127.0.0.1 port 85", "127.0.0.1"),
    ("Failed to connect to 169.254.169.254", "169.254.169.254"),
])
def test_error_text_hides_internals(msg, forbidden):
    """Текст ошибки уходит пользователю, поэтому локальные пути и
    внутренние адреса из него вымарываются."""
    assert forbidden not in dl._clean_err(msg)


def test_error_text_keeps_user_link():
    """А вот ссылку пользователя портить нельзя: слишком жадная регулярка
    когда-то превращала её в «https:/<путь>» и сообщение теряло смысл."""
    out = dl._clean_err("Unsupported URL: https://vk.ru/audio134073007_456240755")
    assert "vk.ru/audio134073007_456240755" in out or "не поддерживается" in out
