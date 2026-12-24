"""Настройки движка (разбор и загрузка). Значения — из переменных окружения.

Настройки сервера (очередь, сроки, лимиты, статистика) — в server/config.go.
Общие для обоих переменные называются одинаково и имеют одно умолчание.
"""
import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
DOWNLOAD_DIR = Path(os.environ.get("YTG_DOWNLOAD_DIR", BASE_DIR / "downloads"))
# Каталог для служебных данных (обезличенные счётчики). Вынесен отдельно,
# потому что systemd монтирует остальной проект только на чтение.
DATA_DIR = Path(os.environ.get("YTG_DATA_DIR", BASE_DIR / "data"))

# Параллельная загрузка фрагментов (DASH/HLS — то, чем отдаёт YouTube).
# Без этого фрагменты тянутся строго по одному, и скорость упирается в
# задержку до сервера, а не в канал. Держим умеренным: значение умножается
# на число одновременных загрузок, а хост — гипервизор.
# YouTube троттлит каждое соединение, поэтому скорость даёт параллельность.
# 8 — быстро; устойчивость к редким TLS-таймаутам обеспечивают ретраи ниже,
# а не снижение параллельности (при 4 скорость падала вдвое).
CONCURRENT_FRAGMENTS = int(os.environ.get("YTG_CONCURRENT_FRAGMENTS", "8"))

# Файлы с googlevideo качать своим параллельным загрузчиком (racefd):
# DPI пропускает лишь часть соединений, и много коротких попыток находят
# живые за секунды. Выключатель — на случай, если он начнёт мешать.
YT_PARALLEL = os.environ.get("YTG_YT_PARALLEL", "1") == "1"
# Общий список заблокированных видеосерверов (hostban): сервер, к которому
# подряд BAN_FAILS соединений не прошло ни одно, все загрузки обходят
# BAN_TTL_SEC секунд (блокировки со временем меняются). Удача снимает бан.
BAN_FAILS = int(os.environ.get("YTG_BAN_FAILS", "8"))
BAN_TTL_SEC = int(os.environ.get("YTG_BAN_TTL_SEC", "900"))


def _parse_pool(raw: str) -> list[str]:
    """Пул прокси: через запятую, либо диапазон портов
    'socks5h://127.0.0.1:18110-18125'."""
    import re
    out = []
    for part in (x.strip() for x in raw.split(",")):
        m = re.fullmatch(r"(socks5h?://[^/:]+:)(\d+)-(\d+)", part)
        if m:
            out += [f"{m.group(1)}{p}" for p in range(int(m.group(2)), int(m.group(3)) + 1)]
        elif part:
            out.append(part)
    return out


# Отдельный IP для YouTube (выдан хостером): прямые соединения к YouTube идут
# с него. На основном IP YouTube включил антибот, а новому выдаёт другие,
# незаблокированные видеосерверы. Адрес поднимает ytgrab-youtube-ip.service.
# Пусто — YouTube идёт с основного IP.
YT_SOURCE_IP = os.environ.get("YTG_YT_SOURCE_IP", "").strip()

# Пул SOCKS-туннелей до egress-узла для YouTube, когда все прямые видеосерверы
# ролика заблокированы (racefd). Задаёт только администратор. Пусто — выкл.
EGRESS_POOL = _parse_pool(os.environ.get("YTG_EGRESS_POOL", ""))

# Прокси для исходящих запросов yt-dlp (socks5://host:port или http://...).
# Задаётся ТОЛЬКО администратором через окружение и никогда не принимается
# от пользователя: произвольный прокси — это готовый SSRF.
# Нужен там, где сайт недоступен напрямую из сети хоста.
PROXY = os.environ.get("YTG_PROXY", "").strip()
# Прокси-«запаска» ТОЛЬКО для забаненного напрямую контента (IP-блок, гео,
# 403). В отличие от PROXY гоняется не всегда, а лишь когда прямой доступ
# упёрся в бан — тогда probe пробует ещё раз через него, и если помогло,
# скачивание идёт тоже через него. Пусто -> механизм выключен.
EGRESS_PROXY = os.environ.get("YTG_EGRESS_PROXY", "").strip()
# Короткая проверка «YouTube напрямую отвечает?» (downloader.yt_direct_ok).
# Провайдер умеет молча глотать TLS с именем youtube.com: ошибки нет, yt-dlp
# ждёт по 30 с на запрос, и «Проверяем…» висит минутами (13.10.2026 — 16
# часов подряд). Если проверка не прошла, YouTube сразу идёт через
# EGRESS_PROXY. Без EGRESS_PROXY только пишет в журнал и в /readyz.
YT_REACH_CHECK = os.environ.get("YTG_YT_REACH_CHECK", "1") == "1"
MAX_FILESIZE_MB = int(os.environ.get("YTG_MAX_FILESIZE_MB", "2048"))   # потолок на один файл
# Отрезок с YouTube качается «по запросу» — только нужные байты (racefd.
# SectionSession). Но HLS-дорожки так не умеют: тогда ролик качается ЦЕЛИКОМ
# и режется потом (jobrunner.trim_file) — для этого отката свой потолок на
# целый ролик. Результат — по-прежнему не больше MAX_FILESIZE_MB.
CLIP_SOURCE_MAX_MB = int(os.environ.get("YTG_CLIP_SOURCE_MAX_MB", "4096"))
MAX_DURATION_SEC = int(os.environ.get("YTG_MAX_DURATION_SEC", str(4 * 3600)))  # 4 часа
DISK_QUOTA_MB = int(os.environ.get("YTG_DISK_QUOTA_MB", "5120"))       # 5 ГБ на всю папку
# Меньше свободного места на разделе — загрузка прерывается.
MIN_FREE_DISK_MB = int(os.environ.get("YTG_MIN_FREE_DISK_MB", "10240"))  # 10 ГБ
