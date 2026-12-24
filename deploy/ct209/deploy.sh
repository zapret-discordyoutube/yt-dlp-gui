#!/bin/bash
# Выкладка в CT 209: сборка и тесты, затем замена программы и перезапуск.
# Запускать от root в /opt/ytdlp-gui после git pull. Готовые файлы и начатые
# загрузки перезапуск переживают. Не поднялся — возвращается прежняя программа.
set -euo pipefail
cd "$(dirname "$0")/../.."
export PATH=/usr/local/go/bin:/usr/local/bin:$PATH CGO_ENABLED=0 HOME=${HOME:-/root}

go vet ./...
go test ./server
go build -trimpath -ldflags '-s -w' -o bin/ytgrab.new ./server
.venv/bin/python -m pytest -q --timeout 120 -p no:cacheprovider

if [ -f bin/ytgrab ]; then cp -p bin/ytgrab bin/ytgrab.prev; fi
mv bin/ytgrab.new bin/ytgrab
systemctl restart ytdlp-gui
for _ in $(seq 30); do
    if curl -fsS -m 5 http://127.0.0.1:8090/readyz 2>/dev/null; then echo; echo "готово"; exit 0; fi
    sleep 1
done
echo "не поднялся — возвращаю прежнюю программу" >&2
journalctl -u ytdlp-gui -n 20 --no-pager >&2
if [ -f bin/ytgrab.prev ]; then mv bin/ytgrab.prev bin/ytgrab; systemctl restart ytdlp-gui; fi
exit 1
