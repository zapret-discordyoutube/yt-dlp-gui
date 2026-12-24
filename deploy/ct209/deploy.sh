#!/bin/bash
# Выкладка в CT 209, от root: последний коммит main собирается и проверяется в
# отдельной папке, и только потом подменяет рабочий — вместе с программой, за
# секунду. Готовые файлы и начатые загрузки перезапуск переживают. Новая версия
# не поднялась — возвращается прежняя.
#
#   git -C /opt/ytdlp-gui fetch && git -C /opt/ytdlp-gui show origin/main:deploy/ct209/deploy.sh | bash
set -euo pipefail
root=${YTG_ROOT:-/opt/ytdlp-gui}
export PATH=/usr/local/go/bin:/usr/local/bin:$PATH CGO_ENABLED=0 HOME=${HOME:-/root}
cd "$root"

if [ -n "$(git status --porcelain)" ]; then
    echo "в $root есть незакоммиченные правки — сначала разберитесь с ними:" >&2
    git status --short >&2
    exit 1
fi
git fetch -q origin
old=$(git rev-parse HEAD)
new=$(git rev-parse origin/main)
echo "выкладка: ${old:0:7} -> ${new:0:7}"

tree=$(mktemp -d)
trap 'cd /; git -C "$root" worktree remove --force "$tree" 2>/dev/null || true' EXIT
git worktree add -q --detach "$tree" "$new"
cd "$tree"
if ! cmp -s requirements.txt "$root/requirements.txt"; then
    "$root/.venv/bin/pip" install -q -r requirements.txt
fi
go vet ./...
go test ./server
go build -trimpath -ldflags '-s -w' -o "$root/bin/ytgrab.new" ./server
"$root/.venv/bin/python" -m pytest -q --timeout 120 -p no:cacheprovider

cd "$root"
git merge -q --ff-only "$new"
if [ -f bin/ytgrab ]; then cp -p bin/ytgrab bin/ytgrab.prev; fi
mv bin/ytgrab.new bin/ytgrab
systemctl restart ytdlp-gui
for _ in $(seq 30); do
    if curl -fsS -m 5 http://127.0.0.1:8090/readyz 2>/dev/null; then echo; echo "готово"; exit 0; fi
    sleep 1
done
echo "не поднялся — возвращаю прежнюю версию" >&2
journalctl -u ytdlp-gui -n 20 --no-pager >&2
git reset -q --hard "$old"
if [ -f bin/ytgrab.prev ]; then mv bin/ytgrab.prev bin/ytgrab; fi
systemctl restart ytdlp-gui
exit 1
