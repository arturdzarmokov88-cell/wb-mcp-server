#!/usr/bin/env bash
# Run from the checked-out project on the HatFrost host.
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
exec 9>/run/lock/hatfrost-wb-mcp.lock
flock -n 9 || { echo "Обновление уже выполняется"; exit 1; }
git diff --quiet HEAD -- server.py autonomous_ads.py tests/test_autonomous_ads.py Dockerfile requirements.txt scripts/deploy-hatfrost-v9.sh || { echo "Сначала проверьте локальные изменения"; exit 1; }
container=$(docker compose ps -q wb-mcp)
previous=$(docker inspect -f '{{.Image}}' "$container")
tag=$(docker inspect -f '{{.Config.Image}}' "$container")
backup=$(mktemp -d /root/hatfrost-v9-XXXXXXXX)
docker image tag "$previous" "hatfrost-wb-backup:$(basename "$backup")"
echo "Резервная копия $backup"
docker compose exec -T wb-mcp python - <<'PY'
import os, sqlite3
src=sqlite3.connect("file:"+os.getenv("DB_PATH","/data/wb.db")+"?mode=ro",uri=True)
dst=sqlite3.connect("/tmp/hatfrost-before-v9.db")
src.backup(dst)
if dst.execute("PRAGMA integrity_check").fetchall()!=[("ok",)]:
    raise RuntimeError("SQLite backup error")
dst.close()
src.close()
PY
docker cp "$container:/tmp/hatfrost-before-v9.db" "$backup/wb.db"
test -s "$backup/wb.db"
# Restore the local tag as well if preflight fails, avoiding accidental deployment later.
trap 'docker image tag "$previous" "$tag"' EXIT
docker compose build wb-mcp
docker run --rm --network none -v "$PWD/tests:/app/tests:ro" -e PYTHONDONTWRITEBYTECODE=1 "$tag" python -m unittest discover -s tests
# Verify actual MCP imports, V3 response, full raw query previews, and V4
# before replacing the running container. The test database is disposable.
docker compose run -T --rm --no-deps -e ENABLE_SYNC=false -e DB_PATH=/tmp/wb-preflight.db wb-mcp python - <<'PY'
import asyncio
import server as s
async def check():
    policy=await s.get_autonomous_ad_policy()
    targets={ (t["campaign_id"],t["nm_id"]):t["profile"] for t in policy.get("targets",[]) }
    expected={(41870971,2050675830):"winter_boy_denim",(34783181,505121558):"demi_boy_graphite"}
    if policy.get("policy_version")!=9 or not expected.items()<=targets.items():
        raise RuntimeError("Проверьте конфигурацию Джинса и Графита")
    for cid,nm in expected:
        campaign=await s._get_adverts(ids=[cid])
        if len(campaign)!=1 or not any(n["nm_id"]==nm for n in campaign[0]["nm_settings"]):
            raise RuntimeError("WB V3 не подтвердил товар")
        if campaign[0]["status"]!=9:
            print(cid,"inactive",campaign[0]["status"])
            continue
        preview=await s.autonomous_ad_minus_cleanup(cid,nm,execute=False)
        print(cid,preview.get("status"),preview.get("checked"),preview.get("candidate_count_total"))
        if preview["status"] not in ("preview","no_changes"):
            raise RuntimeError(preview.get("error","Не удалось проверить кампанию"))
    date=(s._today()-s.timedelta(days=1)).isoformat()
    rows=await s._fullstats([c for c,n in expected],date,date)
    print("V4",date,"rows",len(rows))
asyncio.run(check())
PY
healthy() {
    for attempt in {1..20}; do
        if docker compose exec -T wb-mcp python -c 'import json,urllib.request,server; assert hasattr(server,"prepare_ad_cleanup_rules"); assert json.load(urllib.request.urlopen("http://127.0.0.1:8080/health",timeout=3))["status"]=="ok"' 2>/dev/null; then
            return 0
        fi
        sleep 2
    done
    return 1
}
if docker compose up -d --no-deps --no-build wb-mcp && healthy; then
    trap - EXIT
    echo "HatFrost V9 OK"
    git log -1 --oneline
    docker compose ps wb-mcp
else
    echo "Проверка запуска не прошла. Возвращаю предыдущий образ."
    docker image tag "$previous" "$tag"
    docker compose up -d --force-recreate --no-deps --no-build wb-mcp
    docker compose ps wb-mcp
    exit 1
fi
