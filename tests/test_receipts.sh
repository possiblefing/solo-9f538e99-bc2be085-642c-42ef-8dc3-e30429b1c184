#!/usr/bin/env bash
# 部署回执端到端自测：便携 PostgreSQL + uvicorn，不依赖 Docker。
# 用法：bash tests/test_receipts.sh
# 覆盖：待核对 PENDING、按提交时刻目录判定 MATCH/MISMATCH/NOT_FOUND、
#       同号同内容重试幂等、异内容 409 冲突、提交顺序、响应丢失/重启不漏不重、
#       后续换版不改写旧结论、初始化窗口禁止录入。
set -u
cd "$(dirname "$0")/.."
REPO=$PWD

# ------------------------------------------------------------- 环境定位
PGBIN=${PGBIN:-/tmp/pgdeb/extracted/usr/lib/postgresql/15/bin}
PGCLIENT=${PGCLIENT:-/tmp/pgdeb/client/usr/lib/postgresql/15/bin}
# 本机 apt-get download 解包的默认位置（见 README 自测附录）
[ -x "$PGBIN/pg_ctl" ] || PGBIN=/tmp/pgdeb/root/usr/lib/postgresql/15/bin
[ -x "$PGCLIENT/psql" ] || PGCLIENT=/tmp/pgdeb/root/usr/lib/postgresql/15/bin
export LD_LIBRARY_PATH=/tmp/pgdeb/root/usr/lib/x86_64-linux-gnu:${LD_LIBRARY_PATH:-}
export PATH="$PGCLIENT:$PGBIN:$PATH"
export PYTHONPATH=${PYTHONPATH:-}:/tmp/venv/lib/python3.11/site-packages
PYBIN=${PYBIN:-/tmp/venv/bin/python}
[ -x "$PYBIN" ] || PYBIN=python3

PGDATA=/tmp/selftest-r-pgdata
PGPORT=55434
PGSOCK=/tmp/selftest-r-pgsock
SQLDIR=/tmp/selftest-r-sqlite
APPPORT=8012
BASE="http://127.0.0.1:$APPPORT"
SHA_A="a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90"
SHA_B="0f1e2d3c4b5a69788796a5b4c3d2e1f009182736455463728190aabbccddeeff"
SHA_C="ffeeddccbbaa9988776655443322110099887766554433221100998877665544"
DSN="host=$PGSOCK port=$PGPORT dbname=postgres user=postgres"
PASS=0; FAIL=0

ok()   { echo "PASS: $1"; PASS=$((PASS+1)); }
bad()  { echo "FAIL: $1"; FAIL=$((FAIL+1)); }
check(){ if [ "$1" = "$2" ]; then ok "$3"; else bad "$3 (got '$1' want '$2')"; fi; }
api()  { curl -s -m 10 "http://127.0.0.1:$APPPORT$1"; }
wait_phase(){ local want=$1 deadline=$((SECONDS+$2))
  while [ "$SECONDS" -lt "$deadline" ]; do
    [ "$(api /api/progress | jq -r .phase)" = "$want" ] && return 0
    sleep 0.5
  done; return 1; }
wait_status(){ # wait_status <deployment_no> <expected_status> <timeout_s>
  local no=$1 want=$2 deadline=$((SECONDS+$3))
  while [ "$SECONDS" -lt "$deadline" ]; do
    local st; st=$(api "/api/receipts/$no" | jq -r .status 2>/dev/null)
    [ "$st" = "$want" ] && return 0
    sleep 0.5
  done; return 1; }
app_pid(){ ps -eo pid,comm,args | awk -v py="$(basename "$PYBIN")" '$2==py && /uvicorn app.main:app/ {print $1}'; }
pg_ctl_q(){ pg_ctl -D "$PGDATA" -l /tmp/selftest-r-pg.log "$@"; }

start_app(){ # start_app <capture_delay_ms> [init_sleep_ms]
  local delay=${1:-0} init_sleep=${2:-0}
  stop_app
  for _ in $(seq 1 20); do
    curl -s -m 1 "http://127.0.0.1:$APPPORT/api/progress" >/dev/null 2>&1 || break
    sleep 0.5
  done
  mkdir -p "$SQLDIR"
  PG_DSN="$DSN" SQLITE_PATH="$SQLDIR/history.db" TEST_CAPTURE_DELAY_MS="$delay" \
    CAPTURE_INIT_SLEEP_MS="$init_sleep" \
    setsid nohup "$PYBIN" -m uvicorn app.main:app --host 127.0.0.1 \
    --port "$APPPORT" > /tmp/selftest-r-app.log 2>&1 < /dev/null &
  local new_pid=$!
  for _ in $(seq 1 40); do
    kill -0 "$new_pid" 2>/dev/null || { echo "app exited early:"; cat /tmp/selftest-r-app.log; return 1; }
    if curl -s -m 1 "http://127.0.0.1:$APPPORT/api/progress" >/dev/null 2>&1; then
      [ "$(app_pid)" = "$new_pid" ] && return 0
    fi
    sleep 0.5
  done
  echo "app failed to become ready:"; cat /tmp/selftest-r-app.log; return 1
}
stop_app(){ local pid; pid=$(app_pid)
  [ -n "$pid" ] && kill $pid 2>/dev/null || true
  for _ in $(seq 1 20); do app_pid | grep -q . || return 0; sleep 0.5; done; }

cleanup(){ stop_app || true; pg_ctl_q stop -m fast >/dev/null 2>&1 || true; }
trap cleanup EXIT

# ------------------------------------------------------------- 0. 准备源库
echo "=== 0. 准备全新源 PostgreSQL（wal_level=logical）==="
pg_ctl_q stop -m fast >/dev/null 2>&1 || true
rm -rf "$PGDATA" "$PGSOCK" "$SQLDIR"; mkdir -p "$PGSOCK"
initdb -D "$PGDATA" -U postgres --auth=trust -E UTF8 --no-sync >/dev/null
cat >> "$PGDATA/postgresql.conf" <<EOF
port = $PGPORT
unix_socket_directories = '$PGSOCK'
listen_addresses = ''
wal_level = logical
max_wal_senders = 10
max_replication_slots = 10
EOF
pg_ctl_q start -w >/dev/null
psql -h "$PGSOCK" -p "$PGPORT" -U postgres -q -f init/01_schema.sql
check "$(psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc 'select count(*) from artifacts')" \
      "3" "源表 3 行示例数据"
check "$(psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
  "select count(*) from information_schema.tables where table_name='deployment_receipts'")" \
      "1" "源库回执表已建"

# ------------------------------------------------------------- 1. 初始化窗口禁止录入回执
echo "=== 1. INITIALIZING 窗口录入回执被 503 拒绝 ==="
start_app 0 8000
sleep 1
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/receipts" \
  -H 'Content-Type: application/json' \
  -d "{\"deployment_no\":\"EARLY-1\",\"artifact_no\":1001,\"actual_sha256\":\"$SHA_A\"}")
check "$code" "503" "初始化未完成时录入回执返回 503"
check "$(psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
  "select count(*) from deployment_receipts where deployment_no='EARLY-1'")" \
      "0" "被拒绝的回执未写入源库（避免漏判）"
wait_phase STREAMING 20 && ok "初始化完成 STREAMING" || bad "初始化超时"

# ------------------------------------------------------------- 2. PENDING：已提交未捕获
echo "=== 2. 待核对 PENDING（不按当前目录提前判定）==="
# 重启应用并给每个捕获事务加 3s 延迟，制造确定性待核对窗口
stop_app; start_app 3000
wait_phase STREAMING 15
code=$(curl -s -o /tmp/rc2.json -w '%{http_code}' -X POST "$BASE/api/receipts" \
  -H 'Content-Type: application/json' \
  -d "{\"deployment_no\":\"DEP-PEND\",\"artifact_no\":1001,\"actual_sha256\":\"$SHA_A\"}")
check "$code" "202" "新回执返回 202 Accepted"
check "$(jq -r .status /tmp/rc2.json)" "PENDING" "响应状态为 PENDING"
check "$(jq -r .captured /tmp/rc2.json)" "false" "captured=false"
# 源库已持久化（响应丢失也不会漏）
check "$(psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
  "select count(*) from deployment_receipts where deployment_no='DEP-PEND'")" \
      "1" "回执已在源库事务内持久化"
# GET 单查与列表都应显示 PENDING
check "$(api /api/receipts/DEP-PEND | jq -r .status)" "PENDING" "单查显示 PENDING"
check "$(api /api/receipts | jq -r '.receipts[]|select(.deployment_no=="DEP-PEND").status')" \
      "PENDING" "列表显示 PENDING"

# ------------------------------------------------------------- 3. 捕获追上后按提交时刻目录冻结结论
echo "=== 3. 结论冻结 MATCH ==="
wait_status DEP-PEND MATCH 30 && ok "捕获追上后 PENDING -> MATCH" || bad "未转 MATCH"
frozen=$(api /api/receipts/DEP-PEND)
check "$(echo "$frozen" | jq -r .captured)" "true" "captured=true"
check "$(echo "$frozen" | jq -r '.directory_at_submission.artifact_no')" "1001" \
      "附带回执提交时刻的目录快照（非当前目录）"
check "$(echo "$frozen" | jq -r '.directory_at_submission.sha256')" "$SHA_A" \
      "提交时刻目录 SHA 与回执一致"

# ------------------------------------------------------------- 4. MISMATCH：编号存在摘要不符
echo "=== 4. MISMATCH 判定 ==="
curl -s -X POST "$BASE/api/receipts" -H 'Content-Type: application/json' \
  -d "{\"deployment_no\":\"DEP-MM\",\"artifact_no\":1001,\"actual_sha256\":\"$SHA_B\"}" >/dev/null
wait_status DEP-MM MISMATCH 30 && ok "摘要不符判 MISMATCH" || bad "未判 MISMATCH"
check "$(api /api/receipts/DEP-MM | jq -r '.directory_at_submission.sha256')" "$SHA_A" \
      "MISMATCH 依据仍是提交时刻目录的 $SHA_A"

# ------------------------------------------------------------- 5. NOT_FOUND：删除后录入
echo "=== 5. NOT_FOUND：提交时刻编号不存在 ==="
curl -s -X POST "$BASE/api/source/operations" -H 'Content-Type: application/json' \
  -d "{\"operations\":[{\"op\":\"delete\",\"artifact_no\":1003}]}" >/dev/null
for _ in $(seq 1 30); do
  api /api/history/1003 | jq -e '[.history[]|select(.change_type=="DELETE")]|length==1' >/dev/null && break
  sleep 1
done
curl -s -X POST "$BASE/api/receipts" -H 'Content-Type: application/json' \
  -d "{\"deployment_no\":\"DEP-NF\",\"artifact_no\":1003,\"actual_sha256\":\"$SHA_C\"}" >/dev/null
wait_status DEP-NF NOT_FOUND 30 && ok "已删除编号判 NOT_FOUND" || bad "未判 NOT_FOUND"
check "$(api /api/receipts/DEP-NF | jq -r '.directory_at_submission')" "null" \
      "NOT_FOUND 无提交时刻目录快照"

# ------------------------------------------------------------- 6. 同号同内容重试幂等、异内容 409
echo "=== 6. 重试幂等与异内容冲突 ==="
code=$(curl -s -o /tmp/rc6.json -w '%{http_code}' -X POST "$BASE/api/receipts" \
  -H 'Content-Type: application/json' \
  -d "{\"deployment_no\":\"DEP-PEND\",\"artifact_no\":1001,\"actual_sha256\":\"$SHA_A\"}")
check "$code" "200" "同号同内容重试返回 200"
check "$(jq -r .inserted /tmp/rc6.json)" "false" "inserted=false（未新增结论）"
check "$(jq -r .status /tmp/rc6.json)" "MATCH" "重试返回原状态 MATCH"
check "$(psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
  "select count(*) from deployment_receipts where deployment_no='DEP-PEND'")" \
      "1" "源库同号仍只有一行"
check "$(api /api/progress | jq -r .receipt_rows)" "3" "本地回执结论 3 条无重复"
# 异内容冲突（先换编号的 sha，再换摘要两种冲突都试一种）
code=$(curl -s -o /tmp/rc6c.json -w '%{http_code}' -X POST "$BASE/api/receipts" \
  -H 'Content-Type: application/json' \
  -d "{\"deployment_no\":\"DEP-PEND\",\"artifact_no\":1001,\"actual_sha256\":\"$SHA_B\"}")
check "$code" "409" "同号异内容返回 409 冲突"
check "$(jq -r '.detail.existing.actual_sha256' /tmp/rc6c.json)" "$SHA_A" \
      "冲突响应回显已存在内容"
check "$(api /api/receipts/DEP-PEND | jq -r .status)" "MATCH" "冲突不改写旧结论"
# 异编号也算异内容冲突
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/receipts" \
  -H 'Content-Type: application/json' \
  -d "{\"deployment_no\":\"DEP-PEND\",\"artifact_no\":1002,\"actual_sha256\":\"$SHA_A\"}")
check "$code" "409" "同号异编号同样 409"
# 非法输入 422
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/receipts" \
  -H 'Content-Type: application/json' \
  -d '{"deployment_no":"BAD","artifact_no":1,"actual_sha256":"xyz"}')
check "$code" "422" "非法 sha256 返回 422"
# 并发同号同内容：两个请求同时 POST，必须恰好一行、无 5xx（源库主键 + 幂等读）
race_pids=""
for i in 1 2; do
  curl -s -o /tmp/race$i.body -w '%{http_code}' -X POST "$BASE/api/receipts" \
    -H 'Content-Type: application/json' \
    -d "{\"deployment_no\":\"DEP-RACE\",\"artifact_no\":1002,\"actual_sha256\":\"$SHA_B\"}" \
    > /tmp/race$i.code &
  race_pids="$race_pids $!"
done
wait $race_pids   # 只等两个 curl，不能裸 wait（uvicorn 也是后台作业，会永久阻塞）
race_codes="$(cat /tmp/race1.code) $(cat /tmp/race2.code)"
echo "    并发提交状态码: $race_codes"
case "$race_codes" in
  "200 200"|"202 200"|"200 202"|"202 202") ok "并发同号提交均被幂等接受: $race_codes" ;;
  *) bad "并发同号提交状态码异常: $race_codes" ;;
esac
check "$(psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
  "select count(*) from deployment_receipts where deployment_no='DEP-RACE'")" \
      "1" "并发/重复提交同号回执在源库恰好一行"
# 确定性触发 UniqueViolation 保存点兜底路径：线程 A 插入后不提交并占住事务，
# 线程 B 的 SELECT 看不到 A 的行、INSERT 必撞主键，验证不会 502 而是幂等/冲突
PYTHONPATH="$PYTHONPATH" "$PYBIN" - "$DSN" <<'EOF'
import sys, threading
import psycopg2
from app.source import SourceDB, ReceiptConflict

dsn = sys.argv[1]
from dataclasses import replace
import app.config as cfg
settings = replace(cfg.settings, pg_dsn=dsn)
src = SourceDB(settings)
SHA = "a" * 64
other = "b" * 64
a_done = threading.Event()
can_commit = threading.Event()
results = {}

def thread_a():
    conn = psycopg2.connect(dsn)
    try:
        conn.autocommit = False
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO deployment_receipts(deployment_no, artifact_no, actual_sha256)"
                " VALUES ('DEP-LOCK', 1001, %s)", (SHA,))
        a_done.set()
        can_commit.wait(10)
        conn.commit()
    finally:
        conn.close()

def thread_b_same():
    a_done.wait(10)
    try:
        row, inserted = src.insert_receipt("DEP-LOCK", 1001, SHA)
        results["same"] = ("ok", inserted, row["actual_sha256"])
    except Exception as e:
        results["same"] = ("err", repr(e))

def thread_b_diff():
    a_done.wait(10)
    try:
        src.insert_receipt("DEP-LOCK", 1002, other)
        results["diff"] = ("ok",)
    except ReceiptConflict as e:
        results["diff"] = ("conflict", e.existing["artifact_no"])
    except Exception as e:
        results["diff"] = ("err", repr(e))

t1 = threading.Thread(target=thread_a)
t2 = threading.Thread(target=thread_b_same)
t3 = threading.Thread(target=thread_b_diff)
t1.start()
a_done.wait(10)
t2.start(); t3.start()   # B 的 INSERT 会在 A 未提交的主键行上等待行锁
import time; time.sleep(2)
can_commit.set()        # A 提交后 B 立刻拿到 UniqueViolation，走保存点兜底
t1.join(10); t2.join(10); t3.join(10)
print("same-path:", results.get("same"))
print("diff-path:", results.get("diff"))
assert results["same"][0] == "ok" and results["same"][1] is False, "同内容撞主键应幂等"
assert results["diff"][0] == "conflict" and results["diff"][1] == 1001, "异内容撞主键应冲突"
print("RACE-SAVEPOINT-OK")
EOF
[ "${PIPESTATUS[0]}" -eq 0 ] && ok "UniqueViolation 保存点兜底：同内容幂等、异内容冲突（无 502）" \
  || bad "保存点并发兜底失败"

# ------------------------------------------------------------- 7. 提交顺序：换版不改写旧结论
echo "=== 7. 后续换版不改写旧结论 + 新回执按新目录判定 ==="
old=$(api /api/receipts/DEP-PEND)
old_lsn=$(echo "$old" | jq -r .commit_lsn)
# 换版：1001 由 SHA_A 改为 SHA_B（一个源事务）
curl -s -X POST "$BASE/api/source/operations" -H 'Content-Type: application/json' \
  -d "{\"operations\":[{\"op\":\"update\",\"artifact_no\":1001,\"service_name\":\"billing-gateway\",\"version\":\"2.0.0\",\"sha256\":\"$SHA_B\"}]}" >/dev/null
# 换版后再录一条回执：实际 SHA 是新值，应判 MATCH（按它自己的提交时刻）
curl -s -X POST "$BASE/api/receipts" -H 'Content-Type: application/json' \
  -d "{\"deployment_no\":\"DEP-NEW\",\"artifact_no\":1001,\"actual_sha256\":\"$SHA_B\"}" >/dev/null
wait_status DEP-NEW MATCH 30 && ok "换版后新回执按新目录判 MATCH" || bad "新回执判定异常"
# 旧结论保持 MATCH，提交点 LSN 不变，快照仍指向旧值
again=$(api /api/receipts/DEP-PEND)
check "$(echo "$again" | jq -r .status)" "MATCH" "旧回执结论未被换版改写"
check "$(echo "$again" | jq -r .commit_lsn)" "$old_lsn" "旧回执提交点保持不变"
check "$(echo "$again" | jq -r '.directory_at_submission.sha256')" "$SHA_A" \
      "旧回执快照仍为换版前的 $SHA_A"
# 用旧实际值再录一条新号：此刻目录已是 SHA_B，应 MISMATCH（证明用的是各自提交时刻）
curl -s -X POST "$BASE/api/receipts" -H 'Content-Type: application/json' \
  -d "{\"deployment_no\":\"DEP-OLDVAL\",\"artifact_no\":1001,\"actual_sha256\":\"$SHA_A\"}" >/dev/null
wait_status DEP-OLDVAL MISMATCH 30 && ok "旧值在换版后录入判 MISMATCH（严格按提交时刻）" \
  || bad "提交时刻判定失效"
# SHA-256 大小写不敏感：当前 1001 为小写 SHA_B，用大写录入应判 MATCH
curl -s -X POST "$BASE/api/receipts" -H 'Content-Type: application/json' \
  -d "{\"deployment_no\":\"DEP-CASE\",\"artifact_no\":1001,\"actual_sha256\":\"$(echo "$SHA_B" | tr a-f A-F)\"}" >/dev/null
wait_status DEP-CASE MATCH 30 && ok "SHA-256 大小写不同但等价时判 MATCH" || bad "大小写归一判定失效"

# ------------------------------------------------------------- 8. 同事务回执与目录变更的顺序原子性
echo "=== 8. 同事务顺序：回执与更新同一源事务 ==="
# 直接在源库一个事务里：插入新编号 + 同号回执，提交后应 MATCH
psql -h "$PGSOCK" -p "$PGPORT" -U postgres -q <<EOF
BEGIN;
INSERT INTO artifacts VALUES (5001, 'atomic-svc', '1.0.0', '$SHA_C');
INSERT INTO deployment_receipts(deployment_no, artifact_no, actual_sha256)
  VALUES ('DEP-TXN', 5001, '$SHA_C');
COMMIT;
EOF
wait_status DEP-TXN MATCH 30 && ok "同事务先插入后回执：提交点目录含本事务插入，判 MATCH" \
  || bad "同事务回执判定异常"
points=$(api /api/points | jq '[.points[]|select(.receipt_count>=1)]|length')
[ "$points" -ge 1 ] && ok "回执出现在提交点列表（receipt_count）" || bad "提交点缺少回执计数"

# ------------------------------------------------------------- 9. 强杀重启：不漏不重、结论不变
echo "=== 9. kill -9 重启一致性 ==="
before=$(api /api/progress | jq -r '.receipt_rows|tostring')
# 应用停摆期间在源库直接录一条回执（模拟响应丢失/应用宕机期间的提交）
stop_app
psql -h "$PGSOCK" -p "$PGPORT" -U postgres -q -c \
  "INSERT INTO deployment_receipts(deployment_no, artifact_no, actual_sha256)
   VALUES ('DEP-OFFLINE', 1002, '$SHA_B')"
check "$(psql -h "$PGSOCK" -p "$PGPORT" -U postgres -tAc \
  "select count(*) from deployment_receipts where deployment_no='DEP-OFFLINE'")" \
      "1" "宕机期间回执在源库不丢"
start_app 0
wait_phase STREAMING 20
wait_status DEP-OFFLINE MATCH 30 && ok "重启后宕机期间回执被补捕获并判 MATCH" || bad "离线回执漏判"
check "$(api /api/progress | jq -r .receipt_rows)" "$((before+1))" \
      "重启后回执总数恰好 +1（无重复结论）"
# 历史所有结论逐一保持
for pair in "DEP-PEND:MATCH" "DEP-MM:MISMATCH" "DEP-NF:NOT_FOUND" "DEP-NEW:MATCH" \
            "DEP-OLDVAL:MISMATCH" "DEP-TXN:MATCH" "DEP-OFFLINE:MATCH"; do
  no=${pair%%:*}; want=${pair##*:}
  check "$(api "/api/receipts/$no" | jq -r .status)" "$want" "重启后 $no 结论仍为 $want"
done
# 重启后同号同内容重试依旧幂等
code=$(curl -s -o /tmp/rc9.json -w '%{http_code}' -X POST "$BASE/api/receipts" \
  -H 'Content-Type: application/json' \
  -d "{\"deployment_no\":\"DEP-OFFLINE\",\"artifact_no\":1002,\"actual_sha256\":\"$SHA_B\"}")
check "$code" "200" "重启后同号重试仍 200"
check "$(jq -r .inserted /tmp/rc9.json)" "false" "重启后重试 inserted=false"
check "$(api /api/progress | jq -r .receipt_rows)" "$((before+1))" "重试不产生重复结论"

# ------------------------------------------------------------- 10. 列表汇总与历史查询保留
echo "=== 10. 列表汇总、404 与旧有历史查询 ==="
summary=$(api /api/receipts | jq -r '.summary|to_entries|map("\(.key)=\(.value)")|sort|join(",")')
echo "    汇总: $summary"
api /api/receipts | jq -e '.summary.MATCH>=4 and .summary.MISMATCH==3 and .summary.NOT_FOUND==1 and .summary.PENDING==0' \
  >/dev/null && ok "汇总计数正确（MATCH>=4, MISMATCH=3, NOT_FOUND=1, PENDING=0）" \
  || bad "汇总计数异常: $summary"
code=$(curl -s -o /dev/null -w '%{http_code}' "$BASE/api/receipts/NO-SUCH-NO")
check "$code" "404" "不存在的部署号返回 404"
# 旧功能仍可用
check "$(api /api/points | jq '.points|length>3')" "true" "提交点历史查询保留"
chain=$(api /api/history/1003 | jq -r '[.history[].change_type]|join(",")')
case "$chain" in *BASELINE*DELETE*) ok "单编号历史链保留: $chain" ;; *) bad "历史链异常: $chain" ;; esac
check "$(api /api/progress | jq -r .phase)" "STREAMING" "最终状态 STREAMING"

echo
echo "======== 回执自测结果: $PASS passed / $FAIL failed ========"
[ "$FAIL" -eq 0 ]
