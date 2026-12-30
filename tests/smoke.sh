#!/usr/bin/env bash
# ============================================================
#  tests/smoke.sh —— 自动化冒烟测试
#  依次验证：聊天互通 / 文件零拷贝下载 / 心跳 / prefork 进程池 / 同步模式
# ============================================================
set -u
cd "$(dirname "$0")/.."

PORT=${PORT:-19100}
SRV_PID=""
PASS=0
FAIL=0

ok()   { echo "  [ OK ] $*"; PASS=$((PASS+1)); }
bad()  { echo "  [FAIL] $*"; FAIL=$((FAIL+1)); }

cleanup() {
    [ -n "$SRV_PID" ] && kill "$SRV_PID" 2>/dev/null
    wait 2>/dev/null
    exit 0
}
trap cleanup EXIT

wait_port() {
    for _ in $(seq 50); do
        (exec 3<>/dev/tcp/127.0.0.1/$1) 2>/dev/null && { exec 3>&- 3<&-; return 0; }
        sleep 0.1
    done
    return 1
}

echo "== 1. 异步服务器 + 两人聊天 =="
./chatserver --port $PORT --workers 1 --threads 4 --heartbeat 1 --files ./files > /tmp/srv.log 2>&1 &
SRV_PID=$!
wait_port $PORT || { echo "服务器起不来"; cat /tmp/srv.log; exit 1; }

./client_cli --port $PORT --nick bob --wait 2500 > /tmp/t_bob.out 2>&1 &
BOB=$!
sleep 0.4
./client_cli --port $PORT --nick alice --send "你好，我是alice" --wait 800 > /tmp/t_alice.out 2>&1
wait $BOB 2>/dev/null
if grep -q "alice: 你好，我是alice" /tmp/t_bob.out; then
    ok "bob 收到了 alice 的消息"
else
    bad "bob 没收到"; cat /tmp/t_bob.out
fi
if grep -q "alice 加入了聊天室" /tmp/t_bob.out; then ok "bob 看到 alice 加入"; else bad "加入通知没到"; fi

echo "== 2. sendfile 文件下载 =="
[ -e received_welcome.txt ] && command rm -f received_welcome.txt
./client_cli --port $PORT --nick carol --getfile welcome.txt --wait 800 > /tmp/t_file.out 2>&1
if cmp -s received_welcome.txt files/welcome.txt; then
    ok "文件内容一致（sendfile 零拷贝）"
else
    bad "文件不一致或没收到"; cat /tmp/t_file.out; ls -l received_welcome.txt 2>&1
fi

echo "== 3. 心跳 =="
./client_cli --port $PORT --nick dave --send hi --wait 2400 --verbose > /tmp/t_hb.out 2>&1
n=$(grep -c "收到 PING" /tmp/t_hb.out 2>/dev/null)
if [ "${n:-0}" -ge 1 ]; then ok "收到 $n 次心跳 PING"; else bad "没收到心跳"; cat /tmp/t_hb.out; fi

kill $SRV_PID 2>/dev/null; wait $SRV_PID 2>/dev/null; SRV_PID=""

echo "== 4. prefork 进程池 + 子进程挂了自动拉起 =="
./chatserver --port $PORT --workers 2 --threads 2 --heartbeat 2 --files ./files > /tmp/srv_pre.log 2>&1 &
SRV_PID=$!
wait_port $PORT || { bad "prefork 起不来"; cat /tmp/srv_pre.log; }
sleep 0.5
KIDS=$(pgrep -P $SRV_PID | head -1)
if [ -n "$KIDS" ]; then
    ok "主进程有子进程: $(pgrep -P $SRV_PID | tr '\n' ' ')"
    kill -9 $KIDS 2>/dev/null
    sleep 1.2
    if grep -q "退出，重启一个" /tmp/srv_pre.log; then
        ok "worker 被杀后自动补了一个"
    else
        bad "没有重启 worker"; cat /tmp/srv_pre.log
    fi
else
    bad "没看到 worker 子进程"
fi
./client_cli --port $PORT --nick eve --send "prefork 还在工作" --wait 500 > /tmp/t_pre.out 2>&1
grep -q "prefork 还在工作" /tmp/t_pre.out && ok "prefork 下聊天正常" || bad "prefork 下聊天失败"
kill $SRV_PID 2>/dev/null; wait $SRV_PID 2>/dev/null; SRV_PID=""

echo "== 5. 同步（阻塞）模式 =="
./chatserver --port $PORT --workers 1 --threads 1 --heartbeat 2 --mode sync --files ./files > /tmp/srv_sync.log 2>&1 &
SRV_PID=$!
wait_port $PORT || { bad "sync 起不来"; cat /tmp/srv_sync.log; }
./client_cli --port $PORT --nick zed --send "sync 模式也能聊" --wait 600 > /tmp/t_sync.out 2>&1
grep -q "sync 模式也能聊" /tmp/t_sync.out && ok "sync 模式聊天正常" || bad "sync 失败"
kill $SRV_PID 2>/dev/null; wait $SRV_PID 2>/dev/null; SRV_PID=""

echo
echo "==== 结果: 通过 $PASS，失败 $FAIL ===="
[ $FAIL -eq 0 ]
