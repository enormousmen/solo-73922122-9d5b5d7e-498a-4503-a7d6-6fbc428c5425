#!/usr/bin/env python3
"""核验并封存功能的端到端自测。

默认自启一个临时 Flask 服务(临时 SQLite + 扫描分块延迟,便于在扫描途中注入
写入/清空),覆盖:
  1. 非法/不符摘要 -> 不封存、保留可写,返回预期与实际原因;
  2. 摘要一致 -> 封存并返回封存摘要;网页含「核验并封存」入口;
  3. 封存后领锁/换领/写入一律 409;模拟重启后仍只读;
  4. 真实进程重启(同一 SQLite 文件)后封存状态与摘要保持,拒绝写入;
  5. 「清空重来」开启新轮次、解除封存;
  6. 扫描期间代理写入被受理,但旧核验因 write_seq 变化作废、提示重试;
  7. 扫描期间「清空重来」,旧请求即使面对相同的全零内容也不能封存新一轮。

也可对已运行的服务执行:
    BASE_URL=http://127.0.0.1:8000 python3 test_seal.py --external
(外部服务需设置 VERIFY_STEP_DELAY_MS>=80 才能稳定复现扫描中途竞争。)
"""
import hashlib
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

FAILURES = []
CHECKS = [0]
PROCS = []
BASE = os.environ.get("BASE_URL", "")


def check(name, cond, detail=""):
    CHECKS[0] += 1
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    if not cond:
        FAILURES.append(name)


def call(method, path, payload=None, base=None, timeout=30):
    base = base or BASE
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(base + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            try:
                return resp.status, json.loads(raw)
            except json.JSONDecodeError:
                return resp.status, {"ok": False, "error": f"non-json: {raw[:200]!r}"}
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, json.loads(raw)
        except json.JSONDecodeError:
            return e.code, {"ok": False, "error": f"non-json {e.code}: {raw[:200]!r}"}


def get_text(path, base=None, timeout=15):
    base = base or BASE
    req = urllib.request.Request(base + path, method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, resp.read().decode("utf-8", "replace")


def call_async(method, path, payload, base=None):
    box = {}

    def worker():
        try:
            box["result"] = call(method, path, payload, base=base, timeout=30)
        except Exception as e:  # noqa: BLE001
            box["error"] = e

    t = threading.Thread(target=worker, daemon=True)
    t.start()
    return t, box


def wait_state(base, pred, timeout=10.0, interval=0.02):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        code, st = call("GET", "/api/state", base=base)
        assert code == 200, (code, st)
        last = st
        if pred(st):
            return st
        time.sleep(interval)
    return last


def free_port():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def start_server(db_path, port, delay_ms=120):
    env = os.environ.copy()
    env.update({
        "DB_PATH": db_path,
        "PORT": str(port),
        "FILE_SIZE": "256",
        "GRACE_SECONDS": "2",
        "VERIFY_STEP_DELAY_MS": str(delay_ms),
    })
    log = open(db_path + ".server.log", "wb")
    proc = subprocess.Popen([sys.executable, "/workspace/app.py"],
                            cwd="/workspace", env=env, stdout=log, stderr=subprocess.STDOUT)
    PROCS.append(proc)
    base = f"http://127.0.0.1:{port}"
    deadline = time.time() + 20
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"server exited early, see {db_path}.server.log")
        try:
            code, _ = call("GET", "/api/state", base=base, timeout=2)
            if code == 200:
                return proc, base, log
        except Exception:
            time.sleep(0.1)
    try:
        proc.terminate()
    except PermissionError:
        pass
    raise RuntimeError(f"server did not become ready; see {db_path}.server.log")


def sha256_bytes(bs):
    return hashlib.sha256(bytes(bs)).hexdigest()


def run_scenarios(base, label, fresh_process_check=False, db_path=None):
    print(f"\n===== {label}: {base} =====")

    # 0. 干净起点
    code, j = call("POST", "/api/reset", {})
    check("清空重来返回新轮次", code == 200 and j["ok"] and j["round"] >= 1, str(j))
    st = wait_state(base, lambda s: s["seal"]["round"] == j["round"])
    check("初始为可写未封存", st["seal"]["sealed"] is False and st["seal"]["verify_status"] == "idle")

    # 1. 非法摘要
    code, j = call("POST", "/api/verify", {"expected": "not-a-sha"})
    check("非法 SHA-256 被拒(400)", code == 400 and not j["ok"], str(j)[:160])
    st = call("GET", "/api/state")[1]
    check("非法摘要不改变封存状态", st["seal"]["sealed"] is False)

    # 2. 写入一段已知镜像并取得摘要
    code, j = call("POST", "/api/acquire", {"agent": "A", "start": 0, "end": 256}, base=base)
    check("A 领取整镜像 [0,256)", code == 200 and j["ok"], str(j)[:160])
    tok = j["token"]
    pattern = bytes((i * 7 + 3) & 0xFF for i in range(256))
    code, j = call("POST", "/api/write",
                   {"agent": "A", "token": tok, "offset": 0, "data": pattern.hex()}, base=base)
    check("写入 256 字节演练镜像", code == 200 and j["ok"], str(j)[:160])
    code, dg = call("GET", "/api/digest", base=base)
    expected = dg["sha256"]
    check("摘要接口与本地计算一致", code == 200 and expected == sha256_bytes(pattern), expected)

    # 3. 错误摘要 -> 不符,保留可写
    wrong = "0" * 64
    code, j = call("POST", "/api/verify", {"expected": wrong}, base=base, timeout=30)
    check("错误摘要返回 409 且 code=mismatch",
          code == 409 and j.get("code") == "mismatch" and j.get("actual") == expected,
          f"code={code} resp_code={j.get('code')}")
    check("不符原因包含预期与实际摘要",
          wrong in j.get("error", "") and expected in j.get("error", ""), j.get("error", "")[:200])
    st = call("GET", "/api/state", base=base)[1]
    check("摘要不符后仍未封存", st["seal"]["sealed"] is False
          and st["seal"]["verify_status"] == "mismatch"
          and st["seal"]["verify_actual"] == expected)
    code, j = call("POST", "/api/write",
                   {"agent": "A", "token": tok, "offset": 10, "data": bytes([0xAB]).hex()},
                   base=base)
    check("摘要不符后写入仍被受理(可写状态保留)", code == 200 and j["ok"], str(j)[:160])
    # 恢复 pattern 字节,使后续正确核验基于已知内容
    call("POST", "/api/write",
         {"agent": "A", "token": tok, "offset": 10, "data": bytes([pattern[10]]).hex()},
         base=base)

    # 4. 正确摘要 -> 封存
    code, j = call("POST", "/api/verify", {"expected": expected}, base=base, timeout=30)
    check("正确摘要核验并封存成功",
          code == 200 and j["ok"] and j.get("sealed") is True and j.get("sha256") == expected,
          f"code={code} {str(j)[:200]}")
    st = call("GET", "/api/state", base=base)[1]
    check("状态显示已封存及封存后摘要",
          st["seal"]["sealed"] is True and st["seal"]["seal_sha256"] == expected
          and st["seal"]["seal_expected"] == expected and st["seal"]["seal_at"])
    code, page = get_text("/", base=base)
    check("原网页含「核验并封存」入口与封存面板",
          code == 200 and "核验并封存" in page and "seal-expected" in page
          and "sealBadge" in page and "doVerifySeal" in page)

    # 5. 封存后拒绝领锁/换领/写入
    code, j = call("POST", "/api/acquire", {"agent": "B", "start": 0, "end": 64}, base=base)
    check("封存后领锁被拒(409)", code == 409 and not j["ok"] and j.get("sealed") is True, str(j)[:160])
    code, j = call("POST", "/api/reclaim", {"agent": "A", "old_token": tok}, base=base)
    check("封存后换领被拒(409)", code == 409 and not j["ok"] and j.get("sealed") is True, str(j)[:160])
    code, j = call("POST", "/api/write",
                   {"agent": "A", "token": tok, "offset": 0, "data": "41"}, base=base)
    check("封存后写入被拒(409)", code == 409 and not j["ok"] and j.get("sealed") is True, str(j)[:160])
    st = call("GET", "/api/state", base=base)[1]
    check("封存拒绝未改动字节", st["bytes"][0] == pattern[0] and st["bytes"][10] == pattern[10])

    # 6. 模拟服务重启(同进程恢复路径)仍只读
    code, j = call("POST", "/api/restart", {}, base=base)
    check("模拟重启成功", code == 200 and j["ok"], str(j)[:120])
    st = wait_state(base, lambda s: True)
    check("模拟重启后保持封存与摘要", st["seal"]["sealed"] is True
          and st["seal"]["seal_sha256"] == expected)
    code, j = call("POST", "/api/write",
                   {"agent": "A", "token": tok, "offset": 0, "data": "42"}, base=base)
    check("模拟重启后写入仍被拒", code == 409 and j.get("sealed") is True)

    if fresh_process_check:
        # 7. 新进程启动同一 SQLite 文件(等价于服务重启后的启动路径):
        #    本沙箱禁止向进程发信号,无法 kill 旧进程,故用第二个全新进程
        #    打开同一 DB,验证封存标记与摘要从磁盘恢复且强制只读。
        print("  -- 新进程打开同一 SQLite 文件(重启恢复路径) --")
        port2 = free_port()
        _proc2, base2, _log2 = start_server(db_path, port2, delay_ms=120)
        st = wait_state(base2, lambda s: True)
        check("新进程启动后封存状态保持", st["seal"]["sealed"] is True,
              f"seal={json.dumps(st['seal'], ensure_ascii=False)[:200]}")
        check("新进程启动后封存摘要不变", st["seal"]["seal_sha256"] == expected)
        code, j = call("POST", "/api/acquire", {"agent": "C", "start": 100, "end": 120}, base=base2)
        check("新进程中领锁仍被拒", code == 409 and j.get("sealed") is True)
        code, j = call("POST", "/api/reclaim", {"agent": "A", "old_token": tok}, base=base2)
        check("新进程中换领仍被拒", code == 409 and j.get("sealed") is True)
        code, j = call("POST", "/api/write",
                       {"agent": "A", "token": tok, "offset": 0, "data": "43"}, base=base2)
        check("新进程中写入仍被拒", code == 409 and j.get("sealed") is True)
        base = base2

    # 8. 清空重来 -> 新可写轮次,封存解除
    code, j = call("POST", "/api/reset", {}, base=base)
    new_round = j["round"]
    check("封存后清空重来开启新一轮", code == 200 and j["ok"] and new_round > 0, str(j))
    st = wait_state(base, lambda s: s["seal"]["round"] == new_round)
    check("新一轮可写且封存标记清除", st["seal"]["sealed"] is False
          and st["seal"]["seal_sha256"] == "" and st["bytes"] == [0] * 256)
    code, j = call("POST", "/api/acquire", {"agent": "A", "start": 0, "end": 64}, base=base)
    check("新一轮可以领锁", code == 200 and j["ok"], str(j)[:120])
    t2 = j["token"]
    code, j = call("POST", "/api/write",
                   {"agent": "A", "token": t2, "offset": 0, "data": "524f554e44"}, base=base)
    check("新一轮可以写入", code == 200 and j["ok"], str(j)[:120])
    call("POST", "/api/reset", {}, base=base)  # 回到全零干净态


def run_race_scenarios(base):
    print(f"\n===== 扫描竞争场景: {base} =====")
    zero_digest = sha256_bytes([0] * 256)

    # ---- A. 扫描期间写入:写入受理,旧核验作废提示重试 ----
    call("POST", "/api/reset", {}, base=base)
    code, j = call("POST", "/api/acquire", {"agent": "A", "start": 0, "end": 256}, base=base)
    check("竞争A: 领取整镜像锁", code == 200 and j["ok"], str(j)[:120])
    tok = j["token"]
    pattern = bytes((i * 13 + 1) & 0xFF for i in range(256))
    call("POST", "/api/write",
         {"agent": "A", "token": tok, "offset": 0, "data": pattern.hex()}, base=base)
    dg = call("GET", "/api/digest", base=base)[1]["sha256"]
    check("竞争A: 初始摘要正确", dg == sha256_bytes(pattern), dg)

    t, box = call_async("POST", "/api/verify", {"expected": dg}, base=base)
    st = wait_state(base, lambda s: s["seal"]["verify_status"] == "scanning", timeout=5)
    check("竞争A: 核验进入扫描中", st is not None and st["seal"]["verify_status"] == "scanning")
    time.sleep(0.25)  # 落在分块扫描窗口内(每块延迟 ~120ms)
    code, j = call("POST", "/api/write",
                   {"agent": "A", "token": tok, "offset": 128, "data": "ee"}, base=base)
    check("竞争A: 扫描期间代理写入被受理", code == 200 and j["ok"], str(j)[:160])
    t.join(timeout=20)
    check("竞争A: 旧核验请求已返回", not t.is_alive() and "result" in box, str(box.get("error")))
    if "result" in box:
        code, j = box["result"]
        check("竞争A: 改写后旧核验作废(409 stale)",
              code == 409 and j.get("code") == "stale" and "改写" in j.get("error", ""),
              f"code={code} resp_code={j.get('code')} {str(j)[:200]}")
    st = call("GET", "/api/state", base=base)[1]
    check("竞争A: 未封存且状态为 stale",
          st["seal"]["sealed"] is False and st["seal"]["verify_status"] == "stale",
          st["seal"]["verify_status"])

    # 用改写后的真实摘要重新核验 -> 成功封存(证明可重新核验)
    new_dg = call("GET", "/api/digest", base=base)[1]["sha256"]
    code, j = call("POST", "/api/verify", {"expected": new_dg}, base=base, timeout=30)
    check("竞争A: 按新摘要重新核验并封存成功",
          code == 200 and j["ok"] and j.get("sha256") == new_dg, f"code={code} {str(j)[:160]}")

    # ---- B. 扫描期间清空重来:相同全零内容也不能封存新一轮 ----
    call("POST", "/api/reset", {}, base=base)  # 第 N+1 轮,全零
    code, zd = call("GET", "/api/digest", base=base)
    check("竞争B: 清空后为全零镜像", code == 200 and zd["sha256"] == zero_digest, zd.get("sha256"))
    t, box = call_async("POST", "/api/verify", {"expected": zero_digest}, base=base)
    st = wait_state(base, lambda s: s["seal"]["verify_status"] == "scanning", timeout=5)
    check("竞争B: 旧核验开始扫描全零镜像", st is not None)
    time.sleep(0.25)
    code, j = call("POST", "/api/reset", {}, base=base)  # 再次清空:字节仍全零、轮次+1
    reset_round = j.get("round")
    check("竞争B: 核验途中清空重来成功", code == 200 and j["ok"], str(j)[:120])
    t.join(timeout=20)
    check("竞争B: 旧请求已返回", not t.is_alive() and "result" in box, str(box.get("error")))
    if "result" in box:
        code, j = box["result"]
        check("竞争B: 旧请求被轮次栅栏拒绝(409 stale)",
              code == 409 and j.get("code") == "stale" and "清空重来" in j.get("error", ""),
              f"code={code} resp_code={j.get('code')} {str(j)[:220]}")
    st = call("GET", "/api/state", base=base)[1]
    check("竞争B: 旧请求没有封存新一轮",
          st["seal"]["sealed"] is False and st["seal"]["round"] == reset_round,
          f"sealed={st['seal']['sealed']} round={st['seal']['round']} reset={reset_round}")
    # 新一轮用相同的全零摘要重新核验,应当可以封存
    code, j = call("POST", "/api/verify", {"expected": zero_digest}, base=base, timeout=30)
    check("竞争B: 新一轮重新核验相同内容可封存",
          code == 200 and j["ok"] and j.get("sha256") == zero_digest,
          f"code={code} {str(j)[:200]}")
    st = call("GET", "/api/state", base=base)[1]
    check("竞争B: 新一轮确实已封存且摘要为全零 SHA-256",
          st["seal"]["sealed"] is True and st["seal"]["seal_sha256"] == zero_digest)
    call("POST", "/api/reset", {}, base=base)


def main():
    global BASE
    external = "--external" in sys.argv or bool(os.environ.get("BASE_URL"))
    db_dir = tempfile.mkdtemp(prefix="seal-test-")
    db_path = os.path.join(db_dir, "seal-test.db")
    try:
        if external:
            BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000").rstrip("/")
            print(f"== 外部服务模式 {BASE} ==")
            run_scenarios(BASE, "外部服务基础/封存", fresh_process_check=False)
            run_race_scenarios(BASE)
        else:
            port = free_port()
            _proc, BASE, _log = start_server(db_path, port)
            run_scenarios(BASE, "自启服务(含新进程持久化检查)",
                          fresh_process_check=True, db_path=db_path)
            # 竞争场景仍打第一个进程;两个进程共用同一 SQLite 文件
            run_race_scenarios(BASE)
    finally:
        # 本沙箱禁止 kill/信号;尽力清理,失败也不影响测试结论
        for proc in PROCS:
            try:
                proc.terminate()
                proc.wait(timeout=3)
            except Exception:
                pass

    print(f"\n== {CHECKS[0] - len(FAILURES)}/{CHECKS[0]} 项通过 ==")
    if FAILURES:
        print("失败项:", ", ".join(FAILURES))
        return 1
    print("封存自测全部通过 ✔")
    return 0


if __name__ == "__main__":
    sys.exit(main())
