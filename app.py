#!/usr/bin/env python3
"""备份镜像分段写锁演练(单文件 Flask 版)。

场景:两台代理按左闭右开字节区间 [start, end) 对同一份备份镜像分段写入。
SQLite 持久化文件字节与锁表,语义如下:

* 领锁:区间与任何 active / grace 锁重叠即拒绝;无冲突则授予单调递增锁号。
* 释放:仅锁的持有代理可释放。
* 重启:进程启动时,所有 active 锁转入 grace(暂留 GRACE_SECONDS 秒),
  期间另一台代理领不走该区间;无冲突的领锁与写入照常。
* 换领:grace 中的旧锁号只能由原代理按原区间换领一次新锁号;
  逾期未换领,区间自动释放。
* 写入:提交时校验锁号仍有效(active)且其区间覆盖全部待写字节,
  否则拒绝并保留原内容。
* 核验并封存:按偏移顺序读取整份镜像的原始字节并计算 SHA-256。扫描期间
  写入照常受理;只有扫描前后镜像版本未变(reset 轮次未变)且摘要与源端
  预期一致时,才在同一个封存事务中把镜像转为只读。封存后领锁/换领/写入
  均被拒绝,重启保持只读;清空重来会开启新的可写轮次。
"""
import hashlib
import os
import re
import sqlite3
import threading
import time
import uuid

from flask import Flask, g, jsonify, request

FILE_SIZE = int(os.environ.get("FILE_SIZE", "256"))      # 新库初始化时的镜像大小
GRACE_SECONDS = float(os.environ.get("GRACE_SECONDS", "30"))
# 演练参数:每扫描 32 字节暂停若干毫秒,用于模拟大镜像耗时,便于在扫描中途
# 注入写入/清空来验证并发语义。默认 0,不影响正常运行。
VERIFY_STEP_DELAY_MS = int(os.environ.get("VERIFY_STEP_DELAY_MS", "0"))
DB_PATH = os.environ.get(
    "DB_PATH",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "demo.db"),
)
PORT = int(os.environ.get("PORT", "8000"))
MAX_WRITE = 4096
SCAN_CHUNK = 32           # 扫描时每次从 SQLite 取的字节数(只影响进度/暂停粒度)
HEX_RE = re.compile(r"^[0-9a-fA-F]*$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")

app = Flask(__name__)
MUTEX = threading.RLock()  # 单进程演练:互斥锁保证"检查-写入"序列原子完成
SIZE = FILE_SIZE           # 实际生效的镜像大小(已有库以库内字节数为准),boot() 中确定

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS file_bytes (
  off INTEGER PRIMARY KEY CHECK (off >= 0),
  val INTEGER NOT NULL CHECK (val BETWEEN 0 AND 255)
);
CREATE TABLE IF NOT EXISTS locks (
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  token         INTEGER NOT NULL UNIQUE,      -- 锁号(栅栏令牌),单调递增
  agent         TEXT NOT NULL,
  start_off     INTEGER NOT NULL,             -- 左闭
  end_off       INTEGER NOT NULL,             -- 右开
  state         TEXT NOT NULL
                CHECK (state IN ('active','grace','released','reclaimed')),
  acquired_at   REAL NOT NULL,
  grace_deadline REAL,
  closed_at     REAL,
  reclaim_of    INTEGER                       -- 由哪个旧锁号换领而来
);
CREATE TABLE IF NOT EXISTS events (
  id      INTEGER PRIMARY KEY AUTOINCREMENT,
  ts      REAL NOT NULL,
  agent   TEXT,
  action  TEXT NOT NULL,
  detail  TEXT
);
"""

# meta 键说明:
#   next_token     下一个锁号(单调递增)
#   round          当前轮次;"清空重来"时 +1。
#                  seal_round / verify_token 里的轮次与当前轮次不符即视为旧一轮请求。
#   write_seq      每次受理写入 +1,供核验判断"扫描期间是否发生过改写"
#   sealed         镜像是否已封存(只读):0/1
#   seal_sha256    封存时实际算得的镜像 SHA-256(hex)
#   seal_expected  源端给出的预期 SHA-256(hex)
#   seal_at        封存时间戳
#   seal_round     执行封存时所在的轮次
#   verify_token   最近一次核验的请求号(用于丢弃被清空/新核验淘汰的旧请求)
#   verify_status  最近一次核验的结果:idle/scanning/mismatch/stale/sealed
#   verify_expected / verify_actual / verify_error / verify_at
META_DEFAULTS = {
    "next_token": "1",
    "round": "1",
    "write_seq": "0",
    "sealed": "0",
    "seal_sha256": "",
    "seal_expected": "",
    "seal_at": "",
    "seal_round": "",
    "verify_token": "",
    "verify_status": "idle",
    "verify_expected": "",
    "verify_actual": "",
    "verify_error": "",
    "verify_at": "",
    "verify_progress": "0",
}


# ---------------------------------------------------------------- 基础工具

def connect():
    db = sqlite3.connect(DB_PATH, timeout=10)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA busy_timeout=5000")
    return db


def get_db():
    """请求作用域连接。"""
    if "db" not in g:
        g.db = connect()
    return g.db


@app.teardown_appcontext
def close_db(_exc):
    db = g.pop("db", None)
    if db is not None:
        db.close()


def log_event(db, agent, action, detail):
    db.execute(
        "INSERT INTO events(ts, agent, action, detail) VALUES (?,?,?,?)",
        (time.time(), agent, action, detail),
    )
    db.execute(
        "DELETE FROM events WHERE id NOT IN "
        "(SELECT id FROM events ORDER BY id DESC LIMIT 500)"
    )


def next_token(db):
    """分配单调递增锁号(栅栏令牌),重启不归零。"""
    tok = int(db.execute("SELECT value FROM meta WHERE key='next_token'").fetchone()[0])
    db.execute("UPDATE meta SET value=? WHERE key='next_token'", (str(tok + 1),))
    return tok


def meta_get(db, key, default=""):
    row = db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    return row[0] if row else default


def meta_set(db, key, value):
    db.execute("INSERT INTO meta(key, value) VALUES (?,?) "
               "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))


def current_round(db):
    return int(meta_get(db, "round", "0") or 0)


def is_sealed(db):
    return meta_get(db, "sealed", "0") == "1"


def seal_unavailable(db, agent, action, detail):
    """封存(只读)状态下统一拒绝。返回 (jsonify, status) 或 None。"""
    if not is_sealed(db):
        return None
    log_event(db, agent, action + "被拒", detail + ";镜像已封存只读;原内容保留")
    return err("镜像已封存只读:拒绝" + action + ";原内容保留", 409,
               sealed=True, seal_sha256=meta_get(db, "seal_sha256"))


def seal_state(db):
    """供 /api/state 与页面使用的封存/核验快照。"""
    sealed = is_sealed(db)
    seal_at = meta_get(db, "seal_at", "")
    verify_at = meta_get(db, "verify_at", "")
    return {
        "sealed": sealed,
        "round": current_round(db),
        "seal_sha256": meta_get(db, "seal_sha256", ""),
        "seal_expected": meta_get(db, "seal_expected", ""),
        "seal_at": float(seal_at) if seal_at else None,
        "seal_round": int(meta_get(db, "seal_round", "0") or 0) or None,
        "verify_status": meta_get(db, "verify_status", "idle"),
        "verify_expected": meta_get(db, "verify_expected", ""),
        "verify_actual": meta_get(db, "verify_actual", ""),
        "verify_error": meta_get(db, "verify_error", ""),
        "verify_at": float(verify_at) if verify_at else None,
        "verify_progress": int(meta_get(db, "verify_progress", "0") or 0),
    }



def expire_grace(db):
    """把已过暂留期的 grace 锁释放。每次决策前调用,保证判断基于最新状态。"""
    now_ts = time.time()
    cur = db.execute(
        "UPDATE locks SET state='released', closed_at=? "
        "WHERE state='grace' AND grace_deadline<=?",
        (now_ts, now_ts),
    )
    if cur.rowcount:
        log_event(db, None, "逾期释放", f"{cur.rowcount} 个暂留区间逾期未换领,已释放")


def recover_on_boot(db):
    """重启恢复:仍持有的锁转入 grace,暂留 GRACE_SECONDS 秒。"""
    now_ts = time.time()
    n = db.execute("SELECT COUNT(*) FROM locks WHERE state='active'").fetchone()[0]
    db.execute(
        "UPDATE locks SET state='grace', grace_deadline=? WHERE state='active'",
        (now_ts + GRACE_SECONDS,),
    )
    log_event(
        db, None, "服务重启",
        f"{n} 个持有中区间转入暂留,{GRACE_SECONDS:.0f}s 内仅原代理可凭旧锁号按原区间换领",
    )
    return n


def lock_dict(row, now_ts):
    d = {
        "token": row["token"],
        "agent": row["agent"],
        "start": row["start_off"],
        "end": row["end_off"],
        "state": row["state"],
        "acquired_at": row["acquired_at"],
        "reclaim_of": row["reclaim_of"],
    }
    if row["state"] == "grace" and row["grace_deadline"] is not None:
        d["grace_remaining"] = max(0.0, row["grace_deadline"] - now_ts)
    return d


def err(message, status=400, **extra):
    payload = {"ok": False, "error": message}
    payload.update(extra)
    return jsonify(payload), status


def body():
    return request.get_json(force=True, silent=True) or {}


def get_agent(d):
    return str(d.get("agent", "")).strip()[:32]


def get_int(d, key):
    try:
        return int(d.get(key))
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------- 启动恢复

def init_db():
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    db = connect()
    try:
        db.executescript(SCHEMA)
        if db.execute("SELECT COUNT(*) FROM file_bytes").fetchone()[0] == 0:
            db.executemany(
                "INSERT INTO file_bytes(off, val) VALUES (?, 0)",
                [(i,) for i in range(FILE_SIZE)],
            )
        db.execute("INSERT OR IGNORE INTO meta(key, value) VALUES ('next_token', '1')")
        for key, value in META_DEFAULTS.items():
            db.execute("INSERT OR IGNORE INTO meta(key, value) VALUES (?,?)",
                       (key, value))
        db.commit()
        return db.execute("SELECT COUNT(*) FROM file_bytes").fetchone()[0]
    finally:
        db.close()


def boot():
    """进程启动入口:建库/播种,然后把重启前仍持有的锁转入暂留。"""
    global SIZE
    SIZE = init_db()
    db = connect()
    try:
        with db:
            recover_on_boot(db)
    finally:
        db.close()


boot()  # 模块加载即执行,保证任何请求到达前完成恢复


# ---------------------------------------------------------------- API

@app.post("/api/acquire")
def api_acquire():
    d = body()
    agent = get_agent(d)
    start, end = get_int(d, "start"), get_int(d, "end")
    if not agent:
        return err("缺少 agent")
    if start is None or end is None:
        return err("start/end 必须是整数")
    if not (0 <= start < end <= SIZE):
        return err(f"区间需满足 0 <= start < end <= {SIZE}(左闭右开)")
    with MUTEX:
        db = get_db()
        with db:
            expire_grace(db)
            denied = seal_unavailable(db, agent, "领锁", f"[{start},{end})")
            if denied:
                return denied
            conflict = db.execute(
                "SELECT * FROM locks WHERE state IN ('active','grace')"
                " AND start_off < ? AND ? < end_off ORDER BY token LIMIT 1",
                (end, start),
            ).fetchone()
            if conflict:
                log_event(
                    db, agent, "领锁被拒",
                    f"[{start},{end}) 与锁号 {conflict['token']}"
                    f"({conflict['agent']},{conflict['state']})"
                    f"[{conflict['start_off']},{conflict['end_off']}) 冲突",
                )
                hint = "区间在重启暂留中,请由原代理换领或等暂留期结束" \
                    if conflict["state"] == "grace" else "区间被占用"
                return err(f"领锁拒绝:{hint},与锁号 {conflict['token']} 冲突", 409,
                           conflict=lock_dict(conflict, time.time()))
            tok = next_token(db)
            db.execute(
                "INSERT INTO locks(token, agent, start_off, end_off, state, acquired_at)"
                " VALUES (?,?,?,?,'active',?)",
                (tok, agent, start, end, time.time()),
            )
            log_event(db, agent, "领锁", f"锁号 {tok} → [{start},{end})")
            return jsonify({"ok": True, "token": tok, "start": start, "end": end,
                            "message": f"锁号 {tok} 已授予 {agent}:[{start},{end})"})


@app.post("/api/release")
def api_release():
    d = body()
    agent, token = get_agent(d), get_int(d, "token")
    if not agent or token is None:
        return err("缺少 agent 或 token")
    with MUTEX:
        db = get_db()
        with db:
            expire_grace(db)
            lock = db.execute("SELECT * FROM locks WHERE token=?", (token,)).fetchone()
            if lock is None:
                return err("锁号不存在", 404)
            if lock["agent"] != agent:
                return err("锁号属于其他代理,不能释放", 403)
            if lock["state"] not in ("active", "grace"):
                return err(f"锁号已处于 {lock['state']} 状态", 409)
            db.execute("UPDATE locks SET state='released', closed_at=? WHERE id=?",
                       (time.time(), lock["id"]))
            log_event(db, agent, "释放",
                      f"锁号 {token} [{lock['start_off']},{lock['end_off']})")
            return jsonify({"ok": True, "message": f"锁号 {token} 已释放"})


@app.post("/api/reclaim")
def api_reclaim():
    """重启暂留期内,原代理凭旧锁号按原区间换领一次新锁号。"""
    d = body()
    agent, old_token = get_agent(d), get_int(d, "old_token")
    if not agent or old_token is None:
        return err("缺少 agent 或 old_token")
    with MUTEX:
        db = get_db()
        with db:
            expire_grace(db)
            denied = seal_unavailable(db, agent, "换领", f"旧锁号 {old_token}")
            if denied:
                return denied
            old = db.execute("SELECT * FROM locks WHERE token=?", (old_token,)).fetchone()
            if old is None:
                return err("旧锁号不存在", 404)
            if old["agent"] != agent:
                return err("旧锁号属于其他代理,不能换领", 403)
            if old["state"] == "reclaimed":
                return err("旧锁号已换领过一次,不能重复使用", 409)
            if old["state"] == "released":
                return err("旧锁号已释放(逾期未换领或已主动释放),请重新领锁", 409)
            if old["state"] == "active":
                return err("锁号仍在有效期内,无需换领", 409)
            now_ts = time.time()
            new_tok = next_token(db)
            db.execute("UPDATE locks SET state='reclaimed', closed_at=? WHERE id=?",
                       (now_ts, old["id"]))
            db.execute(
                "INSERT INTO locks(token, agent, start_off, end_off, state,"
                " acquired_at, reclaim_of) VALUES (?,?,?,?,'active',?,?)",
                (new_tok, agent, old["start_off"], old["end_off"], now_ts, old["token"]),
            )
            log_event(db, agent, "换领",
                      f"旧锁号 {old['token']} → 新锁号 {new_tok},"
                      f"区间 [{old['start_off']},{old['end_off']})")
            return jsonify({"ok": True, "token": new_tok, "old_token": old["token"],
                            "start": old["start_off"], "end": old["end_off"],
                            "message": f"旧锁号 {old['token']} 已换领新锁号 {new_tok},"
                                       f"区间 [{old['start_off']},{old['end_off']})"})


@app.post("/api/write")
def api_write():
    d = body()
    agent, token, offset = get_agent(d), get_int(d, "token"), get_int(d, "offset")
    if not agent or token is None or offset is None:
        return err("缺少 agent / token / offset")
    raw = re.sub(r"\s+", "", str(d.get("data", "")))
    if not raw or not HEX_RE.match(raw) or len(raw) % 2:
        return err("data 需为非空偶数长度十六进制串(可含空格)")
    payload = bytes.fromhex(raw)
    if len(payload) > MAX_WRITE:
        return err(f"单次写入不能超过 {MAX_WRITE} 字节")
    if not (0 <= offset and offset + len(payload) <= SIZE):
        return err(f"写入越界:需 0 <= offset 且 offset+len <= {SIZE}")
    with MUTEX:
        db = get_db()
        with db:  # 校验与落库在同一事务,拒绝时不产生任何修改
            expire_grace(db)
            denied = seal_unavailable(db, agent, "写入",
                                      f"锁号 {token} @ {offset} +{len(payload)}B")
            if denied:
                return denied
            lock = db.execute("SELECT * FROM locks WHERE token=?", (token,)).fetchone()
            if lock is None or lock["agent"] != agent or lock["state"] != "active":
                if lock is None:
                    why = "锁号不存在"
                elif lock["agent"] != agent:
                    why = "锁号属于其他代理"
                else:
                    why = f"锁号状态为 {lock['state']},不是有效持有"
                log_event(db, agent, "写入被拒",
                          f"锁号 {token} @ {offset} +{len(payload)}B:{why};原内容保留")
                return err(f"写入拒绝:{why};原内容保留", 409)
            end = offset + len(payload)
            if not (lock["start_off"] <= offset and end <= lock["end_off"]):
                log_event(db, agent, "写入被拒",
                          f"锁号 {token} 区间 [{lock['start_off']},{lock['end_off']})"
                          f"不覆盖 [{offset},{end});原内容保留")
                return err(f"写入拒绝:锁号区间 [{lock['start_off']},{lock['end_off']})"
                           f"未覆盖全部待写字节 [{offset},{end});原内容保留", 409)
            db.executemany(
                "UPDATE file_bytes SET val=? WHERE off=?",
                [(b, offset + i) for i, b in enumerate(payload)],
            )
            meta_set(db, "write_seq", int(meta_get(db, "write_seq", "0") or 0) + 1)
            log_event(db, agent, "写入", f"锁号 {token} @ {offset} +{len(payload)}B")
            return jsonify({"ok": True, "written": len(payload), "offset": offset,
                            "message": f"已写入 {len(payload)} 字节 @ {offset}"})


@app.post("/api/restart")
def api_restart():
    """模拟服务重启:与真实重启走同一条恢复路径(recover_on_boot)。"""
    with MUTEX:
        db = get_db()
        with db:
            n = recover_on_boot(db)
    return jsonify({"ok": True, "moved_to_grace": n,
                    "message": f"模拟重启完成:{n} 个持有中区间进入 "
                               f"{GRACE_SECONDS:.0f}s 暂留"})


@app.post("/api/reset")
def api_reset():
    """清空重来:开启新的可写轮次。

    轮次 +1 使所有在途核验请求立即作废——旧请求即使面对字节完全相同的镜像,
    也不能把新一轮封存掉。同时解除上一轮的封存(若有)并清空字节与锁表。
    """
    with MUTEX:
        db = get_db()
        with db:
            new_round = current_round(db) + 1
            meta_set(db, "round", new_round)
            meta_set(db, "sealed", "0")
            meta_set(db, "seal_sha256", "")
            meta_set(db, "seal_expected", "")
            meta_set(db, "seal_at", "")
            meta_set(db, "seal_round", "")
            meta_set(db, "verify_token", "")
            meta_set(db, "verify_status", "idle")
            meta_set(db, "verify_expected", "")
            meta_set(db, "verify_actual", "")
            meta_set(db, "verify_error", "")
            meta_set(db, "verify_at", "")
            meta_set(db, "write_seq", "0")
            db.execute("DELETE FROM locks")
            db.execute("UPDATE file_bytes SET val=0")
            log_event(db, None, "清空",
                      f"文件字节清零,锁表清空,开启第 {new_round} 轮可写镜像"
                      f"(在途核验全部作废;锁号计数保持单调递增)")
    return jsonify({"ok": True, "round": new_round,
                    "message": f"已清空文件与锁表,第 {new_round} 轮可写"})


@app.post("/api/verify")
def api_verify():
    """核验并封存:按偏移顺序读取整份镜像的原始字节计算 SHA-256。

    扫描分块进行,块与块之间释放互斥锁,因此扫描期间写入照常受理。
    只有以下条件同时成立才在同一封存事务中转为只读:
      * 仍在发起核验的那一轮(期间的"清空重来"会让本轮请求作废);
      * 本次核验仍是最新一次(被更新的核验取代则作废);
      * 扫描期间没有任何写入(write_seq 未变);
      * 实际摘要 == 源端预期摘要。
    摘要不符或扫描期间被改写时,镜像保持可写,并说明原因。
    """
    d = body()
    expected = str(d.get("expected", "")).strip().lower()
    if not SHA256_RE.match(expected):
        return err("expected 需为 64 位十六进制 SHA-256 摘要")
    req_id = uuid.uuid4().hex
    with MUTEX:
        db = get_db()
        with db:
            if is_sealed(db):
                log_event(db, None, "核验被拒", "镜像已封存只读")
                return err("镜像已封存只读,不能再次核验;如需重来请先清空", 409,
                           sealed=True, seal_sha256=meta_get(db, "seal_sha256"))
            start_round = current_round(db)
            start_seq = int(meta_get(db, "write_seq", "0") or 0)
            meta_set(db, "verify_token", req_id)
            meta_set(db, "verify_status", "scanning")
            meta_set(db, "verify_expected", expected)
            meta_set(db, "verify_actual", "")
            meta_set(db, "verify_error", "")
            meta_set(db, "verify_at", "")
            meta_set(db, "verify_progress", "0")
            log_event(db, None, "核验开始",
                      f"第 {start_round} 轮,按偏移顺序扫描 {SIZE} 字节,"
                      f"预期摘要 {expected[:12]}…")

    def aborted(reason):
        """本次请求不再写入任何状态(可能属于已被清空的轮次),只回报。"""
        return err(reason, 409, code="stale", expected=expected)

    digest = hashlib.sha256()
    offset = 0
    while offset < SIZE:
        stop = min(offset + SCAN_CHUNK, SIZE)
        with MUTEX:
            db = get_db()
            with db:
                if current_round(db) != start_round:
                    return aborted("核验已作废:镜像已被清空重来,旧请求不会封存新一轮,请重新核验")
                if meta_get(db, "verify_token") != req_id:
                    return aborted("核验已作废:已发起更新的核验,本次结果不再采用,请重新核验")
                rows = db.execute(
                    "SELECT off, val FROM file_bytes WHERE off>=? AND off<? ORDER BY off",
                    (offset, stop),
                ).fetchall()
                if len(rows) != stop - offset:
                    return err("核验失败:镜像字节表不完整", 500, code="error")
                meta_set(db, "verify_progress", stop)
        digest.update(bytes(r["val"] for r in rows))
        offset = stop
        if VERIFY_STEP_DELAY_MS > 0:
            time.sleep(VERIFY_STEP_DELAY_MS / 1000.0)

    actual = digest.hexdigest()
    with MUTEX:
        db = get_db()
        with db:
            if current_round(db) != start_round:
                return aborted("核验已作废:镜像已被清空重来,旧请求不会封存新一轮,请重新核验")
            if meta_get(db, "verify_token") != req_id:
                return aborted("核验已作废:已发起更新的核验,本次结果不再采用,请重新核验")
            if is_sealed(db):
                return err("镜像已封存只读,本次核验结果未采用", 409, code="sealed",
                           seal_sha256=meta_get(db, "seal_sha256"))
            seq_now = int(meta_get(db, "write_seq", "0") or 0)
            now_ts = time.time()
            if seq_now != start_seq:
                meta_set(db, "verify_status", "stale")
                meta_set(db, "verify_actual", actual)
                meta_set(db, "verify_error", "扫描期间镜像被改写")
                meta_set(db, "verify_at", now_ts)
                log_event(db, None, "核验作废",
                          "扫描期间镜像被写入改写,摘要不可信,请重新核验")
                return err("核验失败:扫描期间镜像被写入改写,摘要不可信;"
                           "镜像保持可写,请重新核验", 409, code="stale",
                           expected=expected, actual=actual)
            if actual != expected:
                meta_set(db, "verify_status", "mismatch")
                meta_set(db, "verify_actual", actual)
                meta_set(db, "verify_error", "摘要与预期不符")
                meta_set(db, "verify_at", now_ts)
                log_event(db, None, "核验不符",
                          f"预期 {expected} 实际 {actual};镜像保持可写")
                return err(f"核验失败:摘要不符。预期 {expected},实际 {actual};"
                           f"镜像保持可写,请核对源端摘要或重新传完后重试", 409,
                           code="mismatch", expected=expected, actual=actual)
            meta_set(db, "sealed", "1")
            meta_set(db, "seal_sha256", actual)
            meta_set(db, "seal_expected", expected)
            meta_set(db, "seal_at", now_ts)
            meta_set(db, "seal_round", start_round)
            meta_set(db, "verify_status", "sealed")
            meta_set(db, "verify_actual", actual)
            meta_set(db, "verify_error", "")
            meta_set(db, "verify_at", now_ts)
            meta_set(db, "verify_progress", SIZE)
            log_event(db, None, "封存",
                      f"摘要 {actual} 与预期一致,镜像转为只读(第 {start_round} 轮)")
            return jsonify({"ok": True, "sealed": True, "sha256": actual,
                            "expected": expected, "round": start_round,
                            "message": f"核验通过,镜像已封存只读;SHA-256 {actual}"})


@app.get("/api/digest")
def api_digest():
    """计算当前镜像字节的 SHA-256(演练辅助;正式验收以源端摘要为准)。"""
    with MUTEX:
        db = get_db()
        rows = db.execute("SELECT val FROM file_bytes ORDER BY off").fetchall()
    h = hashlib.sha256()
    h.update(bytes(r[0] for r in rows))
    return jsonify({"ok": True, "sha256": h.hexdigest(), "bytes": len(rows)})


@app.get("/api/state")
def api_state():
    with MUTEX:
        db = get_db()
        with db:
            expire_grace(db)
        now_ts = time.time()
        locks = db.execute("SELECT * FROM locks ORDER BY token DESC LIMIT 50").fetchall()
        events = db.execute("SELECT * FROM events ORDER BY id DESC LIMIT 100").fetchall()
        data = db.execute("SELECT val FROM file_bytes ORDER BY off").fetchall()
        return jsonify({
            "ok": True,
            "now": now_ts,
            "file_size": SIZE,
            "grace_seconds": GRACE_SECONDS,
            "bytes": [r[0] for r in data],
            "seal": seal_state(db),
            "locks": [lock_dict(r, now_ts) for r in locks],
            "events": [{"ts": e["ts"], "agent": e["agent"], "action": e["action"],
                        "detail": e["detail"]} for e in events],
        })


@app.get("/")
def index():
    return PAGE


# ---------------------------------------------------------------- 页面

PAGE = r"""<!doctype html>
<html lang="zh">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>备份镜像分段写锁演练</title>
<style>
 body{font-family:system-ui,-apple-system,sans-serif;margin:16px;background:#f6f7f9;color:#222}
 h1{font-size:19px;margin:0 0 4px}
 h2{font-size:15px;margin:0 0 8px}
 .sub{color:#666;font-size:12px;margin-bottom:12px}
 .bar{display:flex;gap:10px;align-items:center;flex-wrap:wrap;margin-bottom:12px}
 button{padding:4px 10px;cursor:pointer;border:1px solid #bbb;border-radius:5px;background:#fff}
 button:hover{background:#eef}
 .panel{background:#fff;border:1px solid #ddd;border-radius:8px;padding:12px;margin-bottom:12px}
 .agents{display:flex;gap:12px;flex-wrap:wrap}
 .agent{flex:1;min-width:330px}
 .agentA{border-top:4px solid #4a7ddb}
 .agentB{border-top:4px solid #3da35d}
 .row{margin-top:8px;font-size:13px}
 input{padding:3px 6px;font-family:ui-monospace,monospace;border:1px solid #ccc;border-radius:4px}
 table.hex{font-family:ui-monospace,monospace;font-size:12px;border-collapse:collapse}
 table.hex td{padding:1px 4px;text-align:center;border:1px solid #eee;min-width:20px}
 td.off{color:#888;background:#fafafa}
 td.ascii{color:#555;border-left:2px solid #ccc;letter-spacing:1px}
 .bA{background:#cfe0ff} .bB{background:#c9efd6} .bX{background:#e2d9f3}
 .grace{background:#ffd9a0}
 table.locks{font-size:12px;border-collapse:collapse;width:100%}
 table.locks td,table.locks th{border:1px solid #ddd;padding:3px 7px;text-align:left}
 table.locks th{background:#f0f1f4}
 #log{font-size:12px;max-height:230px;overflow:auto;background:#14171c;color:#c8d6e5;
      padding:8px;border-radius:6px;white-space:pre-wrap;font-family:ui-monospace,monospace}
 #msg{font-weight:600;font-size:13px}
 .ok{color:#0a7a2f} .bad{color:#c02020}
 .legend{font-size:12px;color:#555;display:flex;gap:14px;flex-wrap:wrap;margin-top:6px}
 .chip{display:inline-block;width:11px;height:11px;border:1px solid #999;vertical-align:-1px;margin-right:4px}
 .seal-panel{border-top:4px solid #b8860b}
 .seal-badge{font-size:13px;font-weight:700;padding:3px 10px;border-radius:14px;display:inline-block}
 .seal-badge.open{background:#e7f6ec;color:#0a7a2f;border:1px solid #9fd8b2}
 .seal-badge.locked{background:#fdecec;color:#b3261e;border:1px solid #f0b4b0}
 code.digest{font-family:ui-monospace,monospace;font-size:12px;background:#f2f3f5;
   padding:2px 6px;border-radius:4px;word-break:break-all}
 .seal-line{font-size:13px;margin-top:8px;line-height:1.7}
 .seal-progress{height:8px;background:#eee;border-radius:4px;overflow:hidden;margin-top:6px;max-width:520px}
 .seal-progress > div{height:100%;background:#b8860b;width:0%}
 button:disabled{opacity:.45;cursor:not-allowed}
 .seal-ok{color:#0a7a2f;font-weight:600} .seal-bad{color:#c02020;font-weight:600}
</style>
</head>
<body>
<h1>备份镜像分段写锁演练</h1>
<div class="sub" id="meta"></div>
<div class="bar">
  <span style="font-size:13px">服务器时间 <b id="clock">-</b></span>
  <span id="sealBadge" class="seal-badge open">可写 · 未封存</span>
  <button onclick="doRestart()">模拟服务重启</button>
  <button onclick="doReset()">清空重来</button>
  <span id="msg"></span>
</div>

<div class="panel seal-panel">
  <h2>核验并封存(源端 SHA-256 验收)</h2>
  <div class="row" style="font-size:13px;color:#444">
    备份传完后,把源端给出的 SHA-256 填入下方;系统按<b>偏移顺序</b>扫描整份镜像的原始字节。
    扫描期间代理仍可提交写入;若扫描期间发生改写或中途「清空重来」,本次核验作废并提示重试,
    只有封存时刻摘要与预期一致,镜像才转为只读。
  </div>
  <div class="row">
    预期 SHA-256:
    <input id="seal-expected" size="72" placeholder="64 位十六进制,如 9f86d081…"
           style="width:min(62vw,560px)">
    <button id="sealBtn" onclick="doVerifySeal()">核验并封存</button>
    <button onclick="fillCurrentDigest()" title="演练辅助:用当前页面字节计算摘要并填入">填入当前镜像摘要</button>
  </div>
  <div class="seal-line" id="sealStatus">尚未核验。</div>
  <div class="seal-progress" id="sealProgressWrap" style="display:none"><div id="sealProgressBar"></div></div>
</div>

<div class="panel">
  <h2>文件字节(SQLite 中的实际内容)</h2>
  <div id="hex" style="overflow:auto"></div>
  <div class="legend">
    <span><span class="chip" style="background:#cfe0ff"></span>代理 A 持有</span>
    <span><span class="chip" style="background:#c9efd6"></span>代理 B 持有</span>
    <span><span class="chip" style="background:#ffd9a0"></span>重启暂留(grace)</span>
  </div>
</div>

<div class="agents" id="agents"></div>

<div class="panel">
  <h2>锁表</h2>
  <div id="locks"></div>
</div>

<div class="panel">
  <h2>事件日志</h2>
  <div id="log"></div>
</div>

<script>
const AGENTS = ["A", "B"];
let LAST_STATE = null;

function gv(id){ return document.getElementById(id).value; }
function sv(id, v){ document.getElementById(id).value = v; }
function fmtTime(ts){
  if (!ts) return "";
  return new Date(ts * 1000).toLocaleString("zh-CN", {hour12:false});
}

function showMsg(j){
  const el = document.getElementById("msg");
  if (j.ok){ el.className = "ok"; el.textContent = "✔ " + (j.message || "成功"); }
  else { el.className = "bad"; el.textContent = "✘ " + (j.error || "失败"); }
}

async function post(path, payload){
  const r = await fetch(path, {method:"POST", headers:{"Content-Type":"application/json"},
                               body: JSON.stringify(payload || {})});
  const j = await r.json();
  showMsg(j);
  refresh();
  return j;
}

async function doVerifySeal(){
  const expected = gv("seal-expected").trim().toLowerCase();
  if (!/^[0-9a-f]{64}$/.test(expected)){
    showMsg({ok:false, error:"请输入 64 位十六进制 SHA-256 摘要"});
    return;
  }
  const btn = document.getElementById("sealBtn");
  btn.disabled = true;
  btn.textContent = "核验中…";
  const j = await post("/api/verify", {expected});
  if (j && j.ok && j.sha256) sv("seal-expected", j.sha256);
}

async function fillCurrentDigest(){
  try{
    const r = await fetch("/api/digest");
    const j = await r.json();
    if (j.ok){
      sv("seal-expected", j.sha256);
      showMsg({ok:true, message:"已按当前页面镜像字节填入摘要(演练辅助,正式验收应以源端摘要为准)"});
    } else showMsg(j);
  }catch(e){ showMsg({ok:false, error:"当前摘要计算失败"}); }
}

function acquire(a){
  post("/api/acquire", {agent:a, start:Number(gv(a+"-s")), end:Number(gv(a+"-e"))})
    .then(j => { if (j.ok) { sv(a+"-wt", j.token); sv(a+"-rt", j.token); } });
}
function releaseToken(a){ post("/api/release", {agent:a, token:Number(gv(a+"-rt"))}); }
function releaseRow(agent, token){ post("/api/release", {agent, token}); }
function reclaim(a){
  post("/api/reclaim", {agent:a, old_token:Number(gv(a+"-old"))})
    .then(j => { if (j.ok) { sv(a+"-wt", j.token); sv(a+"-rt", j.token); } });
}
function reclaimRow(agent, token){
  post("/api/reclaim", {agent, old_token:token});
}
function writeBytes(a){
  post("/api/write", {agent:a, token:Number(gv(a+"-wt")),
                      offset:Number(gv(a+"-wo")), data:gv(a+"-wd")});
}
function fill(a){
  const off = Number(gv(a+"-wo")) || 0;
  const text = a + " was here @" + off + " ";
  sv(a+"-wd", Array.from(text).map(c => c.charCodeAt(0).toString(16).padStart(2,"0")).join(" "));
}
function doRestart(){ post("/api/restart", {}); }
function doReset(){
  if (confirm("清空文件字节与锁表，并开启新的可写轮次？\n" +
              "若镜像已封存，封存只读状态也会解除；在途核验将全部作废。"))
    post("/api/reset", {});
}

function agentPanel(a){
  const dfltS = a === "A" ? 0 : 64, dfltE = a === "A" ? 64 : 128;
  return `<div class="panel agent agent${a}">
    <h2>代理 ${a}</h2>
    <div class="row">领锁 [start, end):
      <input id="${a}-s" size="4" value="${dfltS}"> –
      <input id="${a}-e" size="4" value="${dfltE}">
      <button class="mut" onclick="acquire('${a}')">领锁</button></div>
    <div class="row">换领(重启暂留期内): 旧锁号
      <input id="${a}-old" size="6">
      <button class="mut" onclick="reclaim('${a}')">换领</button></div>
    <div class="row">写入: 锁号 <input id="${a}-wt" size="6">
      偏移 <input id="${a}-wo" size="4" value="${dfltS}">
      数据(hex) <input id="${a}-wd" size="26" placeholder="如 48 65 6c 6c 6f">
      <button class="mut" onclick="writeBytes('${a}')">提交写入</button>
      <button onclick="fill('${a}')">填入示例</button></div>
    <div class="row">释放: 锁号 <input id="${a}-rt" size="6">
      <button onclick="releaseToken('${a}')">释放</button></div>
  </div>`;
}

function renderHex(st){
  const size = st.file_size, cov = new Array(size).fill("");
  for (const l of st.locks){
    if (l.state !== "active" && l.state !== "grace") continue;
    const cls = l.state === "grace" ? "grace"
              : (l.agent === "A" ? "bA" : l.agent === "B" ? "bB" : "bX");
    for (let i = l.start; i < l.end && i < size; i++) cov[i] = cls;
  }
  let html = '<table class="hex">';
  for (let row = 0; row < size; row += 16){
    html += `<tr><td class="off">${row.toString(16).padStart(4,"0")}</td>`;
    let ascii = "";
    for (let i = row; i < row + 16 && i < size; i++){
      const v = st.bytes[i];
      html += `<td class="${cov[i]}" title="偏移 ${i} (0x${i.toString(16)})">${v.toString(16).padStart(2,"0")}</td>`;
      ascii += (v >= 32 && v < 127) ? String.fromCharCode(v) : "·";
    }
    html += `<td class="ascii">${ascii}</td></tr>`;
  }
  document.getElementById("hex").innerHTML = html + "</table>";
}

function renderLocks(st){
  if (!st.locks.length){
    document.getElementById("locks").innerHTML = "<i style='color:#888'>暂无锁记录</i>";
    return;
  }
  let html = `<table class="locks"><tr>
    <th>锁号</th><th>代理</th><th>区间 [start, end)</th><th>状态</th>
    <th>暂留剩余</th><th>换领自</th><th>操作</th></tr>`;
  for (const l of st.locks){
    const remain = l.state === "grace" ? (l.grace_remaining ?? 0).toFixed(0) + " s" : "";
    let ops = "";
    if (l.state === "active" || l.state === "grace")
      ops += `<button onclick="releaseRow('${l.agent}', ${l.token})">释放</button> `;
    if (l.state === "grace")
      ops += `<button class="mut" onclick="reclaimRow('${l.agent}', ${l.token})">换领</button>`;
    html += `<tr><td>${l.token}</td><td>${l.agent}</td>
      <td>[${l.start}, ${l.end})</td><td>${l.state}</td><td>${remain}</td>
      <td>${l.reclaim_of ?? ""}</td><td>${ops}</td></tr>`;
  }
  document.getElementById("locks").innerHTML = html + "</table>";
}

function renderLog(st){
  const lines = st.events.map(e => {
    const t = new Date(e.ts * 1000).toLocaleTimeString("zh-CN", {hour12:false});
    return `${t} [${e.agent ?? "系统"}] ${e.action} — ${e.detail}`;
  });
  document.getElementById("log").textContent = lines.join("\n") || "(空)";
}

function renderSeal(st){
  const s = st.seal || {};
  LAST_STATE = st;
  const badge = document.getElementById("sealBadge");
  const btn = document.getElementById("sealBtn");
  const inp = document.getElementById("seal-expected");
  const statusEl = document.getElementById("sealStatus");
  const wrap = document.getElementById("sealProgressWrap");
  const bar = document.getElementById("sealProgressBar");

  if (s.sealed){
    badge.className = "seal-badge locked";
    badge.textContent = `🔒 已封存 · 只读(第 ${s.seal_round ?? s.round} 轮)`;
    btn.disabled = true;
    btn.textContent = "已封存";
    inp.disabled = true;
    wrap.style.display = "none";
    statusEl.innerHTML =
      `<span class="seal-ok">✔ 核验通过,镜像已转为只读,封存于 ${fmtTime(s.seal_at)}</span><br>` +
      `封存后的 SHA-256:<br><code class="digest">${s.seal_sha256}</code><br>` +
      `源端预期:<code class="digest">${s.seal_expected}</code>`;
  } else {
    badge.className = "seal-badge open";
    badge.textContent = `可写 · 未封存(第 ${s.round} 轮)`;
    inp.disabled = false;
    const vs = s.verify_status || "idle";
    if (vs === "scanning"){
      btn.disabled = true;
      btn.textContent = "核验中…";
      wrap.style.display = "block";
      const pct = st.file_size ? Math.min(100, 100 * (s.verify_progress || 0) / st.file_size) : 0;
      bar.style.width = pct.toFixed(1) + "%";
      statusEl.innerHTML =
        `正在按偏移顺序扫描整份镜像并计算 SHA-256(已读 ${s.verify_progress || 0}/${st.file_size} 字节)…` +
        `<br><span style="color:#666">扫描期间代理仍可提交写入;若发生改写或清空,本次核验将作废。</span>`;
    } else {
      btn.disabled = false;
      btn.textContent = (vs === "mismatch" || vs === "stale") ? "重新核验" : "核验并封存";
      wrap.style.display = "none";
      if (vs === "mismatch"){
        statusEl.innerHTML =
          `<span class="seal-bad">✘ 摘要不符,镜像保持可写。</span><br>` +
          `原因:SHA-256 与源端预期不一致。<br>` +
          `预期:<code class="digest">${s.verify_expected}</code><br>` +
          `实际:<code class="digest">${s.verify_actual}</code><br>` +
          `请核对源端摘要或重新传完后,点击「重新核验」。`;
      } else if (vs === "stale"){
        statusEl.innerHTML =
          `<span class="seal-bad">✘ 本次核验作废,镜像保持可写。</span><br>` +
          `原因:${s.verify_error || "扫描期间镜像发生变化(写入或清空重来)"}。` +
          (s.verify_actual ? `本次扫描算得:<code class="digest">${s.verify_actual}</code><br>` : "") +
          `请确认镜像已稳定后点击「重新核验」。`;
      } else {
        statusEl.textContent = "尚未核验。填入源端给出的 SHA-256 后点击「核验并封存」。";
      }
    }
  }
  // 封存后禁用所有会改变锁/字节的入口(服务端同样强制拒绝)
  document.querySelectorAll("button.mut").forEach(b => { b.disabled = !!s.sealed; });
}

async function refresh(){
  try{
    const r = await fetch("/api/state");
    const st = await r.json();
    document.getElementById("meta").textContent =
      `镜像 ${st.file_size} 字节 · 重启暂留 ${st.grace_seconds}s · 区间左闭右开 [start, end)`;
    document.getElementById("clock").textContent =
      new Date(st.now * 1000).toLocaleTimeString("zh-CN", {hour12:false});
    renderHex(st); renderLocks(st); renderLog(st); renderSeal(st);
  }catch(e){ /* 服务重启中,下一轮再试 */ }
}

document.getElementById("agents").innerHTML = AGENTS.map(agentPanel).join("");
refresh();
setInterval(refresh, 1000);
</script>
</body>
</html>
"""

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, threaded=True)
