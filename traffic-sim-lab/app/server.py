"""多机交通仿真实验——暂停 / 接跑管理后端。

仅依赖 Python 标准库，本地运行：

    python3 -I server.py --db /tmp/lab.db --port 8000

设计要点
========
* 工作进程与检查点文件均由客户端用短字符串模拟，服务端不运行任何仿真程序。
* 所有写操作必须带请求号 ``request_id``：同一请求号重放成功操作返回原回执；
  复用请求号但改变请求内容一律拒绝（409）。
* 每次运行（run）是实验的一次实际推进，运行之间通过 predecessor 链接，
  暂停结果（pause_result / pause_messages）冻结后不可被迟到回报污染。
* SQLite 单写者 + 显式事务保证并发一致性；WAL 模式保证重启后状态完整。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sqlite3
import threading
import time
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

# ---------------------------------------------------------------------------
# 数据库结构
# ---------------------------------------------------------------------------

SCHEMA = r"""
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS machines (
    name       TEXT PRIMARY KEY,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS experiments (
    id          TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    created_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS partitions (
    id            TEXT PRIMARY KEY,
    experiment_id TEXT NOT NULL REFERENCES experiments(id),
    name          TEXT NOT NULL,
    initial_state TEXT NOT NULL,
    UNIQUE(experiment_id, name)
);

CREATE TABLE IF NOT EXISTS channels (
    id            TEXT PRIMARY KEY,
    experiment_id TEXT NOT NULL REFERENCES experiments(id),
    sender        TEXT NOT NULL,
    receiver      TEXT NOT NULL,
    seq           INTEGER NOT NULL,
    UNIQUE(experiment_id, sender, receiver)
);

CREATE TABLE IF NOT EXISTS runs (
    id             TEXT PRIMARY KEY,
    experiment_id  TEXT NOT NULL REFERENCES experiments(id),
    status         TEXT NOT NULL CHECK(status IN ('active','paused','closed')),
    predecessor    TEXT REFERENCES runs(id),
    created_at     TEXT NOT NULL,
    paused_at      TEXT
);
CREATE INDEX IF NOT EXISTS idx_runs_exp ON runs(experiment_id);

CREATE TABLE IF NOT EXISTS grants (
    id           TEXT PRIMARY KEY,
    run_id       TEXT NOT NULL REFERENCES runs(id),
    partition_id TEXT NOT NULL REFERENCES partitions(id),
    machine_name TEXT NOT NULL REFERENCES machines(name),
    process_token TEXT NOT NULL UNIQUE,
    exited       INTEGER NOT NULL DEFAULT 0,
    exit_at      TEXT,
    UNIQUE(run_id, partition_id)
);
CREATE INDEX IF NOT EXISTS idx_grants_machine ON grants(machine_name);

-- 消息登记在实验级别，编号全库唯一，编号顺序即同一通道的发送顺序。
CREATE TABLE IF NOT EXISTS messages (
    id            TEXT PRIMARY KEY,
    experiment_id TEXT NOT NULL REFERENCES experiments(id),
    channel_id    TEXT NOT NULL REFERENCES channels(id),
    sender        TEXT NOT NULL,
    receiver      TEXT NOT NULL,
    content       TEXT NOT NULL,
    channel_seq   INTEGER NOT NULL,
    sent_run      TEXT NOT NULL REFERENCES runs(id),
    created_at    TEXT NOT NULL,
    UNIQUE(channel_id, channel_seq)
);
CREATE INDEX IF NOT EXISTS idx_messages_exp ON messages(experiment_id);

-- 分区进度：每个分区一条单调递增序列，交替记录受理的发送与应用。
CREATE TABLE IF NOT EXISTS progress_events (
    id                TEXT PRIMARY KEY,
    run_id            TEXT NOT NULL REFERENCES runs(id),
    partition_id      TEXT NOT NULL REFERENCES partitions(id),
    seq               INTEGER NOT NULL,
    kind              TEXT NOT NULL CHECK(kind IN ('send','apply')),
    message_id        TEXT NOT NULL REFERENCES messages(id),
    created_at        TEXT NOT NULL,
    UNIQUE(run_id, partition_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_progress_lookup
    ON progress_events(run_id, partition_id, message_id);

CREATE TABLE IF NOT EXISTS checkpoints (
    id           TEXT PRIMARY KEY,
    run_id       TEXT NOT NULL REFERENCES runs(id),
    partition_id TEXT NOT NULL REFERENCES partitions(id),
    seq          INTEGER NOT NULL,
    state_label  TEXT NOT NULL,
    created_at   TEXT NOT NULL,
    UNIQUE(run_id, partition_id, seq)
);

CREATE TABLE IF NOT EXISTS pause_results (
    run_id       TEXT NOT NULL REFERENCES runs(id),
    partition_id TEXT NOT NULL REFERENCES partitions(id),
    cutoff_seq   INTEGER NOT NULL,
    state_label  TEXT NOT NULL,
    PRIMARY KEY (run_id, partition_id)
);

-- 暂停瞬间对运行可见的每一条消息的处置：
--   included       = 应用已包含在恢复状态中（不再投递，也不重投）
--   redeliver      = 发送保留、应用舍弃，必须补投（曾应用过也要重投）
--   discarded      = 发送舍弃，永远不能再交给任何进程
CREATE TABLE IF NOT EXISTS pause_messages (
    run_id     TEXT NOT NULL REFERENCES runs(id),
    message_id TEXT NOT NULL REFERENCES messages(id),
    status     TEXT NOT NULL CHECK(status IN ('included','redeliver','discarded')),
    PRIMARY KEY (run_id, message_id)
);

-- 接跑运行的消息视图：继承自上一运行暂停快照的消息。
CREATE TABLE IF NOT EXISTS run_message_view (
    run_id     TEXT NOT NULL REFERENCES runs(id),
    message_id TEXT NOT NULL REFERENCES messages(id),
    status     TEXT NOT NULL CHECK(status IN ('included','redeliver')),
    PRIMARY KEY (run_id, message_id)
);

-- 投递（领取）记录：按运行+消息记录，仅领取不代表应用。
CREATE TABLE IF NOT EXISTS deliveries (
    run_id     TEXT NOT NULL REFERENCES runs(id),
    message_id TEXT NOT NULL REFERENCES messages(id),
    delivered_at TEXT NOT NULL,
    PRIMARY KEY (run_id, message_id)
);

-- 请求号幂等表：method+path+body 指纹相同才返回原回执。
CREATE TABLE IF NOT EXISTS idempotency (
    request_id   TEXT PRIMARY KEY,
    method       TEXT NOT NULL,
    path         TEXT NOT NULL,
    body_hash    TEXT NOT NULL,
    response     TEXT NOT NULL,
    created_at   TEXT NOT NULL
);
"""


# ---------------------------------------------------------------------------
# 工具与错误
# ---------------------------------------------------------------------------

class ApiError(Exception):
    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:16]}"


def require_str(body: dict, key: str) -> str:
    value = body.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ApiError(400, "bad_request", f"字段 {key} 必须是非空字符串")
    return value


def body_hash(body_bytes: bytes) -> str:
    return hashlib.sha256(body_bytes).hexdigest()


# ---------------------------------------------------------------------------
# 数据库连接（每请求一个连接）
# ---------------------------------------------------------------------------

_db_path: str = ""
_init_lock = threading.Lock()


def configure(db_path: str) -> None:
    global _db_path
    _db_path = db_path
    with _init_lock:
        conn = connect()
        try:
            conn.executescript(SCHEMA)
        finally:
            conn.close()


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(_db_path, timeout=30, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def next_seq(conn: sqlite3.Connection, run_id: str, partition_id: str) -> int:
    row = conn.execute(
        "SELECT COALESCE(MAX(seq), 0) AS m FROM progress_events "
        "WHERE run_id=? AND partition_id=?",
        (run_id, partition_id),
    ).fetchone()
    return row["m"] + 1


def next_channel_seq(conn: sqlite3.Connection, channel_id: str) -> int:
    row = conn.execute(
        "SELECT COALESCE(MAX(channel_seq), 0) AS m FROM messages "
        "WHERE channel_id=?",
        (channel_id,),
    ).fetchone()
    return row["m"] + 1


def get_partition(conn: sqlite3.Connection, experiment_id: str, name: str) -> sqlite3.Row:
    row = conn.execute(
        "SELECT * FROM partitions WHERE experiment_id=? AND name=?",
        (experiment_id, name),
    ).fetchone()
    if row is None:
        raise ApiError(404, "not_found", f"分区 {name} 不存在")
    return row


def get_experiment(conn: sqlite3.Connection, experiment_id: str) -> sqlite3.Row:
    row = conn.execute(
        "SELECT * FROM experiments WHERE id=?", (experiment_id,)
    ).fetchone()
    if row is None:
        raise ApiError(404, "not_found", "实验不存在")
    return row


def get_run(conn: sqlite3.Connection, run_id: str) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
    if row is None:
        raise ApiError(404, "not_found", "运行不存在")
    return row


def latest_run(conn: sqlite3.Connection, experiment_id: str):
    return conn.execute(
        "SELECT * FROM runs WHERE experiment_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1",
        (experiment_id,),
    ).fetchone()


def authenticate(conn: sqlite3.Connection, headers) -> sqlite3.Row:
    token = headers.get("X-Process-Token")
    if not token:
        raise ApiError(401, "unauthorized", "缺少 X-Process-Token")
    grant = conn.execute(
        "SELECT g.*, r.experiment_id, r.status AS run_status "
        "FROM grants g JOIN runs r ON r.id=g.run_id WHERE g.process_token=?",
        (token,),
    ).fetchone()
    if grant is None:
        raise ApiError(401, "unauthorized", "进程身份无效")
    return grant


def assert_active_run(conn: sqlite3.Connection, run_id: str) -> sqlite3.Row:
    run = get_run(conn, run_id)
    if run["status"] != "active":
        raise ApiError(409, "run_not_active", f"运行当前状态为 {run['status']}，不再接受进度回报")
    return run


# ---------------------------------------------------------------------------
# 暂停算法
# ---------------------------------------------------------------------------

def compute_pause(conn: sqlite3.Connection, run: sqlite3.Row) -> dict:
    """冻结一次运行，计算逐分区尽可能靠后的合法检查点组合。

    合法性条件：组合内保留了某消息的应用，就必须保留同一消息的发送。
    每个分区的保留边界只能落在检查点（含 0 进度）上。
    反复从各分区最靠后的检查点向下收缩，直到不存在违例，
    得到的组合在所有分区上同时不劣于任何其他合法组合（唯一最优点）。
    """
    run_id = run["id"]
    partitions = conn.execute(
        "SELECT * FROM partitions WHERE experiment_id=?", (run["experiment_id"],)
    ).fetchall()

    # 各分区候选切点（检查点序列 + 0），从大到小。
    candidate: dict[str, list[int]] = {}
    chosen: dict[str, int] = {}
    for p in partitions:
        seqs = [
            r["seq"]
            for r in conn.execute(
                "SELECT seq FROM checkpoints WHERE run_id=? AND partition_id=? ORDER BY seq",
                (run_id, p["id"]),
            ).fetchall()
        ]
        cuts = sorted(set([0, *seqs]), reverse=True)
        candidate[p["id"]] = cuts
        chosen[p["id"]] = cuts[0]

    events = {
        p["id"]: [
            e for e in conn.execute(
                "SELECT kind, message_id FROM progress_events "
                "WHERE run_id=? AND partition_id=? ORDER BY seq",
                (run_id, p["id"]),
            ).fetchall()
        ]
        for p in partitions
    }

    def retained(pid: str, cutoff: int):
        # 进度事件按受理顺序编号 1..n，切点 seq 保留前 seq 条。
        return events[pid][:cutoff]

    # 继承自上一运行的待补投消息：其发送已在上次暂停中永久保留，
    # 本运行虽无 send 事件，约束判断时同样视为“发送已保留”。
    inherited_redeliver = {
        r["message_id"]
        for r in conn.execute(
            "SELECT message_id FROM run_message_view WHERE run_id=? AND status='redeliver'",
            (run_id,),
        ).fetchall()
    }

    # 迭代收缩：任一被保留的应用，其消息的发送事件也必须被保留。
    changed = True
    while changed:
        changed = False
        retained_sends: set[str] = set(inherited_redeliver)
        retained_applies: set[str] = set()
        for p in partitions:
            for e in retained(p["id"], chosen[p["id"]]):
                if e["kind"] == "send":
                    retained_sends.add(e["message_id"])
                else:
                    retained_applies.add(e["message_id"])
        bad = retained_applies - retained_sends
        if not bad:
            break
        for p in partitions:
            kept = retained(p["id"], chosen[p["id"]])
            if any(e["kind"] == "apply" and e["message_id"] in bad for e in kept):
                # 降到不含违例应用的最靠后候选切点。
                new_cut = 0
                for cut in candidate[p["id"]]:
                    if not any(
                        e["kind"] == "apply" and e["message_id"] in bad
                        for e in retained(p["id"], cut)
                    ):
                        new_cut = cut
                        break
                if new_cut != chosen[p["id"]]:
                    chosen[p["id"]] = new_cut
                    changed = True

    # 确定每个分区恢复状态标签。
    result_rows = []
    for p in partitions:
        cutoff = chosen[p["id"]]
        if cutoff == 0:
            state_label = p["initial_state"]
        else:
            cp = conn.execute(
                "SELECT state_label FROM checkpoints "
                "WHERE run_id=? AND partition_id=? AND seq=?",
                (run_id, p["id"], cutoff),
            ).fetchone()
            state_label = cp["state_label"] if cp else p["initial_state"]
        result_rows.append(
            dict(partition=p["name"], partition_id=p["id"],
                 cutoff_seq=cutoff, state_label=state_label)
        )

    # 消息处置分类。
    retained_send_ids = set(inherited_redeliver)
    retained_apply_ids = set()
    for p in partitions:
        for e in retained(p["id"], chosen[p["id"]]):
            if e["kind"] == "send":
                retained_send_ids.add(e["message_id"])
            else:
                retained_apply_ids.add(e["message_id"])

    # 本运行可见消息 = 继承视图 + 本运行登记的发送。
    visible = {
        r["message_id"]: r["status"]
        for r in conn.execute(
            "SELECT message_id, status FROM run_message_view WHERE run_id=?", (run_id,)
        ).fetchall()
    }
    for r in conn.execute(
        "SELECT id FROM messages WHERE sent_run=?", (run_id,)
    ).fetchall():
        visible.setdefault(r["id"], "new")

    message_rows = []
    for mid, inherited_status in visible.items():
        msg = conn.execute("SELECT * FROM messages WHERE id=?", (mid,)).fetchone()
        if mid in retained_apply_ids or inherited_status == "included":
            status = "included"
        elif mid in retained_send_ids or inherited_status == "redeliver":
            # 继承的待补投消息永远保留；本运行发送且发送被保留同样补投。
            status = "redeliver"
        else:
            status = "discarded"
        message_rows.append(dict(
            message_id=mid, status=status,
            channel_id=msg["channel_id"], channel_seq=msg["channel_seq"],
            sender=msg["sender"], receiver=msg["receiver"],
        ))

    return dict(partitions=result_rows, messages=message_rows)


# ------------------------------------------------------------------
# HTTP 处理器
# ---------------------------------------------------------------------------

class Handler(BaseHTTPRequestHandler):
    server_version = "TrafficSimLab/1.0"

    # ---- 基础收发 ----
    def _send_json(self, status: int, payload) -> None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _error(self, err: ApiError) -> None:
        self._send_json(err.status, {"error": err.code, "message": err.message})

    def log_message(self, fmt, *args):  # 静默默认访问日志
        return

    def do_GET(self):
        try:
            path = urlparse(self.path).path
            conn = connect()
            try:
                self._route_get(conn, path)
            finally:
                conn.close()
        except ApiError as e:
            self._error(e)
        except Exception as e:  # noqa: BLE001
            self._error(ApiError(500, "internal_error", str(e)))

    def do_POST(self):
        body_bytes = b""
        try:
            length = int(self.headers.get("Content-Length") or 0)
            body_bytes = self.rfile.read(length) if length else b""
            body = json.loads(body_bytes.decode("utf-8")) if body_bytes else {}
            if not isinstance(body, dict):
                raise ApiError(400, "bad_request", "请求体必须是 JSON 对象")
            request_id = body.get("request_id")
            if not isinstance(request_id, str) or not request_id.strip():
                raise ApiError(400, "bad_request", "写操作必须带 request_id")

            path = urlparse(self.path).path
            conn = connect()
            try:
                # 幂等检查。
                existing = conn.execute(
                    "SELECT * FROM idempotency WHERE request_id=?", (request_id,)
                ).fetchone()
                if existing is not None:
                    if existing["body_hash"] != body_hash(body_bytes) or \
                            existing["method"] != self.command or existing["path"] != path:
                        raise ApiError(
                            409, "request_id_conflict",
                            "请求号已被使用但请求内容不一致",
                        )
                    payload = json.loads(existing["response"])
                    self._send_json(payload.get("_status", 200), payload.get("_body", payload))
                    return

                status, response = None, None
                conn.execute("BEGIN IMMEDIATE")
                try:
                    status, response = self._route_post(conn, path, body)
                    conn.execute(
                        "INSERT INTO idempotency "
                        "(request_id, method, path, body_hash, response, created_at) "
                        "VALUES (?,?,?,?,?,?)",
                        (request_id, self.command, path, body_hash(body_bytes),
                         json.dumps({"_status": status, "_body": response},
                                    ensure_ascii=False),
                         now_iso()),
                    )
                    conn.execute("COMMIT")
                except Exception:
                    conn.execute("ROLLBACK")
                    raise
                self._send_json(status, response)
            finally:
                conn.close()
        except ApiError as e:
            self._error(e)
        except json.JSONDecodeError:
            self._error(ApiError(400, "bad_request", "请求体不是合法 JSON"))
        except Exception as e:  # noqa: BLE001
            self._error(ApiError(500, "internal_error", str(e)))

    # ---- GET 路由 ----
    def _route_get(self, conn: sqlite3.Connection, path: str) -> None:
        if path == "/machines":
            return self.list_machines(conn)
        if path == "/experiments":
            return self.list_experiments(conn)

        m = re.fullmatch(r"/experiments/([^/]+)", path)
        if m:
            return self.get_experiment(conn, m.group(1))
        m = re.fullmatch(r"/experiments/([^/]+)/runs", path)
        if m:
            return self.list_runs(conn, m.group(1))
        m = re.fullmatch(r"/experiments/([^/]+)/runs/([^/]+)", path)
        if m:
            return self.get_run(conn, m.group(1), m.group(2))
        m = re.fullmatch(r"/experiments/([^/]+)/runs/([^/]+)/pause", path)
        if m:
            return self.get_pause(conn, m.group(1), m.group(2))
        m = re.fullmatch(r"/process/shutdown", path)
        if m:
            return self.get_shutdown(conn)
        m = re.fullmatch(r"/process/inbox", path)
        if m:
            return self.get_inbox(conn)
        raise ApiError(404, "not_found", "未知路径")

    # ---- POST 路由 ----
    def _route_post(self, conn: sqlite3.Connection, path: str, body: dict):
        routes = [
            (r"^/machines$", self.create_machine),
            (r"^/experiments$", self.create_experiment),
            (r"^/experiments/([^/]+)/runs$", self.create_run),
            (r"^/experiments/([^/]+)/runs/([^/]+)/pause$", self.pause_run),
            (r"^/process/messages$", self.send_message),
            (r"^/process/apply$", self.apply_message),
            (r"^/process/checkpoints$", self.register_checkpoint),
            (r"^/process/shutdown/ack$", self.ack_exit),
        ]
        for pattern, handler in routes:
            m = re.fullmatch(pattern, path)
            if m:
                return handler(conn, body, *m.groups())
        raise ApiError(404, "not_found", "未知路径")

    # ------------------------------------------------------------------
    # 机器与实验登记
    # ------------------------------------------------------------------
    def create_machine(self, conn, body):
        name = require_str(body, "name")
        if conn.execute("SELECT 1 FROM machines WHERE name=?", (name,)).fetchone():
            raise ApiError(409, "machine_exists", f"机器 {name} 已登记")
        conn.execute(
            "INSERT INTO machines(name, created_at) VALUES (?,?)", (name, now_iso())
        )
        return 201, {"machine": name}

    def list_machines(self, conn):
        rows = conn.execute("SELECT name FROM machines ORDER BY name").fetchall()
        out = []
        for r in rows:
            name = r["name"]
            active = conn.execute(
                "SELECT g.id, g.run_id, g.partition_id, g.exited, r.status AS run_status "
                "FROM grants g JOIN runs r ON r.id=g.run_id "
                "WHERE g.machine_name=? ORDER BY g.rowid DESC LIMIT 1",
                (name,),
            ).fetchone()
            if active is None or active["exited"]:
                status = "idle"
            elif active["run_status"] == "paused":
                status = "pending_exit"
            else:
                status = "occupied"
            entry = {"name": name, "status": status}
            if active is not None and not active["exited"]:
                entry.update(run_id=active["run_id"],
                             partition_id=active["partition_id"])
            out.append(entry)
        return self._send_json(200, {"machines": out})

    def create_experiment(self, conn, body):
        name = require_str(body, "name")
        partitions = body.get("partitions")
        channels = body.get("channels", [])
        if not isinstance(partitions, list) or not partitions:
            raise ApiError(400, "bad_request", "partitions 必须是非空数组")

        exp_id = new_id("exp")
        conn.execute(
            "INSERT INTO experiments(id, name, created_at) VALUES (?,?,?)",
            (exp_id, name, now_iso()),
        )
        partition_ids = {}
        for item in partitions:
            if not isinstance(item, dict):
                raise ApiError(400, "bad_request", "partitions 元素必须是对象")
            pname = require_str(item, "name")
            state = require_str(item, "initial_state")
            if pname in partition_ids:
                raise ApiError(409, "duplicate_partition", f"分区名重复: {pname}")
            pid = new_id("pt")
            conn.execute(
                "INSERT INTO partitions(id, experiment_id, name, initial_state) "
                "VALUES (?,?,?,?)",
                (pid, exp_id, pname, state),
            )
            partition_ids[pname] = pid

        if not isinstance(channels, list):
            raise ApiError(400, "bad_request", "channels 必须是数组")
        chan_rows = []
        for idx, item in enumerate(channels, start=1):
            if not isinstance(item, dict):
                raise ApiError(400, "bad_request", "channels 元素必须是对象")
            sender = require_str(item, "sender")
            receiver = require_str(item, "receiver")
            if sender not in partition_ids or receiver not in partition_ids:
                raise ApiError(400, "unknown_partition", "通道端点必须是已登记分区")
            if sender == receiver:
                raise ApiError(400, "bad_request", "通道必须是分区间单向通道")
            cid = new_id("ch")
            conn.execute(
                "INSERT INTO channels(id, experiment_id, sender, receiver, seq) "
                "VALUES (?,?,?,?,?)",
                (cid, exp_id, sender, receiver, idx),
            )
            chan_rows.append({"channel_id": cid, "sender": sender,
                              "receiver": receiver, "seq": idx})

        return 201, {
            "experiment_id": exp_id,
            "partitions": [
                {"partition_id": pid, "name": pname}
                for pname, pid in sorted(partition_ids.items())
            ],
            "channels": chan_rows,
        }

    def list_experiments(self, conn):
        rows = conn.execute("SELECT * FROM experiments ORDER BY created_at").fetchall()
        return self._send_json(200, {
            "experiments": [dict(id=r["id"], name=r["name"]) for r in rows]
        })

    def get_experiment(self, conn, experiment_id):
        exp = get_experiment(conn, experiment_id)
        parts = conn.execute(
            "SELECT id, name, initial_state FROM partitions "
            "WHERE experiment_id=? ORDER BY name", (experiment_id,)
        ).fetchall()
        chans = conn.execute(
            "SELECT id, sender, receiver, seq FROM channels "
            "WHERE experiment_id=? ORDER BY seq", (experiment_id,)
        ).fetchall()
        return self._send_json(200, {
            "id": exp["id"], "name": exp["name"],
            "partitions": [dict(r) for r in parts],
            "channels": [dict(r) for r in chans],
        })

    def list_runs(self, conn, experiment_id):
        get_experiment(conn, experiment_id)
        rows = conn.execute(
            "SELECT * FROM runs WHERE experiment_id=? ORDER BY created_at",
            (experiment_id,),
        ).fetchall()
        return self._send_json(200, {"runs": [dict(r) for r in rows]})

    # ------------------------------------------------------------------
    # 启动 / 接跑
    # ------------------------------------------------------------------
    def create_run(self, conn, body, experiment_id):
        exp = get_experiment(conn, experiment_id)
        assignments = body.get("assignments")
        if not isinstance(assignments, dict) or not assignments:
            raise ApiError(400, "bad_request", "assignments 必须是 {分区名: 机器名} 对象")

        partitions = conn.execute(
            "SELECT * FROM partitions WHERE experiment_id=?", (experiment_id,)
        ).fetchall()
        pnames = [p["name"] for p in partitions]
        if set(assignments.keys()) != set(pnames):
            raise ApiError(400, "assignment_mismatch",
                           f"必须恰好为全部分区 {sorted(pnames)} 指定机器")
        machines = list(assignments.values())
        if len(set(machines)) != len(machines):
            raise ApiError(409, "machine_reused", "同一运行内每台机器只能分配给一个分区")

        predecessor = latest_run(conn, experiment_id)
        if predecessor is None:
            mode = "start"
        elif predecessor["status"] == "paused":
            mode = "resume"
        else:
            raise ApiError(409, "experiment_busy",
                           f"实验已有状态为 {predecessor['status']} 的运行，无法启动新运行")

        # 整组机位一起授予：任一不可用就整体不开始。
        for mname in machines:
            if not conn.execute("SELECT 1 FROM machines WHERE name=?", (mname,)).fetchone():
                raise ApiError(404, "machine_not_found", f"机器 {mname} 未登记")
            held = conn.execute(
                "SELECT 1 FROM grants g JOIN runs r ON r.id=g.run_id "
                "WHERE g.machine_name=? AND g.exited=0",
                (mname,),
            ).fetchone()
            if held:
                raise ApiError(409, "machine_unavailable", f"机器 {mname} 仍被占用")

        run_id = new_id("run")
        conn.execute(
            "INSERT INTO runs(id, experiment_id, status, predecessor, created_at) "
            "VALUES (?,?,?,?,?)",
            (run_id, experiment_id, "active",
             predecessor["id"] if predecessor else None, now_iso()),
        )

        grants = []
        for p in partitions:
            mname = assignments[p["name"]]
            token = uuid.uuid4().hex
            conn.execute(
                "INSERT INTO grants(id, run_id, partition_id, machine_name, process_token) "
                "VALUES (?,?,?,?,?)",
                (new_id("gr"), run_id, p["id"], mname, token),
            )
            # 0 进度检查点：启动/接跑所用状态即本次运行进度为零的检查点。
            state = p["initial_state"]
            if mode == "resume":
                pr = conn.execute(
                    "SELECT state_label FROM pause_results "
                    "WHERE run_id=? AND partition_id=?",
                    (predecessor["id"], p["id"]),
                ).fetchone()
                state = pr["state_label"]
            conn.execute(
                "INSERT INTO checkpoints(id, run_id, partition_id, seq, state_label, created_at) "
                "VALUES (?,?,?,?,?,?)",
                (new_id("cp"), run_id, p["id"], 0, state, now_iso()),
            )
            grants.append({"partition": p["name"], "machine": mname,
                           "process_token": token, "state_label": state})

        if mode == "resume":
            # 继承上一运行的暂停消息视图：舍弃的消息不再进入新运行。
            for r in conn.execute(
                "SELECT message_id, status FROM pause_messages WHERE run_id=?",
                (predecessor["id"],),
            ).fetchall():
                if r["status"] in ("included", "redeliver"):
                    conn.execute(
                        "INSERT INTO run_message_view(run_id, message_id, status) "
                        "VALUES (?,?,?)",
                        (run_id, r["message_id"], r["status"]),
                    )

        return 201, {"run_id": run_id, "mode": mode,
                     "predecessor": predecessor["id"] if predecessor else None,
                     "grants": grants}

    def get_run(self, conn, experiment_id, run_id):
        get_experiment(conn, experiment_id)
        run = get_run(conn, run_id)
        if run["experiment_id"] != experiment_id:
            raise ApiError(404, "not_found", "运行不属于该实验")
        grants = conn.execute(
            "SELECT g.partition_id, p.name AS partition, g.machine_name, g.exited "
            "FROM grants g JOIN partitions p ON p.id=g.partition_id "
            "WHERE g.run_id=? ORDER BY p.name", (run_id,)
        ).fetchall()
        return self._send_json(200, {
            "run": dict(run),
            "grants": [dict(r) for r in grants],
        })

    # ------------------------------------------------------------------
    # 进程回报：发送 / 应用 / 检查点
    # ------------------------------------------------------------------
    def send_message(self, conn, body):
        grant = authenticate(conn, self.headers)
        run = assert_active_run(conn, grant["run_id"])
        channel_id = require_str(body, "channel_id")
        content = body.get("content")
        if not isinstance(content, str):
            raise ApiError(400, "bad_request", "content 必须是字符串")

        chan = conn.execute(
            "SELECT * FROM channels WHERE id=? AND experiment_id=?",
            (channel_id, run["experiment_id"]),
        ).fetchone()
        if chan is None:
            raise ApiError(404, "channel_not_found", "通道不存在或不属于本实验")
        if chan["sender"] != conn.execute(
            "SELECT name FROM partitions WHERE id=?", (grant["partition_id"],)
        ).fetchone()["name"]:
            raise ApiError(403, "forbidden", "进程只能以所属分区身份发送")

        msg_id = new_id("msg")
        seq = next_channel_seq(conn, channel_id)
        conn.execute(
            "INSERT INTO messages(id, experiment_id, channel_id, sender, receiver, "
            "content, channel_seq, sent_run, created_at) VALUES (?,?,?,?,?,?,?,?,?)",
            (msg_id, run["experiment_id"], channel_id, chan["sender"],
             chan["receiver"], content, seq, run["id"], now_iso()),
        )
        conn.execute(
            "INSERT INTO progress_events(id, run_id, partition_id, seq, kind, message_id, created_at) "
            "VALUES (?,?,?,?,?,?,?)",
            (new_id("pe"), run["id"], grant["partition_id"],
             next_seq(conn, run["id"], grant["partition_id"]),
             "send", msg_id, now_iso()),
        )
        return 201, {"message_id": msg_id, "channel_id": channel_id,
                     "channel_seq": seq, "status": "registered"}

    def get_inbox(self, conn):
        grant = authenticate(conn, self.headers)
        run = get_run(conn, grant["run_id"])
        pname = conn.execute(
            "SELECT name FROM partitions WHERE id=?", (grant["partition_id"],)
        ).fetchone()["name"]

        # 可见消息：继承视图中的 redeliver + 本运行登记发给本分区且未舍弃的消息。
        visible = {}
        for r in conn.execute(
            "SELECT m.*, v.status AS inherited FROM run_message_view v "
            "JOIN messages m ON m.id=v.message_id "
            "WHERE v.run_id=? AND v.status='redeliver'",
            (run["id"],),
        ).fetchall():
            visible[r["id"]] = r
        for r in conn.execute(
            "SELECT * FROM messages WHERE sent_run=? AND receiver=?",
            (run["id"], pname),
        ).fetchall():
            visible.setdefault(r["id"], r)

        # 已应用（本次运行内）的不再投递。
        applied = {
            r["message_id"] for r in conn.execute(
                "SELECT message_id FROM progress_events WHERE run_id=? AND kind='apply'",
                (run["id"],),
            ).fetchall()
        }
        # 继承视图中 included 的也不投递。
        included = {
            r["message_id"] for r in conn.execute(
                "SELECT message_id FROM run_message_view WHERE run_id=? AND status='included'",
                (run["id"],),
            ).fetchall()
        }

        messages = []
        for msg in visible.values():
            if msg["id"] in applied or msg["id"] in included:
                continue
            messages.append({
                "message_id": msg["id"], "channel_id": msg["channel_id"],
                "channel_seq": msg["channel_seq"], "sender": msg["sender"],
                "content": msg["content"],
            })
        messages.sort(key=lambda x: (x["channel_id"], x["channel_seq"]))

        # 记录领取（仅领取不算应用）。
        stamp = now_iso()
        for m in messages:
            conn.execute(
                "INSERT OR IGNORE INTO deliveries(run_id, message_id, delivered_at) "
                "VALUES (?,?,?)", (run["id"], m["message_id"], stamp)
            )
        return self._send_json(200, {"messages": messages})

    def apply_message(self, conn, body):
        grant = authenticate(conn, self.headers)
        run = assert_active_run(conn, grant["run_id"])
        message_id = require_str(body, "message_id")
        pname = conn.execute(
            "SELECT name FROM partitions WHERE id=?", (grant["partition_id"],)
        ).fetchone()["name"]

        msg = conn.execute(
            "SELECT * FROM messages WHERE id=? AND experiment_id=?",
            (message_id, run["experiment_id"]),
        ).fetchone()
        if msg is None:
            raise ApiError(404, "message_not_found", "消息不存在")
        if msg["receiver"] != pname:
            raise ApiError(403, "forbidden", "消息不属于该分区")

        # 重复确认只算一次：直接返回既有回执。
        existing = conn.execute(
            "SELECT seq FROM progress_events "
            "WHERE run_id=? AND partition_id=? AND message_id=? AND kind='apply'",
            (run["id"], grant["partition_id"], message_id),
        ).fetchone()
        if existing is not None:
            return 200, {"message_id": message_id, "progress_seq": existing["seq"],
                         "status": "already_applied"}

        # 可见性：本运行登记的接收消息，或继承视图中的 redeliver。
        inherited = conn.execute(
            "SELECT status FROM run_message_view WHERE run_id=? AND message_id=?",
            (run["id"], message_id),
        ).fetchone()
        if msg["sent_run"] != run["id"] and (inherited is None or inherited["status"] != "redeliver"):
            raise ApiError(409, "message_not_deliverable", "该消息不在本运行的投递范围内")
        if inherited is not None and inherited["status"] == "included":
            raise ApiError(409, "already_in_state", "该消息的应用已包含在恢复状态中")

        # 同通道按发送顺序应用：本运行实际负责的前序消息（继承视图中的
        # redeliver，或本运行登记的接收消息）必须已经应用。
        # 已舍弃的消息无视图行且非本运行登记，不构成顺序阻塞；
        # 继承的 included 已包含在恢复状态中，同样跳过。
        earlier = conn.execute(
            "SELECT m.id, m.sent_run FROM messages m "
            "WHERE m.channel_id=? AND m.channel_seq<? ORDER BY m.channel_seq",
            (msg["channel_id"], msg["channel_seq"]),
        ).fetchall()
        for e in earlier:
            inc = conn.execute(
                "SELECT 1 FROM run_message_view WHERE run_id=? AND message_id=? AND status='included'",
                (run["id"], e["id"]),
            ).fetchone()
            if inc:
                continue
            red = conn.execute(
                "SELECT 1 FROM run_message_view WHERE run_id=? AND message_id=? AND status='redeliver'",
                (run["id"], e["id"]),
            ).fetchone()
            if red is None and e["sent_run"] != run["id"]:
                # 已在上次暂停中舍弃，本运行不再负责。
                continue
            done = conn.execute(
                "SELECT 1 FROM progress_events WHERE run_id=? AND kind='apply' AND message_id=?",
                (run["id"], e["id"]),
            ).fetchone()
            if not done:
                raise ApiError(409, "out_of_order",
                               f"通道内前序消息 {e['id']} 尚未应用")

        seq = next_seq(conn, run["id"], grant["partition_id"])
        conn.execute(
            "INSERT INTO progress_events(id, run_id, partition_id, seq, kind, message_id, created_at) "
            "VALUES (?,?,?,?,?,?,?)",
            (new_id("pe"), run["id"], grant["partition_id"], seq,
             "apply", message_id, now_iso()),
        )
        return 201, {"message_id": message_id, "progress_seq": seq,
                     "status": "applied"}

    def register_checkpoint(self, conn, body):
        grant = authenticate(conn, self.headers)
        run = assert_active_run(conn, grant["run_id"])
        seq = body.get("progress_seq")
        state_label = require_str(body, "state_label")
        if not isinstance(seq, int) or seq < 0:
            raise ApiError(400, "bad_request", "progress_seq 必须是非负整数")

        max_seq = conn.execute(
            "SELECT COALESCE(MAX(seq),0) AS m FROM progress_events "
            "WHERE run_id=? AND partition_id=?",
            (run["id"], grant["partition_id"]),
        ).fetchone()["m"]
        if seq > max_seq:
            raise ApiError(404, "progress_not_found", "该进度序号尚不存在")

        existing = conn.execute(
            "SELECT * FROM checkpoints WHERE run_id=? AND partition_id=? AND seq=?",
            (run["id"], grant["partition_id"], seq),
        ).fetchone()
        if existing is not None:
            if existing["state_label"] != state_label:
                raise ApiError(409, "checkpoint_conflict",
                               "同一进度只接受一个状态标识")
            return 200, {"checkpoint_id": existing["id"], "progress_seq": seq,
                         "state_label": state_label, "status": "already_registered"}

        cp_id = new_id("cp")
        conn.execute(
            "INSERT INTO checkpoints(id, run_id, partition_id, seq, state_label, created_at) "
            "VALUES (?,?,?,?,?,?)",
            (cp_id, run["id"], grant["partition_id"], seq, state_label, now_iso()),
        )
        return 201, {"checkpoint_id": cp_id, "progress_seq": seq,
                     "state_label": state_label, "status": "registered"}

    # ------------------------------------------------------------------
    # 暂停
    # ------------------------------------------------------------------
    def pause_run(self, conn, body, experiment_id, run_id):
        get_experiment(conn, experiment_id)
        run = get_run(conn, run_id)
        if run["experiment_id"] != experiment_id:
            raise ApiError(404, "not_found", "运行不属于该实验")
        if run["status"] != "active":
            raise ApiError(409, "run_not_active", f"运行状态为 {run['status']}，无法暂停")

        result = compute_pause(conn, run)

        conn.execute("UPDATE runs SET status='paused', paused_at=? WHERE id=?",
                     (now_iso(), run_id))
        for row in result["partitions"]:
            conn.execute(
                "INSERT INTO pause_results(run_id, partition_id, cutoff_seq, state_label) "
                "VALUES (?,?,?,?)",
                (run_id, row["partition_id"], row["cutoff_seq"], row["state_label"]),
            )
        for row in result["messages"]:
            conn.execute(
                "INSERT INTO pause_messages(run_id, message_id, status) VALUES (?,?,?)",
                (run_id, row["message_id"], row["status"]),
            )
        return 200, {"run_id": run_id, "status": "paused",
                     "partitions": [
                         {k: v for k, v in r.items() if k != "partition_id"}
                         for r in result["partitions"]
                     ],
                     "messages": [
                         {"message_id": r["message_id"], "status": r["status"]}
                         for r in result["messages"]
                     ]}

    def get_pause(self, conn, experiment_id, run_id):
        get_experiment(conn, experiment_id)
        run = get_run(conn, run_id)
        if run["experiment_id"] != experiment_id:
            raise ApiError(404, "not_found", "运行不属于该实验")
        if run["status"] != "paused":
            raise ApiError(409, "not_paused", "该运行未暂停")
        parts = conn.execute(
            "SELECT p.name AS partition, pr.cutoff_seq, pr.state_label "
            "FROM pause_results pr JOIN partitions p ON p.id=pr.partition_id "
            "WHERE pr.run_id=? ORDER BY p.name", (run_id,)
        ).fetchall()
        msgs = conn.execute(
            "SELECT pm.message_id, pm.status, m.channel_id, m.channel_seq "
            "FROM pause_messages pm JOIN messages m ON m.id=pm.message_id "
            "WHERE pm.run_id=? ORDER BY m.channel_id, m.channel_seq", (run_id,)
        ).fetchall()
        return self._send_json(200, {
            "run_id": run_id,
            "recovery": [dict(r) for r in parts],
            "messages": [dict(r) for r in msgs],
        })

    # ------------------------------------------------------------------
    # 停机确认与机器查询
    # ------------------------------------------------------------------
    def get_shutdown(self, conn):
        grant = authenticate(conn, self.headers)
        run = get_run(conn, grant["run_id"])
        return self._send_json(200, {
            "shutdown_required": run["status"] == "paused",
            "run_id": run["id"], "run_status": run["status"],
            "machine": grant["machine_name"],
        })

    def ack_exit(self, conn, body):
        grant = authenticate(conn, self.headers)
        if grant["exited"]:
            return 200, {"grant_id": grant["id"], "machine": grant["machine_name"],
                         "status": "already_exited"}
        run = get_run(conn, grant["run_id"])
        if run["status"] != "paused":
            raise ApiError(409, "not_pausing", "运行尚未暂停，不能确认退出")
        conn.execute(
            "UPDATE grants SET exited=1, exit_at=? WHERE id=?",
            (now_iso(), grant["id"]),
        )
        return 200, {"grant_id": grant["id"], "machine": grant["machine_name"],
                     "status": "released"}


def build_server(db_path: str, port: int = 0) -> ThreadingHTTPServer:
    configure(db_path)
    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


def main() -> None:
    parser = argparse.ArgumentParser(description="多机交通仿真实验管理后端")
    parser.add_argument("--db", default="lab.db", help="SQLite 数据库文件路径")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--host", default="127.0.0.1")
    args = parser.parse_args()

    configure(args.db)
    httpd = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"服务已启动: http://{args.host}:{httpd.server_address[1]}  数据库: {args.db}")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()


if __name__ == "__main__":
    main()
