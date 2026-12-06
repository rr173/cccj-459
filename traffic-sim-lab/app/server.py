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
import itertools
import json
import os
import re
import sqlite3
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

# 兼容 ``python3 -I app/server.py``（隔离模式不把脚本目录加入 sys.path）
# 与测试从 app 目录导入两种启动方式。
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import scheduling  # noqa: E402
from scheduling import Interval, Solution, Task, solve_schedule  # noqa: E402
import stepmode  # noqa: E402  # 步结算模式（逻辑步 / 指令版本 / 暂定失效级联）
import quotas  # noqa: E402  # 自习机时授权与核销（拨款 / 覆盖方案 / 时钟核销）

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
    source         TEXT NOT NULL DEFAULT 'manual'
                   CHECK(source IN ('manual','lesson','study')),
    lesson_id      TEXT,
    created_at     TEXT NOT NULL,
    paused_at      TEXT
);
CREATE INDEX IF NOT EXISTS idx_runs_exp ON runs(experiment_id);
-- idx_runs_lesson 在 _migrate 中创建（旧库需先 ALTER 补列）。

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

-- 值班员推进的整数分钟时钟（单行，id 恒为 1）。
CREATE TABLE IF NOT EXISTS clock_state (
    id    INTEGER PRIMARY KEY CHECK(id = 1),
    minute INTEGER NOT NULL CHECK(minute >= 0)
);
INSERT OR IGNORE INTO clock_state(id, minute) VALUES (1, 0);

-- 机器检修时段：左闭右开 [start_minute, end_minute)，按机器登记。
CREATE TABLE IF NOT EXISTS maintenance_windows (
    id            TEXT PRIMARY KEY,
    machine_name  TEXT NOT NULL REFERENCES machines(name),
    start_minute  INTEGER NOT NULL,
    end_minute    INTEGER NOT NULL,
    note          TEXT NOT NULL DEFAULT '',
    created_at    TEXT NOT NULL,
    CHECK(end_minute > start_minute AND start_minute >= 0)
);
CREATE INDEX IF NOT EXISTS idx_maintenance_machine
    ON maintenance_windows(machine_name);

-- 排课申请发布后的课表（一次申请一行，对应一个班级的一套顺序课次）。
CREATE TABLE IF NOT EXISTS schedules (
    id              TEXT PRIMARY KEY,
    class_id        TEXT NOT NULL,
    created_at      TEXT NOT NULL,
    created_minute  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_schedules_class ON schedules(class_id);

-- 课次：发布时确定唯一的起止时刻（不移动）；status 生命周期
-- planned（待开）-> running（到场开跑）；planned -> cancelled（仅未开跑可取消）。
CREATE TABLE IF NOT EXISTS lessons (
    id            TEXT PRIMARY KEY,
    schedule_id   TEXT NOT NULL REFERENCES schedules(id),
    class_id      TEXT NOT NULL,
    seq           INTEGER NOT NULL,
    experiment_id TEXT NOT NULL REFERENCES experiments(id),
    status        TEXT NOT NULL CHECK(status IN ('planned','running','cancelled')),
    candidates    TEXT NOT NULL,  -- JSON: [{"start":..,"end":..}, ...] 有限候选
    start_minute  INTEGER NOT NULL,
    end_minute    INTEGER NOT NULL,
    run_id        TEXT REFERENCES runs(id),
    start_mode    TEXT CHECK(start_mode IN ('start','resume')),
    created_at    TEXT NOT NULL,
    started_at    TEXT,
    cancelled_at  TEXT,
    UNIQUE(schedule_id, seq),
    CHECK(end_minute > start_minute)
);
CREATE INDEX IF NOT EXISTS idx_lessons_class ON lessons(class_id);
CREATE INDEX IF NOT EXISTS idx_lessons_exp ON lessons(experiment_id);
CREATE INDEX IF NOT EXISTS idx_lessons_status ON lessons(status);

-- 课次各分区的候选机器名单、发布求解给出的见证机位（可调换）、
-- 到场开跑后固定的实际机器与授予记录。
CREATE TABLE IF NOT EXISTS lesson_partitions (
    id               TEXT PRIMARY KEY,
    lesson_id        TEXT NOT NULL REFERENCES lessons(id) ON DELETE CASCADE,
    partition_id     TEXT NOT NULL REFERENCES partitions(id),
    partition_name   TEXT NOT NULL,
    candidate_machines TEXT NOT NULL,  -- JSON: ["M1", ...]
    planned_machine  TEXT,
    actual_machine   TEXT,
    grant_id         TEXT REFERENCES grants(id),
    UNIQUE(lesson_id, partition_id)
);
CREATE INDEX IF NOT EXISTS idx_lp_lesson ON lesson_partitions(lesson_id);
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
            conn.executescript(stepmode.STEP_SCHEMA)
            conn.executescript(quotas.QUOTA_SCHEMA)
            _migrate(conn)
        finally:
            conn.close()


def _migrate(conn: sqlite3.Connection) -> None:
    """为旧版数据库补齐后加的列与索引（全新库的 SCHEMA 已含这些列）。"""
    run_cols = {r["name"] for r in conn.execute("PRAGMA table_info(runs)")}
    if "source" not in run_cols:
        conn.execute(
            "ALTER TABLE runs ADD COLUMN source TEXT NOT NULL DEFAULT 'manual'")
    if "lesson_id" not in run_cols:
        conn.execute("ALTER TABLE runs ADD COLUMN lesson_id TEXT")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_runs_lesson ON runs(lesson_id)")
    # 旧库 runs 的 CHECK 只允许 manual/lesson：重建表以放行自习运行 source='study'。
    ddl = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='runs'"
    ).fetchone()["sql"]
    if "'study'" not in ddl:
        conn.execute("PRAGMA foreign_keys=OFF")
        conn.execute(
            "CREATE TABLE runs_new ("
            "id TEXT PRIMARY KEY, experiment_id TEXT NOT NULL REFERENCES experiments(id), "
            "status TEXT NOT NULL CHECK(status IN ('active','paused','closed')), "
            "predecessor TEXT REFERENCES runs(id), "
            "source TEXT NOT NULL DEFAULT 'manual' "
            "  CHECK(source IN ('manual','lesson','study')), "
            "lesson_id TEXT, created_at TEXT NOT NULL, paused_at TEXT)")
        conn.execute(
            "INSERT INTO runs_new(id, experiment_id, status, predecessor, source, "
            "lesson_id, created_at, paused_at) "
            "SELECT id, experiment_id, status, predecessor, source, lesson_id, "
            "created_at, paused_at FROM runs")
        conn.execute("DROP TABLE runs")
        conn.execute("ALTER TABLE runs_new RENAME TO runs")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_runs_exp ON runs(experiment_id)")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_runs_lesson ON runs(lesson_id)")
        conn.execute("PRAGMA foreign_keys=ON")
    conn.execute(
        "INSERT OR IGNORE INTO clock_state(id, minute) VALUES (1, 0)")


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


def assert_legacy_endpoints_blocked(conn: sqlite3.Connection, grant: sqlite3.Row) -> None:
    """步结算模式启用后，旧的逐条消息 / 检查点接口不得绕过步结算。"""
    if conn.execute(
        "SELECT 1 FROM step_mode WHERE experiment_id=?",
        (grant["experiment_id"],),
    ).fetchone() is not None:
        raise ApiError(
            409, "step_mode_active",
            "该实验已启用步结算模式：原 /process/messages、/process/inbox、"
            "/process/apply、/process/checkpoints 不再参与结算；"
            "请改用 GET /process/step-basis 读取依据、POST /process/step-submit 回报")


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


# ---------------------------------------------------------------------------
# 实训课表：逻辑时钟、检修登记、排程求解与到场放行
# ---------------------------------------------------------------------------


def current_minute(conn: sqlite3.Connection) -> int:
    row = conn.execute("SELECT minute FROM clock_state WHERE id=1").fetchone()
    return int(row["minute"]) if row is not None else 0


def as_minute(value, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ApiError(400, "bad_request", f"{field} 必须是整数分钟")
    if value < 0:
        raise ApiError(400, "bad_request", f"{field} 不能为负数")
    return value


def parse_interval(obj, field: str) -> Interval:
    """接受 {"start":s,"end":e}、{"start_minute":..,"end_minute":..} 或 [s,e]。"""
    if isinstance(obj, (list, tuple)) and len(obj) == 2:
        start_v, end_v = obj
    elif isinstance(obj, dict):
        start_v = obj.get("start", obj.get("start_minute", obj.get("start_at")))
        end_v = obj.get("end", obj.get("end_minute", obj.get("end_at")))
    else:
        raise ApiError(400, "bad_request", f"{field} 必须是 {{start, end}} 形式的起止时刻")
    start = as_minute(start_v, f"{field}.start")
    end = as_minute(end_v, f"{field}.end")
    if end <= start:
        raise ApiError(400, "bad_request",
                       f"{field} 的结束时刻必须晚于开始时刻（课时/检修均为左闭右开）")
    return Interval(start, end)


def load_maintenance(conn: sqlite3.Connection,
                     extra=None) -> list[tuple[str, Interval]]:
    windows = [
        (r["machine_name"], Interval(r["start_minute"], r["end_minute"]))
        for r in conn.execute("SELECT machine_name, start_minute, end_minute "
                              "FROM maintenance_windows").fetchall()
    ]
    if extra is not None:
        windows.append(extra)
    return windows


def maintenance_at(conn: sqlite3.Connection, minute: int) -> set[str]:
    """当前分钟处于检修中的机器集合（[start,end) 且 start<=minute<end）。"""
    return {
        r["machine_name"]
        for r in conn.execute(
            "SELECT machine_name FROM maintenance_windows "
            "WHERE start_minute<=? AND end_minute>?", (minute, minute)
        ).fetchall()
    }


def machine_held(conn: sqlite3.Connection, machine: str) -> bool:
    """机器是否仍被未确认退出的授予占用（含 active 与 pending_exit）。"""
    return conn.execute(
        "SELECT 1 FROM grants WHERE machine_name=? AND exited=0 LIMIT 1",
        (machine,),
    ).fetchone() is not None


def idle_machines(conn: sqlite3.Connection, now: int,
                  *, exclude_maintenance: bool = True) -> set[str]:
    """此刻实际空闲的已登记机器：无 exited=0 授予，且（可选）不在当前检修中。"""
    held = {
        r["machine_name"]
        for r in conn.execute(
            "SELECT DISTINCT machine_name FROM grants WHERE exited=0"
        ).fetchall()
    }
    machines = {r["name"] for r in conn.execute("SELECT name FROM machines").fetchall()}
    idle = machines - held
    if exclude_maintenance:
        idle -= maintenance_at(conn, now)
    return idle


def lesson_partition_rows(conn: sqlite3.Connection, lesson_id: str):
    return conn.execute(
        "SELECT * FROM lesson_partitions WHERE lesson_id=? ORDER BY partition_name",
        (lesson_id,),
    ).fetchall()


def lesson_phase(lesson: sqlite3.Row, now: int) -> str:
    if lesson["status"] == "cancelled":
        return "cancelled"
    if lesson["status"] == "running":
        return "running" if now < lesson["end_minute"] else "running_overtime"
    if now < lesson["start_minute"]:
        return "upcoming"
    if now < lesson["end_minute"]:
        return "open"  # 已进入课时、尚未开跑，可请求开跑
    return "expired"  # 课时已结束且未开跑，不能补开


def lesson_to_dict(conn: sqlite3.Connection, lesson: sqlite3.Row, now: int,
                   *, tokens: dict | None = None) -> dict:
    parts = lesson_partition_rows(conn, lesson["id"])
    exp = conn.execute("SELECT name FROM experiments WHERE id=?",
                       (lesson["experiment_id"],)).fetchone()
    part_out = []
    for p in parts:
        grants = None
        if p["grant_id"]:
            g = conn.execute(
                "SELECT g.process_token, g.exited, g.exit_at FROM grants g WHERE g.id=?",
                (p["grant_id"],),
            ).fetchone()
            if g is not None:
                grants = {"exited": g["exited"], "exit_at": g["exit_at"]}
                if tokens is not None:
                    grants["process_token"] = g["process_token"]
        item = {
            "partition": p["partition_name"],
            "partition_id": p["partition_id"],
            "candidate_machines": json.loads(p["candidate_machines"]),
            "planned_machine": p["planned_machine"],
            "actual_machine": p["actual_machine"],
            "grant_id": p["grant_id"],
        }
        if grants is not None:
            item["grant"] = grants
        part_out.append(item)
    return {
        "lesson_id": lesson["id"],
        "schedule_id": lesson["schedule_id"],
        "class_id": lesson["class_id"],
        "seq": lesson["seq"],
        "experiment_id": lesson["experiment_id"],
        "experiment_name": exp["name"] if exp else None,
        "status": lesson["status"],
        "phase": lesson_phase(lesson, now),
        "candidate_times": json.loads(lesson["candidates"]),
        "start": lesson["start_minute"],
        "end": lesson["end_minute"],
        "run_id": lesson["run_id"],
        "mode": lesson["start_mode"],
        "started_at": lesson["started_at"],
        "cancelled_at": lesson["cancelled_at"],
        "clock_minute": now,
        "partitions": part_out,
    }


# -- 运行创建（手工开跑与课次开跑共用同一套授予 / 启动接跑状态逻辑） ----------

def create_run_records(conn: sqlite3.Connection, experiment_id: str,
                       assignments: dict, *, source: str = "manual",
                       lesson_id: str | None = None,
                       manual_guard: bool = False) -> dict:
    """在当前写事务内创建一次运行并原子授予整组机位。

    手工开跑（``manual_guard=True``）额外执行课表保护校验；
    课次开跑的机位选配已由 ``choose_lesson_machines`` 完成剩余课表保证。
    """
    get_experiment(conn, experiment_id)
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

    now = current_minute(conn)
    current_maint = maintenance_at(conn, now)

    # 整组机位一起授予：任一不可用就整体不开始。
    for mname in machines:
        if not conn.execute("SELECT 1 FROM machines WHERE name=?", (mname,)).fetchone():
            raise ApiError(404, "machine_not_found", f"机器 {mname} 未登记")
        if machine_held(conn, mname):
            raise ApiError(409, "machine_unavailable", f"机器 {mname} 仍被占用")
        if mname in current_maint:
            raise ApiError(409, "machine_under_maintenance",
                           f"机器 {mname} 当前处于检修时段，不能开跑")

    if manual_guard:
        manual_start_guard(conn, assignments, now)

    run_id = new_id("run")
    conn.execute(
        "INSERT INTO runs(id, experiment_id, status, predecessor, source, lesson_id, created_at) "
        "VALUES (?,?,?,?,?,?,?)",
        (run_id, experiment_id, "active",
         predecessor["id"] if predecessor else None, source, lesson_id, now_iso()),
    )

    grants = []
    for p in partitions:
        mname = assignments[p["name"]]
        token = uuid.uuid4().hex
        grant_id = new_id("gr")
        conn.execute(
            "INSERT INTO grants(id, run_id, partition_id, machine_name, process_token) "
            "VALUES (?,?,?,?,?)",
            (grant_id, run_id, p["id"], mname, token),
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
        grants.append({"grant_id": grant_id, "partition": p["name"], "machine": mname,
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

    return {"run_id": run_id, "mode": mode,
            "predecessor": predecessor["id"] if predecessor else None,
            "grants": grants}


# -- 课表日历 -> 求解任务 -----------------------------------------------------

def _lesson_task(conn, lesson: sqlite3.Row, now: int, *,
                 interval: Interval | None = None,
                 domain_override: dict | None = None,
                 fixed_override: dict | None = None) -> Task:
    parts = lesson_partition_rows(conn, lesson["id"])
    pnames = [p["partition_name"] for p in parts]
    if interval is None:
        interval = Interval(lesson["start_minute"], lesson["end_minute"])
    domains: dict[str, list[str]] = {}
    fixed: dict[str, str] = {}
    for p in parts:
        domains[p["partition_name"]] = json.loads(p["candidate_machines"])
        if lesson["status"] == "running" and p["actual_machine"]:
            fixed[p["partition_name"]] = p["actual_machine"]
    if domain_override is not None:
        domains.update(domain_override)
    if fixed_override is not None:
        fixed.update(fixed_override)
    return Task(
        key=lesson["id"], class_id=lesson["class_id"],
        experiment_id=lesson["experiment_id"],
        intervals=[interval], partitions=pnames, domains=domains,
        fixed=fixed or None,
    )


def existing_calendar_tasks(conn: sqlite3.Connection, now: int) -> list[Task]:
    """所有仍需兑现的已发布课次：运行中固定机位；待开课时刻固定、机位可调。

    已彻底结束（end<=now）且未开跑的课次成为历史，不参与未来排程。
    """
    tasks = []
    for lesson in conn.execute(
        "SELECT * FROM lessons WHERE status!='cancelled' ORDER BY seq, rowid"
    ).fetchall():
        if lesson["status"] == "planned" and lesson["end_minute"] <= now:
            continue
        tasks.append(_lesson_task(conn, lesson, now))
    return tasks


def publish_tasks(conn: sqlite3.Connection, now: int, class_id: str,
                  new_sessions: list[dict]) -> list[Task]:
    tasks = existing_calendar_tasks(conn, now)
    for idx, s in enumerate(new_sessions):
        tasks.append(Task(
            key=f"new:{idx}", class_id=class_id,
            experiment_id=s["experiment_id"],
            intervals=s["intervals"], partitions=list(s["domains"].keys()),
            domains=s["domains"], group="__publish__", seq=idx,
        ))
    return tasks


def start_residual_tasks(conn: sqlite3.Connection, now: int,
                        starting: sqlite3.Row, chosen: dict) -> list[Task]:
    """开跑选配固定后，其余预约按公布时间安排所需的任务集。

    正在开跑的课次用 ``[now, end)`` 作为其向前生效区间并固定所选机器；
    其余课次保持公布区间；运行中的其他课次固定实际机位。
    """
    tasks = []
    for lesson in conn.execute(
        "SELECT * FROM lessons WHERE status!='cancelled' ORDER BY seq, rowid"
    ).fetchall():
        if lesson["id"] == starting["id"]:
            continue
        if lesson["status"] == "planned" and lesson["end_minute"] <= now:
            continue
        tasks.append(_lesson_task(conn, lesson, now))
    tasks.append(_lesson_task(
        conn, starting, now,
        interval=Interval(now, starting["end_minute"]),
        fixed_override=dict(chosen),
    ))
    return tasks


def manual_guard_tasks(conn: sqlite3.Connection, now: int,
                       taken: set[str]) -> list[Task]:
    """手工开跑的余量保护任务集。

    * 已进入课时、尚未开跑的课次：只能用手工取机之后“当下剩余的空闲机器”，
      其向前区间截断为 ``[now, end)``；
    * 未来才开课的课次：仍按公布日历与原始名单安排（到场再看实际退机）；
    * 已开跑课次：固定实际机位；已过期未开跑课次不再需要机位。
    """
    remaining_idle = idle_machines(conn, now) - set(taken)
    tasks = []
    for lesson in conn.execute(
        "SELECT * FROM lessons WHERE status!='cancelled' ORDER BY seq, rowid"
    ).fetchall():
        if lesson["status"] == "running":
            tasks.append(_lesson_task(conn, lesson, now))
            continue
        start, end = lesson["start_minute"], lesson["end_minute"]
        if now >= end:
            continue  # 已过期，不能再开
        parts = lesson_partition_rows(conn, lesson["id"])
        pnames = [p["partition_name"] for p in parts]
        domains = {p["partition_name"]: json.loads(p["candidate_machines"])
                   for p in parts}
        if start <= now < end:
            # 紧急课次：机器域收缩到当下剩余空闲池，区间截断到 [now,end)。
            domains = {
                pn: [m for m in domains[pn] if m in remaining_idle]
                for pn in pnames
            }
            tasks.append(_lesson_task(
                conn, lesson, now,
                interval=Interval(now, end), domain_override=domains,
            ))
        else:
            tasks.append(_lesson_task(conn, lesson, now))
    return tasks


def manual_start_guard(conn: sqlite3.Connection, assignments: dict, now: int) -> None:
    """原手工开跑的课表保护：

    1. 不得使用已开跑课次已固定到本课时结束的机位（即使旧进程已提前确认退出，
       日历固定在课时结束前仍然有效）；
    2. 必须给已进入课时但尚未开跑的课次，用当下剩余空闲机器留得出整套
       符合整个剩余课表的安排。
    """
    taken = set(assignments.values())
    locked: set[str] = set()
    for row in conn.execute(
        "SELECT lp.actual_machine AS m FROM lesson_partitions lp "
        "JOIN lessons l ON l.id=lp.lesson_id "
        "WHERE l.status='running' AND l.end_minute>? AND lp.actual_machine IS NOT NULL",
        (now,),
    ).fetchall():
        locked.add(row["m"])
    clash = taken & locked
    if clash:
        raise ApiError(
            409, "machine_locked_by_lesson",
            f"机器 {sorted(clash)} 已被已开跑课次固定到本课时结束，手工开跑不能占用")

    tasks = manual_guard_tasks(conn, now, taken)
    if not tasks:
        return
    sol = solve_schedule(tasks, load_maintenance(conn))
    if sol is None:
        raise ApiError(
            409, "manual_start_blocks_lesson",
            "本次手工开跑占用的临时余量会使已进入课时、尚未开跑的课次"
            "无法用剩余空闲机器组成符合整个剩余课表的安排，已拒绝")


def apply_witness(conn: sqlite3.Connection, sol: Solution, tasks: list[Task]) -> None:
    """把求解给出的机位见证写回待开课次（已开跑课次的实际机位不动）。"""
    status_by_key = {t.key: None for t in tasks}
    for lesson in conn.execute("SELECT id, status FROM lessons").fetchall():
        status_by_key[lesson["id"]] = lesson["status"]
    for task in tasks:
        if task.key.startswith("new:") or task.key not in sol.assignments:
            continue
        if status_by_key.get(task.key) != "planned":
            continue
        for pname, machine in sol.assignments[task.key].items():
            conn.execute(
                "UPDATE lesson_partitions SET planned_machine=? "
                "WHERE lesson_id=? AND partition_name=?",
                (machine, task.key, pname),
            )


def choose_lesson_machines(conn: sqlite3.Connection, lesson: sqlite3.Row,
                           now: int) -> tuple[dict, list[dict]]:
    """为到场课次选择此刻实际空闲、且固定后其余预约仍可按公布时间安排的整机组。

    返回 ``(assignments, eligible)``；无可行组合时抛 409（可稍后重试）。
    """
    parts = lesson_partition_rows(conn, lesson["id"])
    pnames = [p["partition_name"] for p in parts]
    current_maint = maintenance_at(conn, now)
    eligible: dict[str, list[str]] = {}
    for p in parts:
        candidates = json.loads(p["candidate_machines"])
        ok = []
        for m in candidates:
            if m in current_maint or machine_held(conn, m):
                continue
            ok.append(m)
        eligible[p["partition_name"]] = ok

    if any(not eligible[p] for p in pnames):
        raise ApiError(
            409, "no_machine_available",
            "各分区此刻没有同时满足空闲与检修要求的机器，可稍后重试，预约保留")

    maintenance = load_maintenance(conn)
    for combo in itertools.product(*[eligible[p] for p in pnames]):
        if len(set(combo)) != len(combo):
            continue  # 同一台机器不能同时给两个分区
        chosen = dict(zip(pnames, combo))
        tasks = start_residual_tasks(conn, now, lesson, chosen)
        if solve_schedule(tasks, maintenance) is not None:
            return chosen, [{"partition": p, "eligible": eligible[p]} for p in pnames]

    raise ApiError(
        409, "no_machine_available",
        "当前空闲机位无法组成一套并保证其余预约按公布时间安排，可稍后重试，预约保留")


# ---------------------------------------------------------------------------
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
        except stepmode.StepError as e:
            self._error(ApiError(e.status, e.code, e.message))
        except quotas.QuotaError as e:
            self._error(ApiError(e.status, e.code, e.message))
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
        except stepmode.StepError as e:
            self._error(ApiError(e.status, e.code, e.message))
        except quotas.QuotaError as e:
            self._error(ApiError(e.status, e.code, e.message))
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
        if path in ("/clock", "/time"):
            return self.get_clock(conn)
        if path in ("/maintenance", "/maintenances", "/maintenance-windows"):
            return self.list_maintenance(conn)
        if path == "/schedules":
            return self.list_schedules(conn)
        if path == "/lessons":
            return self.list_lessons(conn)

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
        m = re.fullmatch(r"/schedules/([^/]+)", path)
        if m:
            return self.get_schedule(conn, m.group(1))
        m = re.fullmatch(r"/lessons/([^/]+)", path)
        if m:
            return self.get_lesson(conn, m.group(1))
        m = re.fullmatch(r"/classes/([^/]+)/schedules", path)
        if m:
            return self.list_class_schedules(conn, m.group(1))
        m = re.fullmatch(r"/process/shutdown", path)
        if m:
            return self.get_shutdown(conn)
        m = re.fullmatch(r"/process/inbox", path)
        if m:
            return self.get_inbox(conn)

        # -- 自习机时授权 / 核销查询 --
        if path in ("/quota-allocations", "/quotas"):
            return self.list_quota_allocations(conn)
        m = re.fullmatch(r"/quota-allocations/([^/]+)", path) or \
            re.fullmatch(r"/quotas/([^/]+)", path)
        if m:
            return self.get_quota_allocation(conn, m.group(1))
        if path in ("/study-runs", "/study_runs"):
            return self.list_study_runs(conn)
        m = re.fullmatch(r"/study-runs/([^/]+)", path) or \
            re.fullmatch(r"/study_runs/([^/]+)", path)
        if m:
            return self.get_study_run(conn, m.group(1))

        # -- 步结算模式（step mode）查询 --
        m = re.fullmatch(r"/experiments/([^/]+)/step-mode", path)
        if m:
            return self.get_step_mode(conn, m.group(1))
        m = re.fullmatch(r"/experiments/([^/]+)/step-instructions", path)
        if m:
            return self.list_step_instructions(conn, m.group(1))
        m = re.fullmatch(r"/experiments/([^/]+)/step-progress", path)
        if m:
            return self.step_progress(conn, m.group(1))
        m = re.fullmatch(r"/experiments/([^/]+)/step-overview", path)
        if m:
            return self.step_overview(conn, m.group(1))
        m = re.fullmatch(r"/experiments/([^/]+)/step/progress", path)
        if m:
            return self.step_progress(conn, m.group(1))
        m = re.fullmatch(r"/experiments/([^/]+)/step/instructions", path)
        if m:
            return self.list_step_instructions(conn, m.group(1))
        m = re.fullmatch(r"/experiments/([^/]+)/step", path)
        if m:
            return self.step_overview(conn, m.group(1))
        m = re.fullmatch(r"/process/step-basis", path) or \
            re.fullmatch(r"/process/step/basis", path) or \
            re.fullmatch(r"/process/step", path)
        if m:
            return self.step_basis(conn)
        m = re.fullmatch(r"/process/step-results", path) or \
            re.fullmatch(r"/process/step/results", path)
        if m:
            return self.step_results(conn)
        raise ApiError(404, "not_found", "未知路径")

    # ---- POST 路由 ----
    def _route_post(self, conn: sqlite3.Connection, path: str, body: dict):
        routes = [
            (r"^/machines$", self.create_machine),
            (r"^/experiments$", self.create_experiment),
            (r"^/experiments/([^/]+)/runs$", self.create_run),
            (r"^/experiments/([^/]+)/study-runs$", self.start_study_run),
            (r"^/experiments/([^/]+)/study/start$", self.start_study_run),
            (r"^/quota-allocations$", self.create_quota_allocation),
            (r"^/quota-allocations/([^/]+)(?:/adjust)?$", self.adjust_quota_allocation),
            (r"^/experiments/([^/]+)/runs/([^/]+)/pause$", self.pause_run),
            (r"^/process/messages$", self.send_message),
            (r"^/process/apply$", self.apply_message),
            (r"^/process/checkpoints$", self.register_checkpoint),
            (r"^/process/shutdown/ack$", self.ack_exit),
            (r"^/(?:clock|time)(?:/advance)?$", self.advance_clock),
            (r"^/maintenance(?:-windows|s)?$", self.create_maintenance),
            (r"^/schedules$", self.publish_schedule),
            (r"^/lessons/([^/]+)/start$", self.start_lesson),
            (r"^/lessons/([^/]+)/cancel$", self.cancel_lesson),
            (r"^/lessons/([^/]+)/plan$", self.plan_lesson),
            # -- 步结算模式 --
            (r"^/experiments/([^/]+)/step-mode$", self.enable_step_mode),
            (r"^/experiments/([^/]+)/step/enable$", self.enable_step_mode),
            (r"^/experiments/([^/]+)/step-instructions$",
             self.create_step_instruction),
            (r"^/experiments/([^/]+)/step-instruction$",
             self.create_step_instruction),
            (r"^/experiments/([^/]+)/step-instructions/([^/]+)/(replace|revoke)$",
             self.mutate_step_instruction),
            (r"^/experiments/([^/]+)/step/instructions$",
             self.create_step_instruction),
            (r"^/step-instructions/([^/]+)/(replace|revoke)$",
             self.mutate_step_instruction_global),
            (r"^/process/step-submit$", self.submit_step),
            (r"^/process/step/submit$", self.submit_step),
            (r"^/process/step-results/submit$", self.submit_step),
            (r"^/process/step$", self.submit_step),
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
            "SELECT c.id, c.sender, c.receiver, c.seq, "
            "d.min_steps AS min_steps FROM channels c "
            "LEFT JOIN step_channel_durations d ON d.channel_id=c.id "
            "WHERE c.experiment_id=? ORDER BY c.seq", (experiment_id,)
        ).fetchall()
        return self._send_json(200, {
            "id": exp["id"], "name": exp["name"],
            "partitions": [dict(r) for r in parts],
            "channels": [dict(r) for r in chans],
            "step_mode_enabled": stepmode.get_mode_row(conn, experiment_id) is not None,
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
        assignments = body.get("assignments")
        if not isinstance(assignments, dict) or not assignments:
            raise ApiError(400, "bad_request", "assignments 必须是 {分区名: 机器名} 对象")
        # 原手工开跑：遵守当前检修与已开课次机位，并为已进入课时的待开课次
        # 保留一套符合整个剩余课表的安排。
        info = create_run_records(
            conn, experiment_id, assignments,
            source="manual", manual_guard=True,
        )
        return 201, info

    def start_study_run(self, conn, body, experiment_id):
        """自习开跑 / 接跑：机时覆盖校验 + 原手工开跑机位条件，同事务落库。"""
        get_experiment(conn, experiment_id)
        assignments = body.get("assignments")
        if not isinstance(assignments, dict) or not assignments:
            raise ApiError(400, "bad_request", "assignments 必须是 {分区名: 机器名} 对象")
        group_id = body.get("group_id", body.get("group"))
        if not isinstance(group_id, str) or not group_id.strip():
            raise ApiError(400, "bad_request", "group_id 必须是非空字符串")
        group_id = group_id.strip()

        now = current_minute(conn)
        deadline = body.get("deadline_minute",
                            body.get("deadline", body.get("end_minute", body.get("end"))))
        if not isinstance(deadline, bool) and isinstance(deadline, int):
            pass
        else:
            raise ApiError(400, "bad_request", "deadline_minute 必须是整数分钟")
        if deadline <= now:
            raise ApiError(409, "deadline_in_past",
                           f"最晚运行分钟必须晚于当前分钟 {now}（收到 {deadline}）")

        partitions = conn.execute(
            "SELECT id FROM partitions WHERE experiment_id=?", (experiment_id,)
        ).fetchall()
        machine_count = len(partitions)

        # 先在不落库的前提下，求“本次运行 + 全部在途自习运行”的完整覆盖方案。
        full_plan = quotas.solve_for_new_run(
            conn, group_id, now, deadline, machine_count)
        candidate_plan = [
            (minute, allocation_id, units)
            for (run_key, minute), splits in full_plan.items()
            if run_key == "__new__"
            for allocation_id, units in splits
        ]

        # 机位按原手工开跑的条件放行（占用 / 检修 / 课表余量）。
        info = create_run_records(
            conn, experiment_id, assignments,
            source="study", manual_guard=True,
        )
        # 用整体方案替换全部预留（未用额度可重排，已核销用量不动）。
        quotas.insert_study_run(
            conn, info["run_id"], experiment_id, group_id,
            now, deadline, full_plan)

        return 201, {
            "run_id": info["run_id"], "mode": info["mode"],
            "predecessor": info["predecessor"], "grants": info["grants"],
            "group_id": group_id, "clock_minute": now,
            "authorization_interval": [now, deadline],
            "deadline_minute": deadline,
            "coverage_plan": quotas.encode_plan(candidate_plan),
        }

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
        payload = {"run": dict(run), "grants": [dict(r) for r in grants]}
        quota_info = quotas.quota_info_for_run(conn, run_id)
        if quota_info is not None:
            payload["quota"] = quota_info
        return self._send_json(200, payload)

    # ------------------------------------------------------------------
    # 进程回报：发送 / 应用 / 检查点
    # ------------------------------------------------------------------
    def send_message(self, conn, body):
        grant = authenticate(conn, self.headers)
        assert_legacy_endpoints_blocked(conn, grant)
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
        assert_legacy_endpoints_blocked(conn, grant)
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
        assert_legacy_endpoints_blocked(conn, grant)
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
        assert_legacy_endpoints_blocked(conn, grant)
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
    def perform_pause(self, conn, run, pause_minute: int | None = None):
        """执行一次暂停（手动暂停或时钟越过截止分钟自动暂停），返回暂停回执。

        步结算模式走 stepmode 快照；普通模式走逐分区检查点算法。
        自习运行额外把计费终点收缩到暂停分钟、释放其后的机时预留。
        """
        run_id = run["id"]
        if run["status"] != "active":
            raise ApiError(409, "run_not_active",
                           f"运行状态为 {run['status']}，无法暂停")

        if stepmode.get_mode_row(conn, run["experiment_id"]) is not None:
            receipt = stepmode.pause_step_run(conn, run)
        else:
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
            receipt = {"run_id": run_id, "status": "paused",
                       "partitions": [
                           {k: v for k, v in r.items() if k != "partition_id"}
                           for r in result["partitions"]
                       ],
                       "messages": [
                           {"message_id": r["message_id"], "status": r["status"]}
                           for r in result["messages"]
                       ]}

        if pause_minute is None:
            pause_minute = current_minute(conn)
        billing = quotas.note_run_paused(conn, run_id, pause_minute)
        if billing:
            receipt["study_billing"] = billing
        return receipt

    def pause_run(self, conn, body, experiment_id, run_id):
        get_experiment(conn, experiment_id)
        run = get_run(conn, run_id)
        if run["experiment_id"] != experiment_id:
            raise ApiError(404, "not_found", "运行不属于该实验")
        return 200, self.perform_pause(conn, run)

    def get_pause(self, conn, experiment_id, run_id):
        get_experiment(conn, experiment_id)
        run = get_run(conn, run_id)
        if run["experiment_id"] != experiment_id:
            raise ApiError(404, "not_found", "运行不属于该实验")
        if run["status"] != "paused":
            raise ApiError(409, "not_paused", "该运行未暂停")
        if stepmode.get_mode_row(conn, run["experiment_id"]) is not None:
            return self._send_json(200, stepmode.pause_snapshot_view(conn, run))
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

    # ------------------------------------------------------------------
    # 实训课表：逻辑时钟
    # ------------------------------------------------------------------
    def get_clock(self, conn):
        return self._send_json(200, {"minute": current_minute(conn)})

    def advance_clock(self, conn, body):
        now = current_minute(conn)
        increment = body.get("minutes", body.get("advance", body.get("delta")))
        if increment is not None:
            if isinstance(increment, bool) or not isinstance(increment, int) \
                    or increment <= 0:
                raise ApiError(400, "bad_request", "推进分钟数必须是正整数")
            conn.execute("UPDATE clock_state SET minute=minute+? WHERE id=1",
                         (increment,))
            minute = now + increment
        else:
            target = body.get("minute", body.get("to"))
            if target is None:
                raise ApiError(400, "bad_request",
                               "必须提供正整数 minutes（推进量）或 minute（目标时刻）")
            target = as_minute(target, "minute")
            if target < now:
                raise ApiError(409, "clock_moves_backward",
                               f"时钟只能向前推进：当前 {now}，请求 {target}")
            conn.execute("UPDATE clock_state SET minute=? WHERE id=1", (target,))
            minute = target

        # 推进后核销实际发生的机时，并对越过截止分钟的自习运行自动暂停。
        settlement = quotas.settle_clock(
            conn, now, minute,
            pause_callback=lambda c, run, at: self.perform_pause(c, run, at),
        )
        return 200, {"minute": minute, "advanced": minute - now,
                     "settlement": settlement}

    # ------------------------------------------------------------------
    # 检修登记
    # ------------------------------------------------------------------
    def create_maintenance(self, conn, body):
        machine = body.get("machine", body.get("machine_name"))
        if not isinstance(machine, str) or not machine.strip():
            raise ApiError(400, "bad_request", "字段 machine 必须是非空字符串")
        machine = machine.strip()
        if not conn.execute("SELECT 1 FROM machines WHERE name=?", (machine,)).fetchone():
            raise ApiError(404, "machine_not_found", f"机器 {machine} 未登记")
        interval = parse_interval(body, "maintenance")
        note = body.get("note", "")
        if not isinstance(note, str):
            raise ApiError(400, "bad_request", "note 必须是字符串")

        now = current_minute(conn)
        # 登记未来（及任何）检修前，用加入该窗口后的完整日历重解：
        # 若已发布课表因此无解，拒绝登记且不写入。
        tasks = existing_calendar_tasks(conn, now)
        maintenance = load_maintenance(conn, extra=(machine, interval))
        sol = solve_schedule(tasks, maintenance)
        if sol is None:
            raise ApiError(
                409, "maintenance_conflict",
                f"检修 {machine} [{interval.start},{interval.end}) 会让已发布课表"
                "（含已开跑课次的固定机位）无法兑现，拒绝该次登记")

        mid = new_id("mt")
        conn.execute(
            "INSERT INTO maintenance_windows(id, machine_name, start_minute, "
            "end_minute, note, created_at) VALUES (?,?,?,?,?,?)",
            (mid, machine, interval.start, interval.end, note, now_iso()),
        )
        apply_witness(conn, sol, tasks)
        return 201, {"maintenance_id": mid, "machine": machine,
                     "start": interval.start, "end": interval.end,
                     "note": note, "status": "registered"}

    def list_maintenance(self, conn):
        qs = parse_qs(urlparse(self.path).query)
        machine = (qs.get("machine") or [None])[0]
        if machine:
            rows = conn.execute(
                "SELECT * FROM maintenance_windows WHERE machine_name=? "
                "ORDER BY start_minute, id", (machine,)).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM maintenance_windows ORDER BY start_minute, id"
            ).fetchall()
        now = current_minute(conn)
        return self._send_json(200, {
            "clock_minute": now,
            "maintenance": [
                {"maintenance_id": r["id"], "machine": r["machine_name"],
                 "start": r["start_minute"], "end": r["end_minute"],
                 "note": r["note"], "created_at": r["created_at"],
                 "active_now": r["start_minute"] <= now < r["end_minute"]}
                for r in rows
            ],
        })

    # ------------------------------------------------------------------
    # 课表发布与查询
    # ------------------------------------------------------------------
    def publish_schedule(self, conn, body):
        class_id = body.get("class_id", body.get("class_no", body.get("class")))
        if not isinstance(class_id, str) or not class_id.strip():
            raise ApiError(400, "bad_request", "字段 class_id 必须是非空班级编号")
        class_id = class_id.strip()
        sessions = body.get("sessions", body.get("lessons", body.get("items")))
        if not isinstance(sessions, list) or not sessions:
            raise ApiError(400, "bad_request",
                           "sessions 必须是非空数组，元素按授课顺序排列")

        now = current_minute(conn)
        parsed: list[dict] = []
        for idx, raw in enumerate(sessions):
            if not isinstance(raw, dict):
                raise ApiError(400, "bad_request", f"sessions[{idx}] 必须是对象")
            exp_id = raw.get("experiment_id", raw.get("experiment"))
            if not isinstance(exp_id, str) or not exp_id.strip():
                raise ApiError(400, "bad_request",
                               f"sessions[{idx}] 缺少 experiment_id")
            exp_id = exp_id.strip()
            get_experiment(conn, exp_id)  # 不存在 -> 404

            cand_raw = raw.get("candidate_times",
                               raw.get("candidates", raw.get("times")))
            if not isinstance(cand_raw, list) or not cand_raw:
                raise ApiError(400, "bad_request",
                               f"sessions[{idx}] 的 candidate_times 必须是非空候选时刻数组")
            intervals = [
                parse_interval(c, f"sessions[{idx}].candidate_times[{j}]")
                for j, c in enumerate(cand_raw)
            ]
            for iv in intervals:
                if iv.start < now:
                    raise ApiError(
                        400, "candidate_before_now",
                        f"课次 {idx + 1} 的候选开始时刻 {iv.start} 早于当前分钟 {now}")

            mach_raw = raw.get("machines",
                               raw.get("machine_lists", raw.get("partition_machines")))
            if not isinstance(mach_raw, dict) or not mach_raw:
                raise ApiError(400, "bad_request",
                               f"sessions[{idx}] 的 machines 必须是 {{分区名: [机器名...]}}")
            partitions = conn.execute(
                "SELECT id, name FROM partitions WHERE experiment_id=? ORDER BY name",
                (exp_id,)).fetchall()
            pnames = [p["name"] for p in partitions]
            if set(mach_raw.keys()) != set(pnames):
                raise ApiError(
                    400, "assignment_mismatch",
                    f"课次 {idx + 1} 必须为实验全部分区 {sorted(pnames)} 提供可用机器名单")
            domains: dict[str, list[str]] = {}
            for pname in pnames:
                lst = mach_raw[pname]
                if not isinstance(lst, list) or not lst:
                    raise ApiError(400, "bad_request",
                                   f"sessions[{idx}] 分区 {pname} 的机器名单必须是非空数组")
                names: list[str] = []
                for m in lst:
                    if not isinstance(m, str) or not m.strip():
                        raise ApiError(400, "bad_request",
                                       f"sessions[{idx}] 分区 {pname} 的机器名必须是非空字符串")
                    m = m.strip()
                    if not conn.execute("SELECT 1 FROM machines WHERE name=?", (m,)).fetchone():
                        raise ApiError(404, "machine_not_found",
                                       f"机器 {m} 未登记（课次 {idx + 1}，分区 {pname}）")
                    if m not in names:
                        names.append(m)
                domains[pname] = names
            parsed.append({"experiment_id": exp_id, "intervals": intervals,
                           "domains": domains, "pnames": pnames,
                           "partition_ids": {p["name"]: p["id"] for p in partitions}})

        # 所有新课次 + 此前已发布课时一起求解；任何一个无解则整体拒绝、不落库。
        tasks = publish_tasks(conn, now, class_id, parsed)
        sol = solve_schedule(tasks, load_maintenance(conn))
        if sol is None:
            raise ApiError(
                409, "schedule_unfeasible",
                "全部课次无法在候选时刻、各分区机器名单、检修时段与既有课表约束下"
                "整体排定（或会使此前已发布课时无法兑现）")

        schedule_id = new_id("sch")
        conn.execute(
            "INSERT INTO schedules(id, class_id, created_at, created_minute) "
            "VALUES (?,?,?,?)",
            (schedule_id, class_id, now_iso(), now),
        )
        lesson_ids: list[str] = []
        for idx, s in enumerate(parsed):
            key = f"new:{idx}"
            ci = sol.time_choice[key]
            iv = s["intervals"][ci]
            lesson_id = new_id("lsn")
            conn.execute(
                "INSERT INTO lessons(id, schedule_id, class_id, seq, experiment_id, "
                "status, candidates, start_minute, end_minute, created_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?)",
                (lesson_id, schedule_id, class_id, idx, s["experiment_id"],
                 "planned",
                 json.dumps([i.as_dict() for i in s["intervals"]], ensure_ascii=False),
                 iv.start, iv.end, now_iso()),
            )
            for pname in s["pnames"]:
                machine = sol.assignments[key][pname]
                conn.execute(
                    "INSERT INTO lesson_partitions(id, lesson_id, partition_id, "
                    "partition_name, candidate_machines, planned_machine) "
                    "VALUES (?,?,?,?,?,?)",
                    (new_id("lp"), lesson_id, s["partition_ids"][pname], pname,
                     json.dumps(s["domains"][pname], ensure_ascii=False), machine),
                )
            lesson_ids.append(lesson_id)

        # 求解可能调换了此前待开课次的见证机位（已发布时段不移动）。
        apply_witness(conn, sol, tasks)

        lessons_out = []
        for lid in lesson_ids:
            row = conn.execute("SELECT * FROM lessons WHERE id=?", (lid,)).fetchone()
            lessons_out.append(lesson_to_dict(conn, row, now))
        return 201, {"schedule_id": schedule_id, "class_id": class_id,
                     "clock_minute": now, "lessons": lessons_out}

    def _schedule_summary(self, conn, row) -> dict:
        now = current_minute(conn)
        lessons = conn.execute(
            "SELECT * FROM lessons WHERE schedule_id=? ORDER BY seq", (row["id"],)
        ).fetchall()
        return {
            "schedule_id": row["id"], "class_id": row["class_id"],
            "created_at": row["created_at"], "created_minute": row["created_minute"],
            "clock_minute": now,
            "lessons": [
                {"lesson_id": l["id"], "seq": l["seq"],
                 "experiment_id": l["experiment_id"],
                 "start": l["start_minute"], "end": l["end_minute"],
                 "status": l["status"], "phase": lesson_phase(l, now),
                 "run_id": l["run_id"]}
                for l in lessons
            ],
        }

    def list_schedules(self, conn):
        rows = conn.execute("SELECT * FROM schedules ORDER BY created_at, rowid").fetchall()
        return self._send_json(200, {
            "clock_minute": current_minute(conn),
            "schedules": [self._schedule_summary(conn, r) for r in rows],
        })

    def get_schedule(self, conn, schedule_id):
        row = conn.execute("SELECT * FROM schedules WHERE id=?", (schedule_id,)).fetchone()
        if row is None:
            raise ApiError(404, "not_found", "课表不存在")
        now = current_minute(conn)
        lessons = conn.execute(
            "SELECT * FROM lessons WHERE schedule_id=? ORDER BY seq", (schedule_id,)
        ).fetchall()
        return self._send_json(200, {
            "schedule": dict(row), "clock_minute": now,
            "lessons": [lesson_to_dict(conn, l, now) for l in lessons],
        })

    def list_class_schedules(self, conn, class_id):
        rows = conn.execute(
            "SELECT * FROM schedules WHERE class_id=? ORDER BY created_at, rowid",
            (class_id,)).fetchall()
        return self._send_json(200, {
            "class_id": class_id, "clock_minute": current_minute(conn),
            "schedules": [self._schedule_summary(conn, r) for r in rows],
        })

    def list_lessons(self, conn):
        qs = parse_qs(urlparse(self.path).query)
        class_id = (qs.get("class_id") or [None])[0]
        status = (qs.get("status") or [None])[0]
        sql = "SELECT * FROM lessons WHERE 1=1"
        args: list = []
        if class_id:
            sql += " AND class_id=?"
            args.append(class_id)
        if status:
            if status not in ("planned", "running", "cancelled"):
                raise ApiError(400, "bad_request", "status 只能是 planned/running/cancelled")
            sql += " AND status=?"
            args.append(status)
        sql += " ORDER BY start_minute, seq, rowid"
        now = current_minute(conn)
        rows = conn.execute(sql, args).fetchall()
        return self._send_json(200, {
            "clock_minute": now,
            "lessons": [lesson_to_dict(conn, l, now) for l in rows],
        })

    def get_lesson(self, conn, lesson_id):
        row = conn.execute("SELECT * FROM lessons WHERE id=?", (lesson_id,)).fetchone()
        if row is None:
            raise ApiError(404, "not_found", "课次不存在")
        return self._send_json(
            200, {"lesson": lesson_to_dict(conn, row, current_minute(conn))})

    # ------------------------------------------------------------------
    # 到场放行：课次开跑 / 取消 / 调换未开跑机位
    # ------------------------------------------------------------------
    def _started_receipt(self, conn, lesson: sqlite3.Row) -> dict:
        grants = conn.execute(
            "SELECT g.id AS grant_id, p.name AS partition, "
            "g.machine_name AS machine, g.process_token AS process_token, "
            "g.exited AS exited, cp.state_label AS state_label "
            "FROM grants g JOIN partitions p ON p.id=g.partition_id "
            "LEFT JOIN checkpoints cp ON cp.run_id=g.run_id "
            "  AND cp.partition_id=g.partition_id AND cp.seq=0 "
            "WHERE g.run_id=? ORDER BY p.name",
            (lesson["run_id"],),
        ).fetchall()
        return {"lesson_id": lesson["id"], "status": "running",
                "already_started": True, "run_id": lesson["run_id"],
                "mode": lesson["start_mode"],
                "grants": [dict(g) for g in grants]}

    def start_lesson(self, conn, body, lesson_id):
        lesson = conn.execute("SELECT * FROM lessons WHERE id=?",
                              (lesson_id,)).fetchone()
        if lesson is None:
            raise ApiError(404, "not_found", "课次不存在")
        now = current_minute(conn)

        if lesson["status"] == "cancelled":
            raise ApiError(409, "lesson_cancelled", "课次已取消，不能开跑")
        if lesson["status"] == "running":
            # 每个课次只能开跑一次；换请求号重放也取回原运行凭据。
            return 200, self._started_receipt(conn, lesson)

        if now < lesson["start_minute"]:
            raise ApiError(
                409, "lesson_not_open",
                f"课次尚未到开始时刻 {lesson['start_minute']}（当前分钟 {now}）；"
                "请在课时 [start,end) 内到场开跑")
        if now >= lesson["end_minute"]:
            raise ApiError(
                409, "lesson_expired",
                f"课次课时 [{lesson['start_minute']},{lesson['end_minute']}) "
                f"已结束（当前 {now}），未开跑不能补开")

        # 选择此刻实际空闲、且固定后其余预约仍可按公布时间安排的整组机器。
        chosen, _eligible = choose_lesson_machines(conn, lesson, now)

        # 发放现有运行与进程凭据；启动/接跑状态沿用该实验本应采用的模式。
        info = create_run_records(
            conn, lesson["experiment_id"], chosen,
            source="lesson", lesson_id=lesson_id, manual_guard=False,
        )
        conn.execute(
            "UPDATE lessons SET status='running', run_id=?, start_mode=?, "
            "started_at=? WHERE id=?",
            (info["run_id"], info["mode"], now_iso(), lesson_id),
        )
        grants_by_part = {g["partition"]: g for g in info["grants"]}
        for p in lesson_partition_rows(conn, lesson_id):
            g = grants_by_part[p["partition_name"]]
            conn.execute(
                "UPDATE lesson_partitions SET actual_machine=?, grant_id=?, "
                "planned_machine=COALESCE(planned_machine, ?) WHERE id=?",
                (chosen[p["partition_name"]], g["grant_id"],
                 chosen[p["partition_name"]], p["id"]),
            )

        fresh = conn.execute("SELECT * FROM lessons WHERE id=?",
                             (lesson_id,)).fetchone()
        detail = lesson_to_dict(conn, fresh, now)
        return 201, {
            "lesson_id": lesson_id, "status": "running",
            "clock_minute": now, "run_id": info["run_id"],
            "mode": info["mode"], "predecessor": info["predecessor"],
            "grants": info["grants"], "lesson": detail,
        }

    def cancel_lesson(self, conn, body, lesson_id):
        lesson = conn.execute("SELECT * FROM lessons WHERE id=?",
                              (lesson_id,)).fetchone()
        if lesson is None:
            raise ApiError(404, "not_found", "课次不存在")
        if lesson["status"] == "cancelled":
            return 200, {"lesson_id": lesson_id, "status": "cancelled",
                         "already_cancelled": True}
        if lesson["status"] == "running":
            raise ApiError(
                409, "lesson_started",
                "课次已经开跑，实际分机已固定到本课时结束，不能取消")
        conn.execute(
            "UPDATE lessons SET status='cancelled', cancelled_at=? WHERE id=?",
            (now_iso(), lesson_id),
        )
        return 200, {"lesson_id": lesson_id, "status": "cancelled"}

    def plan_lesson(self, conn, body, lesson_id):
        """调换尚未开跑课次的计划机位；调换后整个剩余日历仍须可安排。"""
        lesson = conn.execute("SELECT * FROM lessons WHERE id=?",
                              (lesson_id,)).fetchone()
        if lesson is None:
            raise ApiError(404, "not_found", "课次不存在")
        if lesson["status"] != "planned":
            raise ApiError(409, "lesson_locked",
                           "只有尚未开跑的课次可以调换机位")
        assignments = body.get("assignments")
        if not isinstance(assignments, dict) or not assignments:
            raise ApiError(400, "bad_request",
                           "assignments 必须是 {分区名: 机器名} 对象")
        parts = lesson_partition_rows(conn, lesson_id)
        pnames = [p["partition_name"] for p in parts]
        if set(assignments.keys()) != set(pnames):
            raise ApiError(400, "assignment_mismatch",
                           f"必须恰好为全部分区 {sorted(pnames)} 指定机器")
        machines = list(assignments.values())
        if len(set(machines)) != len(machines):
            raise ApiError(409, "machine_reused", "同一课次内每台机器只能给一个分区")
        for p in parts:
            m = assignments[p["partition_name"]]
            if m not in json.loads(p["candidate_machines"]):
                raise ApiError(409, "machine_not_in_list",
                               f"机器 {m} 不在分区 {p['partition_name']} 的候选名单内")
            if not conn.execute("SELECT 1 FROM machines WHERE name=?", (m,)).fetchone():
                raise ApiError(404, "machine_not_found", f"机器 {m} 未登记")

        now = current_minute(conn)
        tasks = [t for t in existing_calendar_tasks(conn, now)
                 if t.key != lesson_id]
        tasks.append(_lesson_task(conn, lesson, now,
                                  fixed_override=dict(assignments)))
        sol = solve_schedule(tasks, load_maintenance(conn))
        if sol is None:
            raise ApiError(409, "plan_infeasible",
                           "该机位调换会使整个剩余课表无法按公布时间安排，已拒绝")
        apply_witness(conn, sol, tasks)
        fresh = conn.execute("SELECT * FROM lessons WHERE id=?",
                             (lesson_id,)).fetchone()
        return 200, {"lesson": lesson_to_dict(conn, fresh, now),
                     "status": "planned", "rearranged": True}


    # ------------------------------------------------------------------
    # 自习机时：拨款登记 / 调整 / 查询、自习运行查询
    # ------------------------------------------------------------------
    def create_quota_allocation(self, conn, body):
        view = quotas.register_allocation(conn, body)
        return 201, {"allocation": view, "status": "registered"}

    def adjust_quota_allocation(self, conn, body, allocation_id):
        view = quotas.adjust_allocation(conn, allocation_id, body)
        return 200, {"allocation": view, "status": "adjusted"}

    def list_quota_allocations(self, conn):
        qs = parse_qs(urlparse(self.path).query)
        group_id = (qs.get("group_id") or qs.get("group") or [None])[0]
        return self._send_json(200, {
            "clock_minute": current_minute(conn),
            "allocations": quotas.list_allocations(conn, group_id),
        })

    def get_quota_allocation(self, conn, allocation_id):
        return self._send_json(
            200, {"allocation": quotas.allocation_run_breakdown(conn, allocation_id)})

    def list_study_runs(self, conn):
        qs = parse_qs(urlparse(self.path).query)
        group_id = (qs.get("group_id") or qs.get("group") or [None])[0]
        status = (qs.get("status") or [None])[0]
        return self._send_json(200, {
            "clock_minute": current_minute(conn),
            "study_runs": quotas.list_study_runs(conn, group_id, status),
        })

    def get_study_run(self, conn, run_id):
        return self._send_json(200, {"study_run": quotas.study_run_view(conn, run_id)})

    # ------------------------------------------------------------------
    # 步结算模式（step mode）：启用 / 指令 / 依据 / 提交 / 进度
    # ------------------------------------------------------------------
    def _query(self) -> dict:
        return parse_qs(urlparse(self.path).query)

    def enable_step_mode(self, conn, body, experiment_id):
        get_experiment(conn, experiment_id)
        return stepmode.enable_step_mode(conn, experiment_id, body)

    def get_step_mode(self, conn, experiment_id):
        get_experiment(conn, experiment_id)
        return self._send_json(200, stepmode.mode_view(conn, experiment_id))

    def create_step_instruction(self, conn, body, experiment_id):
        get_experiment(conn, experiment_id)
        return stepmode.create_instruction(conn, experiment_id, body)

    def list_step_instructions(self, conn, experiment_id):
        get_experiment(conn, experiment_id)
        return self._send_json(
            200, stepmode.list_instructions(conn, experiment_id, self._query()))

    def mutate_step_instruction(self, conn, body, experiment_id, ins_id, action):
        get_experiment(conn, experiment_id)
        return stepmode.mutate_instruction(
            conn, experiment_id, ins_id, action, body)

    def mutate_step_instruction_global(self, conn, body, ins_id, action):
        return stepmode.mutate_instruction_global(conn, ins_id, action, body)

    def step_progress(self, conn, experiment_id):
        get_experiment(conn, experiment_id)
        return self._send_json(
            200, stepmode.progress_view(conn, experiment_id, self._query()))

    def step_overview(self, conn, experiment_id):
        get_experiment(conn, experiment_id)
        return self._send_json(
            200, stepmode.overview_view(conn, experiment_id, self._query()))

    def step_basis(self, conn):
        grant = authenticate(conn, self.headers)
        qs = self._query()
        raw = (qs.get("step") or [None])[0]
        try:
            step = int(raw)
        except (TypeError, ValueError):
            raise ApiError(400, "bad_request", "查询参数 step 必须是整数步号")
        return self._send_json(200, stepmode.basis_view(conn, grant, step))

    def step_results(self, conn):
        grant = authenticate(conn, self.headers)
        return self._send_json(200, stepmode.own_results_view(conn, grant))

    def submit_step(self, conn, body):
        grant = authenticate(conn, self.headers)
        return stepmode.submit_result(conn, grant, body)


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
