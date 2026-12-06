"""步结算模式（step settlement mode）。

在原有“逐条消息 + 进度事件 + 检查点”模型之外，为实验提供一套按**逻辑步**
结算的仿真模式。服务端仍然不运行仿真程序：分区进程用短字符串（状态标识、
消息内容）模拟计算，通过 HTTP 带回“实际使用的依据”和本步全部出消息。

步号约定（与任务说明一致）
--------------------------
* 仿真从第 0 步起：第 0 步是各分区的**起始状态**（实验登记的
  ``initial_state``），视同已正式确立，不需要进程回报。
* 进程提交的第一个计算步是**第 1 步**，其依据是前一步（第 0 步）的起始
  状态；第 ``t`` 步（``t>=1``）的依据引用第 ``t-1`` 步的结果。
* 消息在发送步 ``s`` 的某次提交中产生，指定到达步 ``a``，必须满足
  ``a >= s + d``（``d`` 为该单向通道登记的最短通行步数，正整数）。
* 消息只在其指定的到达步计入接收方依据；发送先后不限制到达步先后。

结算状态机
----------
每个 ``(实验, 分区, 步)`` 只有一个当前结果槽 ``step_results``，状态为：

* ``tentative`` 暂定：依据当前有效，但正式完成条件尚未全部满足；
* ``formal``    正式完成：依据仍有效、紧前步已正式完成、所有入通道都已
  确定本步不会再新增来件；满足后由服务端在同一事务内自动完成；
* ``invalid``   失效：其依据指纹已与当前规范依据不一致（指令版本 / 前一步
  结果 / 应收消息集合变化，或紧前失效步级联），必须重算后重新提交。

暂定结果与其出消息同样参与后续依据；结果失效时其出消息置为 ``stale``，
并沿步序级联使受影响的后续暂定结果失效。正式结果不可覆盖、其指令被锁定。

所有写操作都在 server 的 ``BEGIN IMMEDIATE`` 事务内调用本模块函数，
因此一次并发办理（改指令 / 收步 / 暂停）对查询呈现为一个完整状态。
"""

from __future__ import annotations

import hashlib
import json
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

# ---------------------------------------------------------------------------
# 错误与工具
# ---------------------------------------------------------------------------


class StepError(Exception):
    """步模式业务错误；由 server.Handler 翻译成统一的 ``{error,message}`` 响应。"""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


def step_error(status: int, code: str, message: str) -> None:
    raise StepError(status, code, message)


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:16]}"


def is_real_int(value) -> bool:
    """JSON 布尔不是整数（``bool`` 是 ``int`` 子类，需显式排除）。"""
    return isinstance(value, int) and not isinstance(value, bool)


def require_text(body: dict, *keys: str) -> str:
    for key in keys:
        value = body.get(key)
        if isinstance(value, str) and value.strip():
            return value
    step_error(400, "bad_request", f"字段 {keys[0]} 必须是非空字符串")
    raise AssertionError("unreachable")  # pragma: no cover


@contextmanager
def read_snapshot(conn):
    """把一次查询内的多条 SELECT 放进同一个读事务，看到同一提交版本。"""
    conn.execute("BEGIN")
    try:
        yield
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise


# ---------------------------------------------------------------------------
# 数据库结构（由 server.configure 与既有 SCHEMA 一起 executescript）
# ---------------------------------------------------------------------------

STEP_SCHEMA = r"""
-- 启用记录：一个实验最多启用一次步结算模式。
CREATE TABLE IF NOT EXISTS step_mode (
    experiment_id TEXT PRIMARY KEY REFERENCES experiments(id),
    enabled_at    TEXT NOT NULL
);

-- 每条单向通道登记的最短通行步数（启用时一次性登记，不可变）。
CREATE TABLE IF NOT EXISTS step_channel_durations (
    experiment_id TEXT NOT NULL REFERENCES experiments(id),
    channel_id    TEXT NOT NULL REFERENCES channels(id),
    min_steps     INTEGER NOT NULL CHECK(min_steps >= 1),
    PRIMARY KEY (channel_id)
);

-- 老师指令：一条指令绑定一个步与一组目标分区；替换内容递增 version；
-- 撤销为终态（status='revoked'，目标行 active 置 0）。
CREATE TABLE IF NOT EXISTS step_instructions (
    id            TEXT PRIMARY KEY,
    experiment_id TEXT NOT NULL REFERENCES experiments(id),
    step          INTEGER NOT NULL CHECK(step >= 1),
    content       TEXT NOT NULL,
    version       INTEGER NOT NULL DEFAULT 1 CHECK(version >= 1),
    status        TEXT NOT NULL CHECK(status IN ('active','revoked')),
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL,
    revoked_at    TEXT
);
CREATE INDEX IF NOT EXISTS idx_step_ins_exp
    ON step_instructions(experiment_id);
CREATE INDEX IF NOT EXISTS idx_step_ins_step
    ON step_instructions(experiment_id, step);

-- 指令目标分区；active=1 表示指令仍有效。
-- 部分唯一索引保证“一个分区同一步最多受一条有效指令影响”。
CREATE TABLE IF NOT EXISTS step_instruction_targets (
    instruction_id TEXT NOT NULL REFERENCES step_instructions(id) ON DELETE CASCADE,
    experiment_id  TEXT NOT NULL REFERENCES experiments(id),
    step           INTEGER NOT NULL,
    partition_id   TEXT NOT NULL REFERENCES partitions(id),
    partition_name TEXT NOT NULL,
    active         INTEGER NOT NULL DEFAULT 1 CHECK(active IN (0,1)),
    PRIMARY KEY (instruction_id, partition_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_step_active_target
    ON step_instruction_targets(experiment_id, partition_id, step)
    WHERE active = 1;
CREATE INDEX IF NOT EXISTS idx_sit_partition
    ON step_instruction_targets(experiment_id, partition_id, step);

-- 每个 (实验, 分区, 步) 一个当前结果槽；重复提交在同一槽上修订。
CREATE TABLE IF NOT EXISTS step_results (
    id              TEXT PRIMARY KEY,
    experiment_id   TEXT NOT NULL REFERENCES experiments(id),
    partition_id    TEXT NOT NULL REFERENCES partitions(id),
    step            INTEGER NOT NULL CHECK(step >= 1),
    state_id        TEXT NOT NULL,
    basis_fp        TEXT NOT NULL,
    basis_json      TEXT NOT NULL,
    status          TEXT NOT NULL CHECK(status IN ('tentative','formal','invalid')),
    revision        INTEGER NOT NULL DEFAULT 1 CHECK(revision >= 1),
    invalid_reason  TEXT,
    submitted_run   TEXT NOT NULL REFERENCES runs(id),
    submitted_at    TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    formal_at       TEXT,
    UNIQUE(experiment_id, partition_id, step)
);
CREATE INDEX IF NOT EXISTS idx_sr_lookup
    ON step_results(experiment_id, partition_id, step);
CREATE INDEX IF NOT EXISTS idx_sr_status
    ON step_results(experiment_id, status);

-- 步提交产生的出消息。编号在首次提交时分配，暂定 -> 正式沿用原编号；
-- 结果被修订 / 失效时其旧消息置 stale，不再计入任何依据。
CREATE TABLE IF NOT EXISTS step_messages (
    id                    TEXT PRIMARY KEY,
    experiment_id         TEXT NOT NULL REFERENCES experiments(id),
    result_id             TEXT NOT NULL REFERENCES step_results(id),
    channel_id            TEXT NOT NULL REFERENCES channels(id),
    channel_seq           INTEGER NOT NULL,
    sender_partition_id   TEXT NOT NULL REFERENCES partitions(id),
    receiver_partition_id TEXT NOT NULL REFERENCES partitions(id),
    sender_name           TEXT NOT NULL,
    receiver_name         TEXT NOT NULL,
    send_step             INTEGER NOT NULL,
    arrive_step           INTEGER NOT NULL,
    content               TEXT NOT NULL,
    status                TEXT NOT NULL CHECK(status IN ('tentative','formal','stale')),
    created_at            TEXT NOT NULL,
    formal_at             TEXT,
    UNIQUE(channel_id, channel_seq)
);
CREATE INDEX IF NOT EXISTS idx_sm_arrive
    ON step_messages(experiment_id, receiver_partition_id, arrive_step, status);
CREATE INDEX IF NOT EXISTS idx_sm_channel
    ON step_messages(channel_id, channel_seq);
CREATE INDEX IF NOT EXISTS idx_sm_result ON step_messages(result_id);

-- 步模式暂停快照：正式进度、全部指令、已正式发送但到达步未正式完成的消息。
CREATE TABLE IF NOT EXISTS step_pause_snapshots (
    run_id                TEXT PRIMARY KEY REFERENCES runs(id),
    experiment_id         TEXT NOT NULL REFERENCES experiments(id),
    paused_at            TEXT NOT NULL,
    formal_progress_json TEXT NOT NULL,
    instructions_json     TEXT NOT NULL,
    pending_messages_json TEXT NOT NULL
);
"""


# ---------------------------------------------------------------------------
# 基础查询
# ---------------------------------------------------------------------------


def get_mode_row(conn, experiment_id: str):
    return conn.execute(
        "SELECT * FROM step_mode WHERE experiment_id=?", (experiment_id,)
    ).fetchone()


def require_mode(conn, experiment_id: str):
    row = get_mode_row(conn, experiment_id)
    if row is None:
        step_error(409, "step_mode_not_enabled",
                   "该实验尚未启用步结算模式，请先登记各通道最短通行步数")
    return row


def list_partitions(conn, experiment_id: str):
    return conn.execute(
        "SELECT * FROM partitions WHERE experiment_id=? ORDER BY name, rowid",
        (experiment_id,),
    ).fetchall()


def get_partition_row(conn, experiment_id: str, name_or_id: str):
    row = conn.execute(
        "SELECT * FROM partitions WHERE experiment_id=? AND (name=? OR id=?)",
        (experiment_id, name_or_id, name_or_id),
    ).fetchone()
    if row is None:
        step_error(404, "partition_not_found", f"分区 {name_or_id} 不存在")
    return row


def duration_map(conn, experiment_id: str) -> dict[str, int]:
    return {
        r["channel_id"]: int(r["min_steps"])
        for r in conn.execute(
            "SELECT channel_id, min_steps FROM step_channel_durations "
            "WHERE experiment_id=?", (experiment_id,)
        ).fetchall()
    }


def formal_frontier(conn, partition_id: str) -> int:
    row = conn.execute(
        "SELECT COALESCE(MAX(step),0) AS m FROM step_results "
        "WHERE partition_id=? AND status='formal'",
        (partition_id,),
    ).fetchone()
    return int(row["m"])


# ---------------------------------------------------------------------------
# 规范依据与指纹
# ---------------------------------------------------------------------------


def _fingerprint_material(basis: dict) -> dict:
    """提取参与指纹的稳定字段（不含 tentative/formal 等结算状态）。"""
    pred = basis["predecessor"]
    pred_core = {
        k: pred.get(k)
        for k in ("kind", "step", "state_id", "identity",
                  "result_id", "revision")
    }
    msgs = sorted(
        (
            {
                "message_id": m["message_id"],
                "channel_id": m["channel_id"],
                "channel_seq": m["channel_seq"],
                "sender": m["sender"],
                "sender_partition_id": m["sender_partition_id"],
                "content": m["content"],
                "send_step": m["send_step"],
                "arrive_step": m["arrive_step"],
            }
            for m in basis["incoming_messages"]
        ),
        key=lambda m: m["message_id"],
    )
    return {
        "step": basis["step"],
        "predecessor": pred_core,
        "incoming_messages": msgs,
        "instruction": basis["instruction"],
    }


def basis_fingerprint(basis: dict) -> str:
    material = _fingerprint_material(basis)
    blob = json.dumps(material, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"))
    return "sha256:" + hashlib.sha256(blob.encode("utf-8")).hexdigest()


def current_instruction_for(conn, experiment_id: str, partition_id: str,
                            step: int):
    """该分区该步当前唯一有效指令（版本随替换变化；撤销后为 None）。"""
    return conn.execute(
        "SELECT i.id, i.step, i.content, i.version, i.status "
        "FROM step_instructions i "
        "JOIN step_instruction_targets t ON t.instruction_id=i.id "
        "WHERE i.experiment_id=? AND i.step=? AND i.status='active' "
        "AND t.experiment_id=? AND t.partition_id=? AND t.active=1 "
        "LIMIT 1",
        (experiment_id, step, experiment_id, partition_id),
    ).fetchone()


def canonical_basis(conn, experiment_id: str, step: int = 0,
                    *, partition_row) -> dict:
    """计算某分区某步的当前规范依据（每次查询 / 提交校验 / 失效扫描共用）。"""
    pid = partition_row["id"]
    pname = partition_row["name"]

    # 紧前一步的状态及其身份。第 1 步的前一步是第 0 步起始状态。
    if step == 1:
        predecessor = {
            "kind": "initial",
            "step": 0,
            "state_id": partition_row["initial_state"],
            "identity": f"initial:{pid}",
        }
    else:
        prev = conn.execute(
            "SELECT * FROM step_results WHERE experiment_id=? "
            "AND partition_id=? AND step=?",
            (experiment_id, pid, step - 1),
        ).fetchone()
        if prev is None:
            predecessor = {
                "kind": "result",
                "step": step - 1,
                "state_id": None,
                "identity": None,
                "result_id": None,
                "revision": None,
                "status": "missing",
                "available": False,
            }
        else:
            predecessor = {
                "kind": "result",
                "step": step - 1,
                "state_id": prev["state_id"],
                "identity": prev["id"],
                "result_id": prev["id"],
                "revision": prev["revision"],
                # 结算状态仅用于展示与级联判定，不进入指纹：
                # 暂定 -> 正式不改变“状态及其身份”，依据仍有效。
                "status": prev["status"],
                "available": prev["status"] != "invalid",
            }

    # 本步要处理的入消息：指定到达步恰为本步、且所属结果未失效的消息。
    msg_rows = conn.execute(
        "SELECT m.* FROM step_messages m "
        "WHERE m.experiment_id=? AND m.receiver_partition_id=? "
        "AND m.arrive_step=? AND m.status IN ('tentative','formal') "
        "ORDER BY m.channel_id, m.channel_seq, m.id",
        (experiment_id, pid, step),
    ).fetchall()
    incoming = [
        {
            "message_id": m["id"],
            "channel_id": m["channel_id"],
            "channel_seq": m["channel_seq"],
            "sender": m["sender_name"],
            "sender_partition_id": m["sender_partition_id"],
            "receiver": m["receiver_name"],
            "content": m["content"],
            "send_step": m["send_step"],
            "arrive_step": m["arrive_step"],
            "status": m["status"],
        }
        for m in msg_rows
    ]

    ins = current_instruction_for(conn, experiment_id, pid, step)
    instruction = None
    if ins is not None:
        instruction = {
            "instruction_id": ins["id"],
            "step": ins["step"],
            "version": ins["version"],
            "content": ins["content"],
        }

    basis = {
        "step": step,
        "partition": {"partition_id": pid, "name": pname},
        "predecessor": predecessor,
        "incoming_messages": incoming,
        "instruction": instruction,
    }
    basis["basis_fingerprint"] = basis_fingerprint(basis)
    return basis


def incoming_determined(conn, experiment_id: str, partition_row, step: int):
    """所有入通道是否都已确定本步不会再新增来件。

    通道最短通行步数为 d 时，接收方第 t 步的全部来件只可能来自发送方
    第 s<=max(0,t-d) 步；发送方正式完成到该步即可确定。返回
    ``(determined, waiting_channels)``。
    """
    chans = conn.execute(
        "SELECT c.id, c.sender, c.receiver, d.min_steps "
        "FROM channels c JOIN step_channel_durations d ON d.channel_id=c.id "
        "WHERE c.experiment_id=? AND c.receiver=? ORDER BY c.seq",
        (experiment_id, partition_row["name"]),
    ).fetchall()
    waiting = []
    for c in chans:
        required = max(0, step - int(c["min_steps"]))
        sender = conn.execute(
            "SELECT id, name FROM partitions WHERE experiment_id=? AND name=?",
            (experiment_id, c["sender"]),
        ).fetchone()
        frontier = formal_frontier(conn, sender["id"])
        if required == 0 or frontier >= required:
            continue
        waiting.append({
            "channel_id": c["id"],
            "sender": c["sender"],
            "receiver": c["receiver"],
            "min_steps": int(c["min_steps"]),
            "required_sender_step": required,
            "sender_formal_frontier": frontier,
        })
    return (not waiting), waiting


# ---------------------------------------------------------------------------
# 失效 / 正式化结算（每次写事务末尾调用，单事务内收敛到不动点）
# ---------------------------------------------------------------------------


def _invalidate_result(conn, row, reason: str) -> dict:
    conn.execute(
        "UPDATE step_results SET status='invalid', invalid_reason=?, "
        "updated_at=? WHERE id=? AND status='tentative'",
        (reason, now_iso(), row["id"]),
    )
    conn.execute(
        "UPDATE step_messages SET status='stale' "
        "WHERE result_id=? AND status='tentative'",
        (row["id"],),
    )
    return {
        "result_id": row["id"],
        "partition_id": row["partition_id"],
        "step": row["step"],
        "state_id": row["state_id"],
        "reason": reason,
    }


def _formalize_result(conn, row) -> dict:
    ts = now_iso()
    conn.execute(
        "UPDATE step_results SET status='formal', formal_at=?, updated_at=? "
        "WHERE id=? AND status='tentative'",
        (ts, ts, row["id"]),
    )
    conn.execute(
        "UPDATE step_messages SET status='formal', formal_at=? "
        "WHERE result_id=? AND status='tentative'",
        (ts, row["id"]),
    )
    p = conn.execute("SELECT name FROM partitions WHERE id=?",
                     (row["partition_id"],)).fetchone()
    return {
        "result_id": row["id"],
        "partition_id": row["partition_id"],
        "partition": p["name"] if p else None,
        "step": row["step"],
        "state_id": row["state_id"],
        "formal_at": ts,
    }


def _change_reason(conn, row, canon: dict) -> str:
    """比对旧依据留存与当前规范依据，给出失效来源。"""
    try:
        stored = json.loads(row["basis_json"])
    except (ValueError, TypeError):
        return "basis_changed"
    if stored.get("instruction") != canon["instruction"]:
        return "instruction_changed"
    old_pred = stored.get("predecessor") or {}
    new_pred = canon["predecessor"]
    pred_keys = ("kind", "step", "state_id", "identity",
                 "result_id", "revision")
    if {k: old_pred.get(k) for k in pred_keys} != \
            {k: new_pred.get(k) for k in pred_keys}:
        return "predecessor_changed"
    old_ids = {m.get("message_id") for m in stored.get("incoming_messages", [])}
    new_ids = {m["message_id"] for m in canon["incoming_messages"]}
    if old_ids != new_ids or \
            any(m.get("content") != next(
                (n["content"] for n in canon["incoming_messages"]
                 if n["message_id"] == m.get("message_id")), None)
                for m in stored.get("incoming_messages", [])):
        return "incoming_changed"
    return "basis_changed"


def settle(conn, experiment_id: str):
    """把实验内所有结果推进到当前依据下的稳定状态。

    每轮按分区、按步号升序扫描：依据指纹不符或紧前步已失效的暂定结果
    置失效（其出消息 stale，同轮即可级联到更高步）；依据仍有效且满足
    正式条件的暂定结果自动正式化（正式化可解锁同分区更高步与跨分区等待，
    故多轮扫描直到没有任何状态迁移）。返回 ``(invalidated, formalized)``。
    """
    invalidated: list[dict] = []
    formalized: list[dict] = []
    partitions = list_partitions(conn, experiment_id)

    for _round in range(100000):
        progressed = False
        for p in partitions:
            rows = conn.execute(
                "SELECT * FROM step_results WHERE experiment_id=? "
                "AND partition_id=? ORDER BY step",
                (experiment_id, p["id"]),
            ).fetchall()
            status_by_step = {r["step"]: r["status"] for r in rows}
            for row in rows:
                if row["status"] != "tentative":
                    continue
                t = row["step"]
                canon = canonical_basis(
                    conn, experiment_id, partition_row=p, step=t)
                fp_ok = canon["basis_fingerprint"] == row["basis_fp"]
                tainted_prev = (
                    t >= 2 and status_by_step.get(t - 1) == "invalid"
                )
                if not fp_ok or tainted_prev:
                    if tainted_prev and fp_ok:
                        reason = "predecessor_invalidated"
                    else:
                        reason = _change_reason(conn, row, canon)
                    info = _invalidate_result(conn, row, reason)
                    info["partition"] = p["name"]
                    invalidated.append(info)
                    status_by_step[t] = "invalid"
                    progressed = True
                    continue

                # 依据仍有效：检查正式完成条件。
                prev_formal = (
                    t == 1
                    or status_by_step.get(t - 1) == "formal"
                )
                if not prev_formal:
                    continue
                determined, _waiting = incoming_determined(
                    conn, experiment_id, p, t)
                if not determined:
                    continue
                info = _formalize_result(conn, row)
                formalized.append(info)
                status_by_step[t] = "formal"
                progressed = True
        if not progressed:
            break
    return invalidated, formalized


# ---------------------------------------------------------------------------
# 启用模式与通道步数登记
# ---------------------------------------------------------------------------


def _parse_duration(value, field: str) -> int:
    if not is_real_int(value):
        step_error(400, "bad_request",
                   f"{field} 必须是正整数（最短通行步数）")
    if value < 1:
        step_error(400, "bad_request",
                   f"{field} 最短通行步数必须 >= 1，收到 {value}")
    return value


def enable_step_mode(conn, experiment_id: str, body: dict):
    if get_mode_row(conn, experiment_id) is not None:
        step_error(409, "step_mode_exists",
                  "该实验已启用步结算模式，通道最短通行步数不可重复登记")

    channels = conn.execute(
        "SELECT * FROM channels WHERE experiment_id=? ORDER BY seq, rowid",
        (experiment_id,),
    ).fetchall()
    by_id = {c["id"]: c for c in channels}

    provided: dict[str, int] = {}

    def add(cid, d, where):
        if not isinstance(cid, str) or not cid:
            step_error(400, "bad_request", f"{where} 缺少 channel_id")
        d = _parse_duration(d, f"{where}.min_steps")
        if cid in provided and provided[cid] != d:
            step_error(400, "bad_request",
                       f"通道 {cid} 的最短通行步数在请求中重复且不一致")
        provided[cid] = d

    raw_channels = body.get("channels", body.get("channel_durations"))
    if raw_channels is not None:
        if not isinstance(raw_channels, list):
            step_error(400, "bad_request", "channels 必须是数组")
        for idx, item in enumerate(raw_channels):
            if not isinstance(item, dict):
                step_error(400, "bad_request",
                           f"channels[{idx}] 必须是对象")
            cid = item.get("channel_id", item.get("channel"))
            if cid is None:
                sender = item.get("sender")
                receiver = item.get("receiver")
                match = [c for c in channels
                         if c["sender"] == sender and c["receiver"] == receiver]
                if len(match) == 1:
                    cid = match[0]["id"]
            d = item.get("min_steps", item.get("min_step",
                         item.get("duration", item.get("d",
                                  item.get("pass_steps")))))
            add(cid, d, f"channels[{idx}]")

    durations_map = body.get("durations", body.get("channel_min_steps"))
    if durations_map is not None:
        if not isinstance(durations_map, dict):
            step_error(400, "bad_request", "durations 必须是 {channel_id: 步数} 对象")
        for cid, d in durations_map.items():
            add(cid, d, f"durations[{cid}]")

    unknown = [cid for cid in provided if cid not in by_id]
    if unknown:
        step_error(404, "channel_not_found",
                   f"通道不存在或不属于该实验: {sorted(unknown)}")

    missing = [c["id"] for c in channels if c["id"] not in provided]
    extra = [cid for cid in provided if cid not in by_id]
    if missing or extra:
        step_error(
            400, "channel_durations_mismatch",
            "必须为该实验的每条单向通道登记正整数最短通行步数；"
            f"缺失通道 {missing}，多余通道 {extra}")

    ts = now_iso()
    conn.execute(
        "INSERT INTO step_mode(experiment_id, enabled_at) VALUES (?,?)",
        (experiment_id, ts),
    )
    for cid, d in provided.items():
        conn.execute(
            "INSERT INTO step_channel_durations(experiment_id, channel_id, "
            "min_steps) VALUES (?,?,?)",
            (experiment_id, cid, d),
        )
    return 201, {
        "experiment_id": experiment_id,
        "enabled": True,
        "enabled_at": ts,
        "channels": [
            {"channel_id": c["id"], "sender": c["sender"],
             "receiver": c["receiver"], "seq": c["seq"],
             "min_steps": provided[c["id"]]}
            for c in channels
        ],
    }


def mode_view(conn, experiment_id: str) -> dict:
    row = get_mode_row(conn, experiment_id)
    if row is None:
        return {"experiment_id": experiment_id, "enabled": False,
                "channels": []}
    chans = conn.execute(
        "SELECT c.id AS channel_id, c.sender, c.receiver, c.seq, "
        "d.min_steps AS min_steps "
        "FROM channels c JOIN step_channel_durations d ON d.channel_id=c.id "
        "WHERE c.experiment_id=? ORDER BY c.seq, c.rowid",
        (experiment_id,),
    ).fetchall()
    return {
        "experiment_id": experiment_id,
        "enabled": True,
        "enabled_at": row["enabled_at"],
        "channels": [dict(c) for c in chans],
    }


# ---------------------------------------------------------------------------
# 老师指令
# ---------------------------------------------------------------------------


def _instruction_dict(conn, row, *, with_lock: bool = True) -> dict:
    targets = conn.execute(
        "SELECT partition_id, partition_name, active "
        "FROM step_instruction_targets WHERE instruction_id=? "
        "ORDER BY partition_name",
        (row["id"],),
    ).fetchall()
    locked = False
    if with_lock:
        for t in targets:
            if conn.execute(
                "SELECT 1 FROM step_results WHERE partition_id=? AND step=? "
                "AND status='formal' LIMIT 1",
                (t["partition_id"], row["step"]),
            ).fetchone():
                locked = True
                break
    return {
        "instruction_id": row["id"],
        "experiment_id": row["experiment_id"],
        "step": row["step"],
        "content": row["content"],
        "version": row["version"],
        "status": row["status"],
        "targets": [
            {"partition_id": t["partition_id"], "partition": t["partition_name"],
             "active": bool(t["active"])}
            for t in targets
        ],
        "locked": locked,
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "revoked_at": row["revoked_at"],
    }


def _parse_targets(conn, experiment_id: str, body: dict) -> list[sqlite3_Row]:
    raw = body.get("targets", body.get("target_partitions",
                      body.get("instruction_targets")))
    if raw is None:
        raw = body.get("partitions")
    if not isinstance(raw, list) or not raw:
        step_error(400, "bad_request",
                   "targets 必须是非空数组（目标分区名或 {partition} 对象）")
    pnames: list[str] = []
    for idx, item in enumerate(raw):
        if isinstance(item, str):
            name = item
        elif isinstance(item, dict):
            name = item.get("partition", item.get("name",
                            item.get("partition_name", item.get("partition_id"))))
        else:
            name = None
        if not isinstance(name, str) or not name.strip():
            step_error(400, "bad_request",
                       f"targets[{idx}] 必须是分区名字符串或对象")
        name = name.strip()
        if name not in pnames:
            pnames.append(name)
    rows = [get_partition_row(conn, experiment_id, n) for n in pnames]
    return rows


def _assert_step_not_formal(conn, experiment_id: str, step: int,
                            targets: list, *, action: str,
                            code: str = "step_already_completed"):
    for p in targets:
        done = conn.execute(
            "SELECT id, state_id FROM step_results WHERE experiment_id=? "
            "AND partition_id=? AND step=? AND status='formal'",
            (experiment_id, p["id"], step),
        ).fetchone()
        if done is not None:
            step_error(
                409, code,
                f"目标分区 {p['name']} 已正式完成第 {step} 步"
                f"（状态 {done['state_id']}），不能{action}追溯影响已完成步的指令")


def create_instruction(conn, experiment_id: str, body: dict):
    require_mode(conn, experiment_id)
    step = body.get("step", body.get("step_no", body.get("at_step")))
    if not is_real_int(step) or step < 1:
        step_error(400, "bad_request",
                   "step 必须是 >=1 的整数计算步（第 0 步是起始状态）")
    content = require_text(body, "content", "text", "instruction_content")
    targets = _parse_targets(conn, experiment_id, body)

    # 一个分区同一步最多一条有效指令。
    conflict = conn.execute(
        "SELECT i.id AS instruction_id, i.step, t.partition_name "
        "FROM step_instruction_targets t "
        "JOIN step_instructions i ON i.id=t.instruction_id "
        "WHERE t.experiment_id=? AND t.step=? AND t.active=1 "
        "AND i.status='active' AND t.partition_id IN "
        "({}) LIMIT 1".format(",".join("?" for _ in targets)),
        [experiment_id, step, *[p["id"] for p in targets]],
    ).fetchone()
    if conflict is not None:
        step_error(
            409, "instruction_conflict",
            f"分区 {conflict['partition_name']} 第 {step} 步已有有效指令 "
            f"{conflict['instruction_id']}；请替换或撤销它，或改登其他步")

    # 任一目标已正式完成该步 -> 不能登记追溯指令。
    _assert_step_not_formal(conn, experiment_id, step, targets,
                            action="登记")

    ins_id = new_id("ins")
    ts = now_iso()
    conn.execute(
        "INSERT INTO step_instructions(id, experiment_id, step, content, "
        "version, status, created_at, updated_at) VALUES (?,?,?,?,1,'active',?,?)",
        (ins_id, experiment_id, step, content, ts, ts),
    )
    for p in targets:
        conn.execute(
            "INSERT INTO step_instruction_targets(instruction_id, experiment_id, "
            "step, partition_id, partition_name, active) VALUES (?,?,?,?,?,1)",
            (ins_id, experiment_id, step, p["id"], p["name"]),
        )

    # 新指令改变了该步依据：已存在的暂定结果立即失效并级联。
    invalidated, formalized = settle(conn, experiment_id)
    row = conn.execute("SELECT * FROM step_instructions WHERE id=?",
                       (ins_id,)).fetchone()
    return 201, {
        "instruction": _instruction_dict(conn, row),
        "invalidated": [
            x for x in invalidated
            if x["step"] == step or any(
                t["id"] == x["partition_id"] for t in targets)
        ],
        "settlement": {"invalidated_count": len(invalidated),
                       "formalized_count": len(formalized)},
    }


def _load_instruction(conn, ins_id: str, experiment_id: str | None):
    row = conn.execute("SELECT * FROM step_instructions WHERE id=?",
                       (ins_id,)).fetchone()
    if row is None or (experiment_id is not None
                       and row["experiment_id"] != experiment_id):
        step_error(404, "instruction_not_found", f"指令 {ins_id} 不存在")
    return row


def mutate_instruction(conn, experiment_id: str, ins_id: str,
                       action: str, body: dict):
    require_mode(conn, experiment_id)
    row = _load_instruction(conn, ins_id, experiment_id)
    targets = conn.execute(
        "SELECT p.* FROM step_instruction_targets t "
        "JOIN partitions p ON p.id=t.partition_id "
        "WHERE t.instruction_id=?", (ins_id,),
    ).fetchall()

    if action == "replace":
        content = require_text(body, "content", "text", "instruction_content")
        if row["status"] == "revoked":
            step_error(409, "instruction_revoked",
                       "指令已撤销，不能替换内容；请为该步登记新指令")
        _assert_step_not_formal(conn, row["experiment_id"], row["step"],
                                targets, action="修改",
                                code="instruction_locked")
        if content == row["content"]:
            return 200, {"instruction": _instruction_dict(conn, row),
                         "changed": False, "invalidated": [],
                         "settlement": {"invalidated_count": 0,
                                        "formalized_count": 0}}
        new_version = row["version"] + 1
        conn.execute(
            "UPDATE step_instructions SET content=?, version=?, updated_at=? "
            "WHERE id=?", (content, new_version, now_iso(), ins_id))
        invalidated, formalized = settle(conn, row["experiment_id"])
        fresh = conn.execute("SELECT * FROM step_instructions WHERE id=?",
                             (ins_id,)).fetchone()
        return 200, {
            "instruction": _instruction_dict(conn, fresh),
            "changed": True,
            "invalidated": invalidated,
            "settlement": {"invalidated_count": len(invalidated),
                           "formalized_count": len(formalized)},
        }

    if action == "revoke":
        if row["status"] == "revoked":
            return 200, {"instruction": _instruction_dict(conn, row),
                         "already_revoked": True, "invalidated": [],
                         "settlement": {"invalidated_count": 0,
                                       "formalized_count": 0}}
        _assert_step_not_formal(conn, row["experiment_id"], row["step"],
                                targets, action="撤销",
                                code="instruction_locked")
        ts = now_iso()
        conn.execute(
            "UPDATE step_instructions SET status='revoked', revoked_at=?, "
            "updated_at=? WHERE id=?", (ts, ts, ins_id))
        conn.execute(
            "UPDATE step_instruction_targets SET active=0 WHERE instruction_id=?",
            (ins_id,))
        invalidated, formalized = settle(conn, row["experiment_id"])
        fresh = conn.execute("SELECT * FROM step_instructions WHERE id=?",
                             (ins_id,)).fetchone()
        return 200, {
            "instruction": _instruction_dict(conn, fresh),
            "already_revoked": False,
            "invalidated": invalidated,
            "settlement": {"invalidated_count": len(invalidated),
                           "formalized_count": len(formalized)},
        }

    step_error(404, "not_found", f"未知指令操作 {action}")  # pragma: no cover


def mutate_instruction_global(conn, ins_id: str, action: str, body: dict):
    row = _load_instruction(conn, ins_id, None)
    return mutate_instruction(conn, row["experiment_id"], ins_id, action, body)


def _qs_first(qs: dict, *keys: str):
    if not isinstance(qs, dict):
        return None
    for key in keys:
        value = qs.get(key)
        if isinstance(value, list):
            value = value[0] if value else None
        if value is not None:
            return value
    return None


def list_instructions(conn, experiment_id: str, qs: dict) -> dict:
    require_mode(conn, experiment_id)
    step_raw = _qs_first(qs, "step")
    partition = _qs_first(qs, "partition", "partition_name", "partition_id")
    sql = "SELECT * FROM step_instructions WHERE experiment_id=?"
    args: list = [experiment_id]
    if step_raw is not None:
        try:
            step_v = int(step_raw)
        except (TypeError, ValueError):
            step_error(400, "bad_request", "step 过滤参数必须是整数")
        if step_v < 1:
            step_error(400, "bad_request", "step 过滤参数必须 >=1")
        sql += " AND step=?"
        args.append(step_v)
    with read_snapshot(conn):
        rows = conn.execute(sql + " ORDER BY step, created_at, rowid",
                            args).fetchall()
        result = [_instruction_dict(conn, r) for r in rows]
        if partition:
            result = [
                ins for ins in result
                if any(t["partition"] == partition or
                       t["partition_id"] == partition for t in ins["targets"])
            ]
        return {"experiment_id": experiment_id, "instructions": result,
                "count": len(result)}


# ---------------------------------------------------------------------------
# 进程：查依据 / 查结果 / 提交
# ---------------------------------------------------------------------------


def _grant_partition(conn, grant) -> sqlite3_Row:
    return conn.execute(
        "SELECT * FROM partitions WHERE id=?", (grant["partition_id"],)
    ).fetchone()


def basis_view(conn, grant, step: int) -> dict:
    experiment_id = grant["experiment_id"]
    require_mode(conn, experiment_id)
    if not is_real_int(step) or step < 1:
        step_error(400, "bad_request", "step 必须是 >=1 的整数计算步")

    # 只读一致性快照：一次依据查询内的多张表来自同一个读事务。
    with read_snapshot(conn):
        p = _grant_partition(conn, grant)
        basis = canonical_basis(conn, experiment_id, partition_row=p, step=step)
        row = conn.execute(
            "SELECT * FROM step_results WHERE experiment_id=? "
            "AND partition_id=? AND step=?",
            (experiment_id, p["id"], step),
        ).fetchone()
        current = None
        if row is not None:
            current = {
                "result_id": row["id"],
                "step": row["step"],
                "state_id": row["state_id"],
                "status": row["status"],
                "revision": row["revision"],
                "invalid_reason": row["invalid_reason"],
                "used_basis_fingerprint": row["basis_fp"],
                "basis_matches_current": row["basis_fp"] == basis["basis_fingerprint"],
                "submitted_at": row["submitted_at"],
                "formal_at": row["formal_at"],
                "out_messages": [
                    {
                        "message_id": m["id"],
                        "channel_id": m["channel_id"],
                        "channel_seq": m["channel_seq"],
                        "arrive_step": m["arrive_step"],
                        "content": m["content"],
                        "status": m["status"],
                    }
                    for m in conn.execute(
                        "SELECT * FROM step_messages WHERE result_id=? "
                        "AND status IN ('tentative','formal') "
                        "ORDER BY channel_seq", (row["id"],)
                    ).fetchall()
                ],
            }
        determined, waiting = incoming_determined(conn, experiment_id, p, step)
        frontier = formal_frontier(conn, p["id"])
        return {
            "partition": p["name"],
            "partition_id": p["id"],
            "experiment_id": experiment_id,
            "step": step,
            "basis": basis,
            "current_result": current,
            "settlement": {
                "partition_formal_frontier": frontier,
                "incoming_determined": determined,
                "waiting_channels": waiting,
            },
        }


def own_results_view(conn, grant) -> dict:
    experiment_id = grant["experiment_id"]
    require_mode(conn, experiment_id)
    with read_snapshot(conn):
        p = _grant_partition(conn, grant)
        rows = conn.execute(
            "SELECT * FROM step_results WHERE experiment_id=? AND partition_id=? "
            "ORDER BY step", (experiment_id, p["id"]),
        ).fetchall()
        items = []
        for r in rows:
            canon = canonical_basis(conn, experiment_id, partition_row=p,
                                    step=r["step"])
            items.append({
                "result_id": r["id"], "step": r["step"],
                "state_id": r["state_id"], "status": r["status"],
                "revision": r["revision"], "invalid_reason": r["invalid_reason"],
                "basis_matches_current": r["basis_fp"] == canon["basis_fingerprint"],
                "formal_at": r["formal_at"], "updated_at": r["updated_at"],
            })
        return {"partition": p["name"], "partition_id": p["id"],
                "formal_frontier": formal_frontier(conn, p["id"]),
                "results": items}


def _next_channel_seq(conn, channel_id: str) -> int:
    row = conn.execute(
        "SELECT COALESCE(MAX(channel_seq),0) AS m FROM step_messages "
        "WHERE channel_id=?", (channel_id,),
    ).fetchone()
    return int(row["m"]) + 1


def submit_result(conn, grant, body: dict):
    experiment_id = grant["experiment_id"]
    require_mode(conn, experiment_id)

    run = conn.execute("SELECT * FROM runs WHERE id=?",
                       (grant["run_id"],)).fetchone()
    if run is None or run["status"] != "active":
        step_error(409, "run_not_active",
                   f"运行当前状态为 {run['status'] if run else 'missing'}，"
                   "旧凭据不能再改动步结算；请用接跑后的新进程凭据")

    p = _grant_partition(conn, grant)

    step = body.get("step", body.get("step_no"))
    if not is_real_int(step) or step < 1:
        step_error(400, "bad_request",
                   "step 必须是 >=1 的整数计算步（第 0 步是起始状态）")
    state_id = body.get("new_state_id", body.get("state_id",
                        body.get("new_state")))
    if not isinstance(state_id, str) or not state_id.strip():
        step_error(400, "bad_request", "new_state_id 必须是非空字符串")
    state_id = state_id.strip()

    basis = body.get("basis")
    if not isinstance(basis, dict):
        step_error(400, "basis_required",
                   "提交必须带回 GET /process/step-basis 返回的实际使用依据 basis")
    submitted_fp = basis.get("basis_fingerprint") or body.get("basis_fingerprint") \
        or body.get("basis_fp")
    if not isinstance(submitted_fp, str) or not submitted_fp:
        step_error(400, "basis_required",
                   "依据中缺少 basis_fingerprint，请先读取当前依据并原样带回")

    # 以服务端当前规范依据为准校验实际使用依据；旧依据 / 迟到依据一律不覆盖。
    canon = canonical_basis(conn, experiment_id, partition_row=p, step=step)
    if submitted_fp != canon["basis_fingerprint"]:
        step_error(
            409, "basis_stale",
            "提交依据已过期（指令版本 / 前一步结果 / 应收消息集合已变化）；"
            "请重新读取当前依据并重算后提交，迟到的旧依据不能覆盖当前结果")

    # 紧前一步必须已有有效结果（第 1 步的第 0 步起始状态恒在）。
    if step >= 2:
        prev = conn.execute(
            "SELECT * FROM step_results WHERE experiment_id=? "
            "AND partition_id=? AND step=?",
            (experiment_id, p["id"], step - 1),
        ).fetchone()
        if prev is None:
            step_error(409, "predecessor_missing",
                       f"紧前第 {step - 1} 步尚无结果，不能先交第 {step} 步")
        if prev["status"] == "invalid":
            step_error(409, "predecessor_invalidated",
                       f"紧前第 {step - 1} 步结果已失效，请先重算该步")

    raw_msgs = body.get("out_messages", body.get("messages",
                          body.get("outputs", body.get("out"))))
    if raw_msgs is None:
        raw_msgs = []
    if not isinstance(raw_msgs, list):
        step_error(400, "bad_request", "out_messages 必须是数组")

    durations = duration_map(conn, experiment_id)
    outgoing: list[dict] = []
    for idx, item in enumerate(raw_msgs):
        if not isinstance(item, dict):
            step_error(400, "bad_request", f"out_messages[{idx}] 必须是对象")
        cid = item.get("channel_id", item.get("channel"))
        if not isinstance(cid, str) or not cid:
            step_error(400, "bad_request",
                       f"out_messages[{idx}] 缺少 channel_id")
        chan = conn.execute(
            "SELECT * FROM channels WHERE id=? AND experiment_id=?",
            (cid, experiment_id),
        ).fetchone()
        if chan is None:
            step_error(404, "channel_not_found",
                       f"通道 {cid} 不存在或不属于本实验")
        if chan["sender"] != p["name"]:
            step_error(403, "forbidden",
                       f"进程只能以所属分区 {p['name']} 的身份在其发出通道上登记消息")
        if cid not in durations:
            step_error(409, "step_mode_misconfigured",
                       f"通道 {cid} 未登记最短通行步数")
        arrive = item.get("arrive_step", item.get("arrive",
                           item.get("at_step")))
        if not is_real_int(arrive):
            step_error(400, "bad_request",
                       f"out_messages[{idx}].arrive_step 必须是整数步号")
        min_arrive = step + int(durations[cid])
        if arrive < min_arrive:
            step_error(
                400, "arrive_before_minimum",
                f"通道 {chan['sender']}->{chan['receiver']} 最短通行 "
                f"{durations[cid]} 步：发送步 {step} 的消息到达步至少为 "
                f"{min_arrive}，收到 {arrive}")
        content = item.get("content")
        if not isinstance(content, str):
            step_error(400, "bad_request",
                       f"out_messages[{idx}].content 必须是字符串")
        receiver = conn.execute(
            "SELECT id, name FROM partitions WHERE experiment_id=? AND name=?",
            (experiment_id, chan["receiver"]),
        ).fetchone()
        outgoing.append({
            "channel_id": cid, "arrive_step": arrive, "content": content,
            "receiver_id": receiver["id"], "receiver_name": receiver["name"],
        })

    ts = now_iso()
    existing = conn.execute(
        "SELECT * FROM step_results WHERE experiment_id=? "
        "AND partition_id=? AND step=?",
        (experiment_id, p["id"], step),
    ).fetchone()
    if existing is not None and existing["status"] == "formal":
        step_error(409, "step_already_formal",
                   f"第 {step} 步已正式完成，结果与出消息不可覆盖")

    if existing is None:
        result_id = new_id("sr")
        conn.execute(
            "INSERT INTO step_results(id, experiment_id, partition_id, step, "
            "state_id, basis_fp, basis_json, status, revision, "
            "submitted_run, submitted_at, updated_at) "
            "VALUES (?,?,?,?,?,?,?,'tentative',1,?,?,?)",
            (result_id, experiment_id, p["id"], step, state_id,
             canon["basis_fingerprint"],
             json.dumps(basis, ensure_ascii=False),
             grant["run_id"], ts, ts),
        )
        revision = 1
    else:
        result_id = existing["id"]
        revision = int(existing["revision"]) + 1
        conn.execute(
            "UPDATE step_results SET state_id=?, basis_fp=?, basis_json=?, "
            "status='tentative', revision=?, invalid_reason=NULL, "
            "submitted_run=?, updated_at=? WHERE id=?",
            (state_id, canon["basis_fingerprint"],
             json.dumps(basis, ensure_ascii=False), revision,
             grant["run_id"], ts, result_id),
        )
        # 旧一次提交的暂定出消息全部作废（编号保留在库中留痕）。
        conn.execute(
            "UPDATE step_messages SET status='stale' "
            "WHERE result_id=? AND status='tentative'", (result_id,))

    created_messages = []
    for m in outgoing:
        mid = new_id("sm")
        seq = _next_channel_seq(conn, m["channel_id"])
        conn.execute(
            "INSERT INTO step_messages(id, experiment_id, result_id, channel_id, "
            "channel_seq, sender_partition_id, receiver_partition_id, "
            "sender_name, receiver_name, send_step, arrive_step, content, "
            "status, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?, 'tentative',?)",
            (mid, experiment_id, result_id, m["channel_id"], seq, p["id"],
             m["receiver_id"], p["name"], m["receiver_name"], step,
             m["arrive_step"], m["content"], ts),
        )
        created_messages.append({
            "message_id": mid, "channel_id": m["channel_id"],
            "channel_seq": seq, "send_step": step,
            "arrive_step": m["arrive_step"], "content": m["content"],
            "status": "tentative",
        })

    # 同事务内收敛：失效级联 + 满足条件的结果自动正式完成。
    invalidated, formalized = settle(conn, experiment_id)

    fresh = conn.execute("SELECT * FROM step_results WHERE id=?",
                         (result_id,)).fetchone()
    live_msgs = conn.execute(
        "SELECT id, channel_id, channel_seq, send_step, arrive_step, content, "
        "status FROM step_messages WHERE result_id=? "
        "AND status IN ('tentative','formal') ORDER BY channel_seq",
        (result_id,),
    ).fetchall()
    return 201, {
        "result_id": result_id,
        "partition": p["name"],
        "step": step,
        "state_id": fresh["state_id"],
        "revision": fresh["revision"],
        "status": fresh["status"],
        "invalid_reason": fresh["invalid_reason"],
        "messages": [
            {"message_id": m["id"], "channel_id": m["channel_id"],
             "channel_seq": m["channel_seq"], "send_step": m["send_step"],
             "arrive_step": m["arrive_step"], "content": m["content"],
             "status": m["status"]}
            for m in live_msgs
        ],
        "submitted_messages": created_messages,
        "settlement": {
            "invalidated": invalidated,
            "formalized": formalized,
        },
    }


# ---------------------------------------------------------------------------
# 老师进度总览
# ---------------------------------------------------------------------------


def progress_view(conn, experiment_id: str, qs: dict | None = None) -> dict:
    require_mode(conn, experiment_id)
    qs = qs or {}
    filt = _qs_first(qs, "partition", "partition_name", "partition_id")
    parts = list_partitions(conn, experiment_id)
    if filt:
        parts = [p for p in parts if p["name"] == filt or p["id"] == filt]
        if not parts:
            step_error(404, "partition_not_found", f"分区 {filt} 不存在")

    out_parts = []
    with read_snapshot(conn):
        for p in parts:
            rows = conn.execute(
                "SELECT * FROM step_results WHERE experiment_id=? "
                "AND partition_id=? ORDER BY step",
                (experiment_id, p["id"]),
            ).fetchall()
            formal_steps, tentative_results, invalid_results = [], [], []
            for r in rows:
                base = {
                    "result_id": r["id"], "step": r["step"],
                    "state_id": r["state_id"], "revision": r["revision"],
                    "updated_at": r["updated_at"],
                }
                if r["status"] == "formal":
                    try:
                        used_basis = json.loads(r["basis_json"])
                    except (ValueError, TypeError):
                        used_basis = {}
                    msgs = conn.execute(
                        "SELECT id, channel_id, channel_seq, arrive_step, content "
                        "FROM step_messages WHERE result_id=? AND status='formal' "
                        "ORDER BY channel_seq", (r["id"],),
                    ).fetchall()
                    formal_steps.append({
                        **base,
                        "completed_at": r["formal_at"],
                        "instruction": used_basis.get("instruction"),
                        "out_messages": [dict(m) for m in msgs],
                    })
                elif r["status"] == "tentative":
                    tentative_results.append({
                        **base, "basis_matches_current":
                            r["basis_fp"] == canonical_basis(
                                conn, experiment_id, partition_row=p,
                                step=r["step"])["basis_fingerprint"],
                    })
                else:
                    invalid_results.append({**base, "invalid_reason": r["invalid_reason"]})
            out_parts.append({
                "partition": p["name"],
                "partition_id": p["id"],
                "initial_state": p["initial_state"],
                "formal_frontier": formal_frontier(conn, p["id"]),
                "formal_steps": formal_steps,
                "tentative_results": tentative_results,
                "invalid_results": invalid_results,
            })
    return {"experiment_id": experiment_id, "partitions": out_parts}


def overview_view(conn, experiment_id: str, qs: dict | None = None) -> dict:
    mode = mode_view(conn, experiment_id)
    instructions = list_instructions(conn, experiment_id, qs or {})
    progress = progress_view(conn, experiment_id, qs or {})
    return {"mode": mode, "instructions": instructions["instructions"],
            "progress": progress["partitions"]}


# ---------------------------------------------------------------------------
# 暂停 / 接跑快照
# ---------------------------------------------------------------------------


def pause_step_run(conn, run) -> dict:
    experiment_id = run["experiment_id"]
    require_mode(conn, experiment_id)
    # 暂停前先结算到稳定状态，快照反映一次完整办理后的进度。
    invalidated, formalized = settle(conn, experiment_id)

    parts = list_partitions(conn, experiment_id)
    formal_progress = []
    recovery = []
    for p in parts:
        frontier = formal_frontier(conn, p["id"])
        if frontier >= 1:
            r = conn.execute(
                "SELECT * FROM step_results WHERE partition_id=? AND step=? "
                "AND status='formal'", (p["id"], frontier),
            ).fetchone()
            item = {
                "partition": p["name"], "partition_id": p["id"],
                "step": frontier, "state_id": r["state_id"],
                "result_id": r["id"], "completed_at": r["formal_at"],
            }
            state_label = r["state_id"]
        else:
            item = {
                "partition": p["name"], "partition_id": p["id"],
                "step": 0, "state_id": p["initial_state"], "result_id": None,
                "completed_at": None,
            }
            state_label = p["initial_state"]
        formal_progress.append(item)
        recovery.append({"partition": p["name"], "partition_id": p["id"],
                         "formal_step": frontier, "state_label": state_label})
        # 复用既有接跑机制：新运行第 0 号检查点使用该恢复状态。
        conn.execute(
            "INSERT INTO pause_results(run_id, partition_id, cutoff_seq, "
            "state_label) VALUES (?,?,?,?)",
            (run["id"], p["id"], frontier, state_label),
        )

    ins_rows = conn.execute(
        "SELECT * FROM step_instructions WHERE experiment_id=? "
        "ORDER BY step, created_at, rowid", (experiment_id,),
    ).fetchall()
    instructions = [_instruction_dict(conn, r) for r in ins_rows]

    # 已正式发送、但接收方到达步尚未正式完成的消息（沿用原编号）。
    pending = conn.execute(
        "SELECT m.* FROM step_messages m "
        "WHERE m.experiment_id=? AND m.status='formal' "
        "AND m.arrive_step > COALESCE("
        "  (SELECT MAX(r.step) FROM step_results r "
        "   WHERE r.partition_id=m.receiver_partition_id "
        "   AND r.status='formal'), 0) "
        "ORDER BY m.arrive_step, m.channel_id, m.channel_seq",
        (experiment_id,),
    ).fetchall()
    pending_messages = [
        {"message_id": m["id"], "channel_id": m["channel_id"],
         "channel_seq": m["channel_seq"], "sender": m["sender_name"],
         "receiver": m["receiver_name"], "send_step": m["send_step"],
         "arrive_step": m["arrive_step"], "content": m["content"]}
        for m in pending
    ]

    ts = now_iso()
    conn.execute(
        "INSERT INTO step_pause_snapshots(run_id, experiment_id, paused_at, "
        "formal_progress_json, instructions_json, pending_messages_json) "
        "VALUES (?,?,?,?,?,?)",
        (run["id"], experiment_id, ts,
         json.dumps(formal_progress, ensure_ascii=False),
         json.dumps(instructions, ensure_ascii=False),
         json.dumps(pending_messages, ensure_ascii=False)),
    )
    conn.execute("UPDATE runs SET status='paused', paused_at=? WHERE id=?",
                 (ts, run["id"]))

    return {
        "mode": "step",
        "run_id": run["id"],
        "status": "paused",
        "paused_at": ts,
        "formal_progress": formal_progress,
        "recovery": recovery,
        "instructions": instructions,
        "pending_messages": pending_messages,
        "counts": {
            "partitions": len(parts),
            "instructions": len(instructions),
            "active_instructions": sum(1 for i in instructions
                                       if i["status"] == "active"),
            "pending_messages": len(pending_messages),
            "settled_formalized": len(formalized),
            "settled_invalidated": len(invalidated),
        },
    }


def pause_snapshot_view(conn, run) -> dict:
    snap = conn.execute(
        "SELECT * FROM step_pause_snapshots WHERE run_id=?", (run["id"],)
    ).fetchone()
    if snap is None:
        step_error(409, "pause_snapshot_missing",
                   "该运行没有步模式暂停快照（可能使用旧版暂停算法）")
    return {
        "mode": "step",
        "run_id": run["id"],
        "status": run["status"],
        "paused_at": snap["paused_at"],
        "formal_progress": json.loads(snap["formal_progress_json"]),
        "instructions": json.loads(snap["instructions_json"]),
        "pending_messages": json.loads(snap["pending_messages_json"]),
    }
