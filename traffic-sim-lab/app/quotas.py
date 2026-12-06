"""自习机时授权与核销（study-hour quota settlement）。

模型
====
* 一笔**拨款**（``quota_allocations``）有：可使用的小组名单、按机房时钟计算的
  有效区间 ``[start_minute, end_minute)``（左闭右开）与非负整数机时总额。
* 一次**自习运行**（``study_runs``，复用 runs/grants 机位授予）登记小组、起始
  分钟与截止分钟；从起始分钟到截止分钟，每台已授予机器每分钟消耗 1 个单位。
* 开跑 / 接跑时只做**覆盖方案校验**并落 ``quota_reservations``（尚未发生的
  预留）；时钟推进时把实际发生的机时写入 ``quota_usage``（核销）并删除对应
  预留。已核销用量不可撤回、不可改挂到其他拨款。
* 一笔运行的机时可分摊给多笔拨款；尚未用到的预留允许在合法来源之间重新安排，
  因此每次校验都从“已核销用量 + 全部剩余需求”重新求一个完整可行方案。

所有函数都在 server 的 ``BEGIN IMMEDIATE`` 写事务内调用，SQLite 单写者保证
并发请求对应某个完整办理顺序；全部状态落库，重启后可继续核销。
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

# ---------------------------------------------------------------------------
# 错误与工具
# ---------------------------------------------------------------------------


class QuotaError(Exception):
    """机时业务错误；由 server.Handler 翻译成统一的 ``{error,message}`` 响应。"""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


def quota_error(status: int, code: str, message: str) -> None:
    raise QuotaError(status, code, message)


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:16]}"


def is_real_int(value) -> bool:
    """JSON 布尔不是整数（``bool`` 是 ``int`` 子类，需显式排除）。"""
    return isinstance(value, int) and not isinstance(value, bool)


# ---------------------------------------------------------------------------
# 数据库结构（由 server.configure 与既有 SCHEMA 一起 executescript）
# ---------------------------------------------------------------------------

QUOTA_SCHEMA = r"""
-- 自习机时拨款：小组名单 + 机房时钟有效区间 [start_minute, end_minute) + 总额。
CREATE TABLE IF NOT EXISTS quota_allocations (
    id            TEXT PRIMARY KEY,
    name          TEXT NOT NULL DEFAULT '',
    start_minute  INTEGER NOT NULL CHECK(start_minute >= 0),
    end_minute    INTEGER NOT NULL,
    total_minutes INTEGER NOT NULL CHECK(total_minutes >= 0),
    note          TEXT NOT NULL DEFAULT '',
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL,
    CHECK(end_minute > start_minute)
);

-- 拨款可使用的小组名单（一笔拨款可服务多个小组）。
CREATE TABLE IF NOT EXISTS quota_groups (
    allocation_id TEXT NOT NULL REFERENCES quota_allocations(id) ON DELETE CASCADE,
    group_id      TEXT NOT NULL,
    PRIMARY KEY (allocation_id, group_id)
);
CREATE INDEX IF NOT EXISTS idx_qg_group ON quota_groups(group_id);

-- 自习运行：复用 runs/grants 的机位授予，额外记录小组、授权区间与计费终点。
-- billing_end_minute 初始等于 deadline；提前暂停时收缩到暂停分钟。
CREATE TABLE IF NOT EXISTS study_runs (
    run_id            TEXT PRIMARY KEY REFERENCES runs(id),
    experiment_id     TEXT NOT NULL REFERENCES experiments(id),
    group_id          TEXT NOT NULL,
    start_minute      INTEGER NOT NULL,
    deadline_minute   INTEGER NOT NULL,
    billing_end_minute INTEGER NOT NULL,
    paused_minute     INTEGER,
    created_at        TEXT NOT NULL,
    CHECK(deadline_minute > start_minute),
    CHECK(billing_end_minute >= start_minute),
    CHECK(billing_end_minute <= deadline_minute)
);
CREATE INDEX IF NOT EXISTS idx_study_exp ON study_runs(experiment_id);
CREATE INDEX IF NOT EXISTS idx_study_group ON study_runs(group_id);

-- 尚未发生的机时预留（覆盖方案的落库形态）：(拨款, 运行, 分钟) -> 机器分钟数。
CREATE TABLE IF NOT EXISTS quota_reservations (
    id            TEXT PRIMARY KEY,
    allocation_id TEXT NOT NULL REFERENCES quota_allocations(id),
    run_id        TEXT NOT NULL REFERENCES runs(id),
    minute        INTEGER NOT NULL CHECK(minute >= 0),
    units         INTEGER NOT NULL CHECK(units >= 1),
    UNIQUE(allocation_id, run_id, minute)
);
CREATE INDEX IF NOT EXISTS idx_qr_run ON quota_reservations(run_id);
CREATE INDEX IF NOT EXISTS idx_qr_allocation ON quota_reservations(allocation_id);
CREATE INDEX IF NOT EXISTS idx_qr_minute ON quota_reservations(minute);

-- 已实际发生并核销的机时：时钟推进时按 (拨款, 运行, 分钟) 登记，只增不改。
CREATE TABLE IF NOT EXISTS quota_usage (
    id            TEXT PRIMARY KEY,
    allocation_id TEXT NOT NULL REFERENCES quota_allocations(id),
    run_id        TEXT NOT NULL REFERENCES runs(id),
    minute        INTEGER NOT NULL CHECK(minute >= 0),
    units         INTEGER NOT NULL CHECK(units >= 1),
    created_at    TEXT NOT NULL,
    UNIQUE(allocation_id, run_id, minute)
);
CREATE INDEX IF NOT EXISTS idx_qu_run ON quota_usage(run_id);
CREATE INDEX IF NOT EXISTS idx_qu_allocation ON quota_usage(allocation_id);
"""


# ---------------------------------------------------------------------------
# 读取辅助
# ---------------------------------------------------------------------------


def _load_allocations(conn) -> dict[str, dict]:
    allocs: dict[str, dict] = {}
    for r in conn.execute("SELECT * FROM quota_allocations").fetchall():
        allocs[r["id"]] = {
            "id": r["id"], "name": r["name"],
            "start": r["start_minute"], "end": r["end_minute"],
            "total": r["total_minutes"], "note": r["note"],
            "groups": {
                g["group_id"]
                for g in conn.execute(
                    "SELECT group_id FROM quota_groups WHERE allocation_id=?",
                    (r["id"],),
                ).fetchall()
            },
        }
    return allocs


def _used_totals(conn) -> dict[str, int]:
    return {
        r["allocation_id"]: int(r["u"])
        for r in conn.execute(
            "SELECT allocation_id, SUM(units) AS u FROM quota_usage GROUP BY allocation_id"
        ).fetchall()
    }


def _existing_demand(conn) -> list[tuple[int, str, str, int]]:
    """现有预留构成的逐分钟需求：(minute, run_id, group_id, units)。"""
    rows = conn.execute(
        "SELECT qr.minute AS minute, qr.run_id AS run_id, "
        "       sr.group_id AS group_id, SUM(qr.units) AS units "
        "FROM quota_reservations qr "
        "JOIN study_runs sr ON sr.run_id = qr.run_id "
        "GROUP BY qr.minute, qr.run_id "
        "ORDER BY qr.minute, qr.run_id"
    ).fetchall()
    return [(r["minute"], r["run_id"], r["group_id"], int(r["units"])) for r in rows]


def _compress_minutes(minutes: list[int]) -> list[list[int]]:
    """把分钟列表压成连续的 [起, 止) 区间列表。"""
    out: list[list[int]] = []
    for m in sorted(minutes):
        if out and m == out[-1][1]:
            out[-1][1] = m + 1
        else:
            out.append([m, m + 1])
    return out


# ---------------------------------------------------------------------------
# 覆盖方案求解（带容量的二分运输问题：Dinic 最大流，完整可行）
# ---------------------------------------------------------------------------


class _Edge:
    __slots__ = ("to", "rev", "cap")

    def __init__(self, to: int, rev: int, cap: int):
        self.to = to
        self.rev = rev
        self.cap = cap


class _Dinic:
    """整数容量最大流（标准库实现）。边按插入顺序遍历，方案确定性可复跑。"""

    def __init__(self, n: int):
        self.g = [[] for _ in range(n)]
        self.level = [-1] * n
        self.it = [0] * n

    def add_edge(self, fr: int, to: int, cap: int) -> None:
        self.g[fr].append(_Edge(to, len(self.g[to]), cap))
        self.g[to].append(_Edge(fr, len(self.g[fr]) - 1, 0))

    def _bfs(self, s: int, t: int) -> bool:
        self.level = [-1] * len(self.g)
        self.level[s] = 0
        queue = [s]
        head = 0
        while head < len(queue):
            v = queue[head]
            head += 1
            for e in self.g[v]:
                if e.cap > 0 and self.level[e.to] < 0:
                    self.level[e.to] = self.level[v] + 1
                    queue.append(e.to)
        return self.level[t] >= 0

    def _dfs(self, v: int, t: int, f: int) -> int:
        if v == t:
            return f
        while self.it[v] < len(self.g[v]):
            e = self.g[v][self.it[v]]
            if e.cap > 0 and self.level[e.to] == self.level[v] + 1:
                d = self._dfs(e.to, t, min(f, e.cap))
                if d > 0:
                    e.cap -= d
                    self.g[e.to][e.rev].cap += d
                    return d
            self.it[v] += 1
        return 0

    def max_flow(self, s: int, t: int) -> int:
        flow = 0
        inf = 10 ** 18
        while self._bfs(s, t):
            self.it = [0] * len(self.g)
            while True:
                f = self._dfs(s, t, inf)
                if f == 0:
                    break
                flow += f
        return flow


def _eligible_sorted(allocations: dict[str, dict], group_id: str,
                     minute: int) -> list[dict]:
    """该 (小组, 分钟) 可用的拨款，按（到期, 生效, id）确定性排序。"""
    eligible = [
        a for a in allocations.values()
        if group_id in a["groups"] and a["start"] <= minute < a["end"]
    ]
    eligible.sort(key=lambda a: (a["end"], a["start"], a["id"]))
    return eligible


def solve_coverage(demands: list[tuple[int, str, str, int]],
                   allocations: dict[str, dict],
                   used_totals: dict[str, int],
                   totals_override: dict[str, int] | None = None
                   ) -> dict[tuple[str, int], list[tuple[str, int]]] | None:
    """对逐分钟需求求一个完整可行的分笔扣款方案（最大流，保证完整性）。

    ``demands`` 元素为 ``(minute, run_id, group_id, units)``；同一运行在同一
    分钟的需求应已合并。可行性条件：

    * 拨款区间覆盖该分钟（``start <= minute < end``）且拨款名单含该小组；
    * 拨款在整个时间轴上的累计承担（已核销 + 本方案分摊）不超过总额。

    这是一个二分运输问题：左侧需求格 ``(运行, 分钟)``、右侧拨款，边表示
    “该格可由该拨款承担”，拨款剩余总额为供应容量。最大流等于总需求当且仅当
    存在可行覆盖；整数容量保证得到整数分笔方案。边按最早到期优先的顺序插入，
    输出在可行解中保持确定性。

    成功返回 ``{(run_id, minute): [(allocation_id, units), ...]}``，无解返回
    ``None``。
    """
    totals_override = totals_override or {}
    if not demands:
        return {}

    cells = sorted({(run_id, minute) for minute, run_id, _g, _u in demands})
    cell_index = {key: i for i, key in enumerate(cells)}
    demand_of = {
        (run_id, minute): units
        for minute, run_id, _g, units in demands
    }
    group_of = {
        (run_id, minute): group_id
        for minute, run_id, group_id, _u in demands
    }
    alloc_ids = sorted(allocations)
    alloc_index = {aid: i for i, aid in enumerate(alloc_ids)}

    n_cell = len(cells)
    n_alloc = len(alloc_ids)
    source = n_cell + n_alloc
    sink = source + 1
    dinic = _Dinic(sink + 1)

    total_demand = 0
    # 源点 -> 需求格，容量为该格机器分钟数。
    for key in cells:
        idx = cell_index[key]
        d = demand_of[key]
        total_demand += d
        dinic.add_edge(source, idx, d)

    # 需求格 -> 拨款节点：同一拨款的全部边汇入同一个节点，使其共享拨款容量；
    # 每个需求格的边按（到期, 生效, id）顺序插入，决定确定性的首解偏好。
    for key in cells:
        run_id, minute = key
        idx = cell_index[key]
        for a in _eligible_sorted(allocations, group_of[key], minute):
            to = n_cell + alloc_index[a["id"]]
            dinic.add_edge(idx, to, demand_of[key])

    # 拨款节点 -> 汇点，容量为总额减去已核销用量（可用调整后的总额覆盖）。
    for aid in alloc_ids:
        total = totals_override.get(aid, allocations[aid]["total"])
        free = total - used_totals.get(aid, 0)
        if free < 0:
            return None  # 已核销超过新总额，直接无解
        dinic.add_edge(n_cell + alloc_index[aid], sink, free)

    if dinic.max_flow(source, sink) != total_demand:
        return None

    plan: dict[tuple[str, int], list[tuple[str, int]]] = {}
    # 流量从正向边的反边容量读出；按拨款归集每个需求格的实际承担。
    for idx, key in enumerate(cells):
        for e in dinic.g[idx]:
            if e.to < n_cell or e.to >= source:
                continue  # 只看需求格 -> 拨款节点的边
            used = dinic.g[e.to][e.rev].cap
            if used > 0:
                aid = alloc_ids[e.to - n_cell]
                plan.setdefault(key, []).append((aid, used))
        plan.setdefault(key, []).sort(key=lambda x: x[0])
    return plan


def solve_for_new_run(conn, group_id: str, start_minute: int,
                      end_minute: int, units_per_minute: int,
                      candidate_key: str = "__new__"
                      ) -> dict[tuple[str, int], list[tuple[str, int]]]:
    """校验新自习运行（含全部在途自习运行）可被全额覆盖。

    成功返回**完整方案**（含既有运行被重新安排后的预留），键为
    ``(run_id, minute)``、候选运行用 ``candidate_key`` 占位；无解抛
    :class:`QuotaError`（409），不做任何写入。

    尚未用到的额度允许在合法来源之间重新安排，因此每次都对“已核销用量 +
    全部剩余需求（含本次）”整体求解，落库时用本方案整体替换旧预留，
    已核销的 ``quota_usage`` 不动。
    """
    allocations = _load_allocations(conn)
    if not any(group_id in a["groups"] for a in allocations.values()):
        quota_error(
            409, "quota_insufficient_coverage",
            f"小组 {group_id} 没有任何可用拨款，无法覆盖自习运行")
    demands = _existing_demand(conn)
    for minute in range(start_minute, end_minute):
        demands.append((minute, candidate_key, group_id, units_per_minute))
    plan = solve_coverage(demands, allocations, _used_totals(conn))
    if plan is None:
        quota_error(
            409, "quota_insufficient_coverage",
            f"小组 {group_id} 在 [{start_minute},{end_minute}) 的机时需求"
            "无法被现有拨款（区间 / 名单 / 余额）全额覆盖，拒绝开跑")
    return plan


def check_adjust_feasible(conn, totals_override: dict[str, int]
                          ) -> dict[tuple[str, int], list[tuple[str, int]]]:
    """调整总额后，全部剩余预留（已核销用量不动）仍须可兑现。

    成功返回新的完整预留方案（调用方据此整体替换旧预留）；无解抛 409。
    """
    allocations = _load_allocations(conn)
    used_totals = _used_totals(conn)
    for allocation_id, new_total in totals_override.items():
        if new_total < used_totals.get(allocation_id, 0):
            quota_error(
                409, "quota_total_below_used",
                "新总额不能低于该拨款已核销的机时（已用额度不能撤回）")
    plan = solve_coverage(_existing_demand(conn), allocations,
                          used_totals, totals_override)
    if plan is None:
        quota_error(
            409, "quota_adjust_conflict",
            "调整后的拨款总额无法继续兑现全部在途自习运行的机时承诺，拒绝此次变更")
    return plan


def replace_reservations(conn, plan: dict[tuple[str, int], list[tuple[str, int]]],
                         run_id_map: dict[str, str]) -> None:
    """用完整方案整体替换尚未发生的预留（已核销用量不受影响）。

    ``run_id_map`` 把方案里的占位运行号（如候选 ``__new__``）映射为真实
    run_id；其余键即真实 run_id，原样保留。
    """
    conn.execute("DELETE FROM quota_reservations")
    for (key_run, minute), splits in plan.items():
        real_run = run_id_map.get(key_run, key_run)
        for allocation_id, units in splits:
            conn.execute(
                "INSERT INTO quota_reservations(id, allocation_id, run_id, "
                "minute, units) VALUES (?,?,?,?,?)",
                (new_id("qr"), allocation_id, real_run, minute, units),
            )


# ---------------------------------------------------------------------------
# 写入：登记拨款 / 调整总额 / 预留 / 暂停 / 时钟核销
# ---------------------------------------------------------------------------


def register_allocation(conn, body: dict) -> dict:
    name = body.get("name", "")
    if not isinstance(name, str):
        quota_error(400, "bad_request", "name 必须是字符串")
    note = body.get("note", "")
    if not isinstance(note, str):
        quota_error(400, "bad_request", "note 必须是字符串")

    groups_raw = body.get("groups", body.get("group_ids", body.get("group_id")))
    if isinstance(groups_raw, str):
        groups_raw = [groups_raw]
    if not isinstance(groups_raw, list) or not groups_raw:
        quota_error(400, "bad_request",
                    "groups 必须是非空数组（或用 group_id 传单个小组）")
    groups: list[str] = []
    for g in groups_raw:
        if not isinstance(g, str) or not g.strip():
            quota_error(400, "bad_request", "小组名必须是非空字符串")
        g = g.strip()
        if g not in groups:
            groups.append(g)

    start_v = body.get("start", body.get("start_minute"))
    end_v = body.get("end", body.get("end_minute"))
    if not is_real_int(start_v) or not is_real_int(end_v):
        quota_error(400, "bad_request", "start / end 必须是整数分钟")
    if start_v < 0:
        quota_error(400, "bad_request", "start 不能为负")
    if end_v <= start_v:
        quota_error(400, "bad_request", "有效区间为左闭右开，必须 end > start")

    total = body.get("total_minutes", body.get("total", body.get("amount")))
    if not is_real_int(total) or total < 0:
        quota_error(400, "bad_request", "total_minutes 必须是非负整数")

    allocation_id = new_id("qa")
    ts = now_iso()
    conn.execute(
        "INSERT INTO quota_allocations(id, name, start_minute, end_minute, "
        "total_minutes, note, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?)",
        (allocation_id, name, start_v, end_v, total, note, ts, ts),
    )
    for g in groups:
        conn.execute(
            "INSERT INTO quota_groups(allocation_id, group_id) VALUES (?,?)",
            (allocation_id, g),
        )
    return allocation_view(conn, allocation_id)


def adjust_allocation(conn, allocation_id: str, body: dict) -> dict:
    row = conn.execute(
        "SELECT * FROM quota_allocations WHERE id=?", (allocation_id,)
    ).fetchone()
    if row is None:
        quota_error(404, "quota_not_found", "拨款不存在")
    total = body.get("total_minutes", body.get("total", body.get("amount")))
    if not is_real_int(total) or total < 0:
        quota_error(400, "bad_request", "total_minutes 必须是非负整数")
    if total == row["total_minutes"]:
        return allocation_view(conn, allocation_id)
    # 先在旧库状态上校验新总额能否保住全部承诺，失败则不落库。
    plan = check_adjust_feasible(conn, {allocation_id: total})
    conn.execute(
        "UPDATE quota_allocations SET total_minutes=?, updated_at=? WHERE id=?",
        (total, now_iso(), allocation_id),
    )
    # 按新总额整体重排尚未发生的预留（已核销用量保持不动）。
    replace_reservations(conn, plan, {})
    return allocation_view(conn, allocation_id)


def insert_study_run(conn, run_id: str, experiment_id: str, group_id: str,
                     start_minute: int, deadline_minute: int,
                     full_plan: dict, candidate_key: str = "__new__") -> None:
    """落自习运行记录，并用整体覆盖方案替换全部预留（同一事务内调用）。

    ``full_plan`` 是 :func:`solve_for_new_run` 的返回值，其中候选运行以
    ``candidate_key`` 占位、既有运行用真实 run_id；落库时映射为真实 run_id。
    已核销的 ``quota_usage`` 不受影响。
    """
    conn.execute(
        "INSERT INTO study_runs(run_id, experiment_id, group_id, start_minute, "
        "deadline_minute, billing_end_minute, created_at) "
        "VALUES (?,?,?,?,?,?,?)",
        (run_id, experiment_id, group_id, start_minute, deadline_minute,
         deadline_minute, now_iso()),
    )
    replace_reservations(conn, full_plan, {candidate_key: run_id})


def note_run_paused(conn, run_id: str, pause_minute: int) -> dict:
    """手动提前暂停：从暂停分钟起停止计费，删除其后的全部预留。

    返回计费小结（非自习运行返回空 dict）。
    """
    sr = conn.execute("SELECT * FROM study_runs WHERE run_id=?",
                      (run_id,)).fetchone()
    if sr is None:
        return {}
    billing_end = min(sr["deadline_minute"], pause_minute)
    if billing_end < sr["start_minute"]:
        billing_end = sr["start_minute"]
    conn.execute(
        "UPDATE study_runs SET billing_end_minute=?, paused_minute=? WHERE run_id=?",
        (billing_end, pause_minute, run_id),
    )
    conn.execute(
        "DELETE FROM quota_reservations WHERE run_id=? AND minute>=?",
        (run_id, billing_end),
    )
    return {
        "run_id": run_id,
        "billing_end_minute": billing_end,
        "deadline_minute": sr["deadline_minute"],
        "stopped_early": pause_minute < sr["deadline_minute"],
        **study_usage_summary(conn, run_id),
    }


def settle_clock(conn, prev_minute: int, new_minute: int, pause_callback) -> dict:
    """时钟从 prev 推进到 new 后的核销与截止暂停。

    * 把每个在途自习运行在 ``(prev, new]`` 内实际发生的分钟按预留登记到
      ``quota_usage``，并删除对应预留；各运行最多只计到自己的截止分钟。
    * 越过截止分钟的运行由 ``pause_callback(run_row)`` 按既有规则暂停
      （保存接跑进度），暂停分钟即截止分钟，其后不再有机时。
    """
    settled_out: list[dict] = []
    paused_out: list[dict] = []

    active = conn.execute(
        "SELECT sr.*, r.status AS run_status FROM study_runs sr "
        "JOIN runs r ON r.id = sr.run_id "
        "WHERE r.status='active' ORDER BY sr.run_id"
    ).fetchall()

    for sr in active:
        run_id = sr["run_id"]
        lo = max(prev_minute, sr["start_minute"])
        hi = min(new_minute, sr["billing_end_minute"])
        deductions: dict[str, int] = {}
        if lo < hi:
            rows = conn.execute(
                "SELECT * FROM quota_reservations "
                "WHERE run_id=? AND minute>=? AND minute<? "
                "ORDER BY minute, allocation_id",
                (run_id, lo, hi),
            ).fetchall()
            # 不变量：每个计费分钟的预留总量等于该运行授予机器数。
            per_minute: dict[int, int] = {}
            for r in rows:
                per_minute[r["minute"]] = per_minute.get(r["minute"], 0) + r["units"]
            grant_count = conn.execute(
                "SELECT COUNT(*) AS c FROM grants WHERE run_id=?", (run_id,)
            ).fetchone()["c"]
            for minute, total in sorted(per_minute.items()):
                if total != grant_count:
                    quota_error(
                        500, "internal_error",
                        f"自习运行 {run_id} 在分钟 {minute} 的预留 {total} "
                        f"与授予机器数 {grant_count} 不一致")
            ts = now_iso()
            for r in rows:
                conn.execute(
                    "INSERT INTO quota_usage(id, allocation_id, run_id, minute, "
                    "units, created_at) VALUES (?,?,?,?,?,?)",
                    (new_id("qu"), r["allocation_id"], run_id,
                     r["minute"], r["units"], ts),
                )
                deductions[r["allocation_id"]] = \
                    deductions.get(r["allocation_id"], 0) + r["units"]
            conn.execute(
                "DELETE FROM quota_reservations WHERE run_id=? AND minute>=? AND minute<?",
                (run_id, lo, hi),
            )
            settled_out.append({
                "run_id": run_id,
                "from_minute": lo, "to_minute": hi,
                "machine_minutes": sum(per_minute.values()),
                "deductions": [
                    {"allocation_id": a, "units": u}
                    for a, u in sorted(deductions.items())
                ],
            })

        # 到达截止分钟：按现有规则暂停，保存接跑进度；只用到自己的截止分钟。
        if sr["billing_end_minute"] <= new_minute:
            run = conn.execute("SELECT * FROM runs WHERE id=?",
                               (run_id,)).fetchone()
            pause_receipt = pause_callback(conn, run, sr["billing_end_minute"])
            conn.execute(
                "DELETE FROM quota_reservations WHERE run_id=? AND minute>=?",
                (run_id, sr["billing_end_minute"]),
            )
            paused_out.append({
                "run_id": run_id,
                "paused_at_minute": sr["billing_end_minute"],
                "deadline_minute": sr["deadline_minute"],
                "pause": pause_receipt,
            })

    return {"settled": settled_out, "auto_paused": paused_out}


# ---------------------------------------------------------------------------
# 查询视图
# ---------------------------------------------------------------------------


def allocation_view(conn, allocation_id: str) -> dict:
    r = conn.execute("SELECT * FROM quota_allocations WHERE id=?",
                     (allocation_id,)).fetchone()
    if r is None:
        quota_error(404, "quota_not_found", "拨款不存在")
    groups = [
        g["group_id"] for g in conn.execute(
            "SELECT group_id FROM quota_groups WHERE allocation_id=? ORDER BY group_id",
            (allocation_id,),
        ).fetchall()
    ]
    used = conn.execute(
        "SELECT COALESCE(SUM(units),0) AS u FROM quota_usage WHERE allocation_id=?",
        (allocation_id,),
    ).fetchone()["u"]
    reserved = conn.execute(
        "SELECT COALESCE(SUM(units),0) AS u FROM quota_reservations "
        "WHERE allocation_id=?", (allocation_id,),
    ).fetchone()["u"]
    return {
        "allocation_id": r["id"], "name": r["name"],
        "groups": groups,
        "start_minute": r["start_minute"], "end_minute": r["end_minute"],
        "interval": [r["start_minute"], r["end_minute"]],
        "total_minutes": r["total_minutes"],
        "used_minutes": int(used),
        "reserved_minutes": int(reserved),
        "available_minutes": r["total_minutes"] - int(used) - int(reserved),
        "note": r["note"],
        "created_at": r["created_at"], "updated_at": r["updated_at"],
    }


def list_allocations(conn, group_id: str | None = None) -> list[dict]:
    if group_id:
        rows = conn.execute(
            "SELECT qa.id FROM quota_allocations qa "
            "JOIN quota_groups qg ON qg.allocation_id = qa.id "
            "WHERE qg.group_id=? ORDER BY qa.start_minute, qa.id",
            (group_id,),
        ).fetchall()
    else:
        rows = conn.execute(
            "SELECT id FROM quota_allocations ORDER BY start_minute, id"
        ).fetchall()
    return [allocation_view(conn, r["id"]) for r in rows]


def study_usage_summary(conn, run_id: str) -> dict:
    """实际用量与分笔扣款（已核销部分）。"""
    rows = conn.execute(
        "SELECT allocation_id, SUM(units) AS units, "
        "       GROUP_CONCAT(minute) AS minutes "
        "FROM quota_usage WHERE run_id=? GROUP BY allocation_id ORDER BY allocation_id",
        (run_id,),
    ).fetchall()
    deductions = []
    total = 0
    for r in rows:
        minutes = sorted(int(m) for m in r["minutes"].split(","))
        units = int(r["units"])
        total += units
        deductions.append({
            "allocation_id": r["allocation_id"], "units": units,
            "minute_ranges": _compress_minutes(minutes),
        })
    return {"used_machine_minutes": total, "deductions": deductions}


def _reservation_view(conn, run_id: str) -> list[dict]:
    rows = conn.execute(
        "SELECT allocation_id, minute, units FROM quota_reservations "
        "WHERE run_id=? ORDER BY allocation_id, minute", (run_id,),
    ).fetchall()
    by_alloc: dict[str, dict] = {}
    for r in rows:
        item = by_alloc.setdefault(
            r["allocation_id"], {"allocation_id": r["allocation_id"],
                                 "units": 0, "minutes": []})
        item["units"] += r["units"]
        item["minutes"].append(r["minute"])
    out = []
    for item in by_alloc.values():
        out.append({
            "allocation_id": item["allocation_id"],
            "units": item["units"],
            "minute_ranges": _compress_minutes(item["minutes"]),
        })
    return sorted(out, key=lambda x: x["allocation_id"])


def study_run_view(conn, run_id: str) -> dict:
    sr = conn.execute("SELECT * FROM study_runs WHERE run_id=?",
                      (run_id,)).fetchone()
    if sr is None:
        quota_error(404, "study_run_not_found", "该运行不是自习运行")
    run = conn.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
    grants = conn.execute(
        "SELECT g.id AS grant_id, p.name AS partition, g.machine_name AS machine, "
        "g.exited FROM grants g JOIN partitions p ON p.id=g.partition_id "
        "WHERE g.run_id=? ORDER BY p.name", (run_id,),
    ).fetchall()
    summary = study_usage_summary(conn, run_id)
    return {
        "run_id": run_id,
        "experiment_id": sr["experiment_id"],
        "group_id": sr["group_id"],
        "status": run["status"],
        "machines": len(grants),
        "authorization": {
            "start_minute": sr["start_minute"],
            "deadline_minute": sr["deadline_minute"],
            "interval": [sr["start_minute"], sr["deadline_minute"]],
        },
        "billing_end_minute": sr["billing_end_minute"],
        "paused_minute": sr["paused_minute"],
        "grants": [dict(g) for g in grants],
        "usage": summary,
        "remaining_plan": _reservation_view(conn, run_id),
    }


def list_study_runs(conn, group_id: str | None = None,
                    status: str | None = None) -> list[dict]:
    sql = ("SELECT sr.run_id FROM study_runs sr JOIN runs r ON r.id=sr.run_id "
           "WHERE 1=1")
    args: list = []
    if group_id:
        sql += " AND sr.group_id=?"
        args.append(group_id)
    if status:
        if status not in ("active", "paused", "closed"):
            quota_error(400, "bad_request", "status 只能是 active/paused/closed")
        sql += " AND r.status=?"
        args.append(status)
    sql += " ORDER BY sr.start_minute, sr.run_id"
    rows = conn.execute(sql, args).fetchall()
    return [study_run_view(conn, r["run_id"]) for r in rows]


def allocation_run_breakdown(conn, allocation_id: str) -> dict:
    """单拨款详情：总额 / 已用 / 预留，以及每个运行的分笔扣款。"""
    view = allocation_view(conn, allocation_id)
    usage_rows = conn.execute(
        "SELECT run_id, SUM(units) AS units FROM quota_usage "
        "WHERE allocation_id=? GROUP BY run_id ORDER BY run_id",
        (allocation_id,),
    ).fetchall()
    reserve_rows = conn.execute(
        "SELECT run_id, SUM(units) AS units FROM quota_reservations "
        "WHERE allocation_id=? GROUP BY run_id ORDER BY run_id",
        (allocation_id,),
    ).fetchall()
    view["run_usage"] = [dict(r) for r in usage_rows]
    view["run_reservations"] = [dict(r) for r in reserve_rows]
    return view


def quota_info_for_run(conn, run_id: str) -> dict | None:
    """GET 运行详情时附带的自习机时小结（非自习运行返回 None）。"""
    sr = conn.execute("SELECT * FROM study_runs WHERE run_id=?",
                      (run_id,)).fetchone()
    if sr is None:
        return None
    return {
        "group_id": sr["group_id"],
        "authorization_interval": [sr["start_minute"], sr["deadline_minute"]],
        "billing_end_minute": sr["billing_end_minute"],
        "paused_minute": sr["paused_minute"],
        **study_usage_summary(conn, run_id),
        "remaining_plan": _reservation_view(conn, run_id),
    }


def encode_plan(plan: list[tuple[int, str, int]]) -> list[dict]:
    """把开跑时的预留方案压缩成回执用的分笔区间。"""
    by_alloc: dict[str, dict] = {}
    for minute, allocation_id, units in plan:
        item = by_alloc.setdefault(
            allocation_id, {"allocation_id": allocation_id,
                            "units": 0, "minutes": []})
        item["units"] += units
        item["minutes"].append(minute)
    out = []
    for item in by_alloc.values():
        out.append({
            "allocation_id": item["allocation_id"],
            "units": item["units"],
            "minute_ranges": _compress_minutes(item["minutes"]),
        })
    return sorted(out, key=lambda x: x["allocation_id"])
