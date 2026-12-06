"""实训课表排程约束求解器（纯数据、无数据库、无 HTTP 依赖）。

时间模型
========
* 时间为从 0 开始的整数分钟，课时与检修时段均为左闭右开 ``[start, end)``。
* 两个区间重叠的判定：``a.start < b.end and b.start < a.end``
  （因此首尾相接 ``[10,20)`` 与 ``[20,30)`` 不冲突）。

排程变量
========
每个 :class:`Task` 代表一个课次在求解中的样子：

* ``intervals``：该课次有限个候选起止时刻（已发布课次只有 1 个，即公布时刻）；
* ``partitions``：该实验的分区键（API 层用分区名）；
* ``domains``：每个分区允许使用的机器名单（申请中给出的名单）；
* ``fixed``：已开跑课次被实际固定的分机 ``{分区: 机器}``，不再参与选择；
* ``group`` / ``seq``：同一次排课申请内的课次组与授课顺序，
  同组课次选出的时刻必须按 seq 依次进行（前一课次 end <= 后一课次 start）；
* ``class_id`` / ``experiment_id``：同班或同实验的课次时间不得重叠。

硬约束
------
1. 同一班级的课次区间不得重叠；同一实验的课次区间不得重叠。
2. 同一次申请内按 seq 顺序依次进行。
3. 每个课次的每个分区在整个课时内使用同一台机器；同课次各分区机器不同。
4. 一台机器在重叠时段只能服务一个分区（跨课次同样成立）。
5. 任何被检修时段覆盖的 ``(机器, 区间)`` 组合不可用。

搜索
----
任务级 MRV 回溯（先选可行候选时刻最少的课次），课次内分区再做 MRV 机器回溯，
完整枚举所有合法组合并返回第一个解（调用方约定“多种排法任选一种”，
确定性的首解同时保证可复跑）。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Sequence, Tuple


@dataclass(frozen=True)
class Interval:
    start: int
    end: int

    def overlaps(self, other: "Interval") -> bool:
        return self.start < other.end and other.start < self.end

    def as_dict(self) -> dict:
        return {"start": self.start, "end": self.end}


@dataclass
class Task:
    key: str
    class_id: str
    experiment_id: str
    intervals: List[Interval]
    partitions: List[str]
    domains: Dict[str, List[str]]
    fixed: Optional[Dict[str, str]] = None
    group: Optional[str] = None
    seq: int = 0

    def __post_init__(self) -> None:
        if not self.intervals:
            raise ValueError(f"task {self.key}: 至少需要一个候选时刻")
        if not self.partitions:
            raise ValueError(f"task {self.key}: 至少需要一个分区")
        # 注意：某个分区的名单为空（或经检修/余量过滤后为空）是合法的求解输入，
        # 搜索会自然判定该任务无解；HTTP 入口的原始名单非空校验在服务层完成。
        for p in self.partitions:
            if p not in self.domains:
                raise ValueError(f"task {self.key}: 分区 {p} 缺少机器名单")
        if self.fixed:
            for p, m in self.fixed.items():
                if p not in self.partitions:
                    raise ValueError(f"task {self.key}: fixed 分区 {p} 不属于该课次")
                if not m:
                    raise ValueError(f"task {self.key}: fixed 机器为空")


@dataclass
class Solution:
    # task_key -> 选中的候选下标
    time_choice: Dict[str, int]
    # task_key -> {partition: machine}
    assignments: Dict[str, Dict[str, str]]

    def interval_of(self, task: Task) -> Interval:
        return task.intervals[self.time_choice[task.key]]


Maintenance = Sequence[Tuple[str, Interval]]


def machine_blocked(machine: str, interval: Interval,
                    maintenance: Maintenance) -> bool:
    for m, win in maintenance:
        if m == machine and win.overlaps(interval):
            return True
    return False


@dataclass
class _Placed:
    task_key: str
    part: str
    machine: str
    interval: Interval


class ScheduleSolver:
    """带完整回溯的排程求解器。一次 ``solve`` 调用对应一次原子决策。"""

    def __init__(self, tasks: Sequence[Task],
                 maintenance: Optional[Maintenance] = None):
        self.tasks: Dict[str, Task] = {t.key: t for t in tasks}
        if len(self.tasks) != len(list(tasks)):
            raise ValueError("task key 必须唯一")
        self.maintenance: List[Tuple[str, Interval]] = list(maintenance or [])
        self.time_choice: Dict[str, int] = {}
        self.placed: List[_Placed] = []
        self.assignments: Dict[str, Dict[str, str]] = {k: {} for k in self.tasks}
        self.nodes = 0

    # -- 约束检查 ---------------------------------------------------------
    def _maintenance_ok(self, machine: str, interval: Interval) -> bool:
        return not machine_blocked(machine, interval, self.maintenance)

    def _time_ok(self, task: Task, ci: int) -> bool:
        """候选时刻与已定时的课次之间的班级 / 实验 / 顺序约束。"""
        interval = task.intervals[ci]
        for pkey, pci in self.time_choice.items():
            pt = self.tasks[pkey]
            pi = pt.intervals[pci]
            if task.class_id == pt.class_id and interval.overlaps(pi):
                return False
            if task.experiment_id == pt.experiment_id and interval.overlaps(pi):
                return False
            if task.group is not None and task.group == pt.group:
                if task.seq < pt.seq:
                    # 新课次在授课顺序上更早：本课次结束 <= 后一课次开始。
                    if interval.end > pi.start:
                        return False
                else:
                    if pi.end > interval.start:
                        return False
        return True

    def _machine_conflict(self, machine: str, interval: Interval) -> bool:
        for v in self.placed:
            if v.machine == machine and v.interval.overlaps(interval):
                return True
        return False

    def _domain_for(self, task: Task, part: str, ci: int) -> List[str]:
        """候选名单中、对选中时刻无检修冲突的机器（保持名单顺序去重）。"""
        interval = task.intervals[ci]
        out: List[str] = []
        seen = set()
        for m in task.domains[part]:
            if m in seen:
                continue
            seen.add(m)
            if self._maintenance_ok(m, interval):
                out.append(m)
        return out

    # -- 搜索 -------------------------------------------------------------
    def solve(self) -> Optional[Solution]:
        # 固定课次先做静态检修检查：固定机位若落在检修时段上则整体无解。
        for task in self.tasks.values():
            if task.fixed:
                interval = task.intervals[0]
                for part, machine in task.fixed.items():
                    if not self._maintenance_ok(machine, interval):
                        return None
        if self._dfs():
            return Solution(
                time_choice=dict(self.time_choice),
                assignments={k: dict(v) for k, v in self.assignments.items()},
            )
        return None

    def _pick_task(self) -> Optional[Task]:
        """MRV：未定时课次中可行候选时刻最少者。"""
        best: Optional[Task] = None
        best_feasible: Optional[List[int]] = None
        for task in self.tasks.values():
            if task.key in self.time_choice:
                continue
            feasible = [ci for ci in range(len(task.intervals))
                        if self._time_ok(task, ci)]
            if not feasible:
                return task  # 立即失败，交给回溯
            if best_feasible is None or len(feasible) < len(best_feasible):
                best, best_feasible = task, feasible
                if len(feasible) == 1:
                    break
        return best

    def _partition_order(self, task: Task, ci: int) -> List[Tuple[str, Optional[str]]]:
        """课次内分区放置顺序：固定分区（域大小 1）在前，灵活分区按域大小升序。"""
        fixed = task.fixed or {}
        order: List[Tuple[str, Optional[str]]] = [
            (p, fixed[p]) for p in sorted(fixed) if p in task.partitions
        ]
        flexible = [p for p in task.partitions if p not in fixed]
        flexible.sort(key=lambda p: (len(self._domain_for(task, p, ci)), p))
        order.extend((p, None) for p in flexible)
        return order

    def _dfs(self) -> bool:
        self.nodes += 1
        task = self._pick_task()
        if task is None:
            return True  # 所有课次都已定时定机

        feasible_cis = [ci for ci in range(len(task.intervals))
                        if self._time_ok(task, ci)]
        for ci in feasible_cis:
            self.time_choice[task.key] = ci
            interval = task.intervals[ci]
            snapshot = len(self.placed)
            # 课次内各分区的机器选择也纳入全局回溯：
            # 本课标配机位在深层搜索失败时会尝试下一组机器。
            if self._assign_partitions(task, interval, ci, 0):
                return True
            # 该时刻下所有机器组合均失败：回滚后尝试下一候选时刻。
            del self.placed[snapshot:]
            self.assignments[task.key].clear()
            del self.time_choice[task.key]
        return False

    def _assign_partitions(self, task: Task, interval: Interval, ci: int,
                           index: int) -> bool:
        order = self._partition_order(task, ci)
        if index == len(order):
            return self._dfs()  # 本课次全部分区就位 -> 搜索下一课次

        part, fixed_machine = order[index]
        if fixed_machine is not None:
            machines = [fixed_machine]
        else:
            machines = self._domain_for(task, part, ci)

        for machine in machines:
            if not self._maintenance_ok(machine, interval):
                continue
            if self._machine_conflict(machine, interval):
                continue
            self.placed.append(_Placed(task.key, part, machine, interval))
            self.assignments[task.key][part] = machine
            if self._assign_partitions(task, interval, ci, index + 1):
                return True
            self.placed.pop()
            self.assignments[task.key].pop(part, None)
        return False


def solve_schedule(tasks: Sequence[Task],
                   maintenance: Optional[Maintenance] = None) -> Optional[Solution]:
    """便捷入口：返回首个完整解或 ``None``。"""
    return ScheduleSolver(tasks, maintenance).solve()
