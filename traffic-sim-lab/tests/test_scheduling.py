"""排程求解器单元测试（不经过 HTTP，直接验证回溯约束）。

运行：python3 -I -m unittest discover -s tests -p "test_scheduling.py" -v
（在项目根目录 traffic-sim-lab 下）
"""

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

from scheduling import Interval, Task, solve_schedule  # noqa: E402


def t(key, intervals, parts, domains, **kw):
    """构造任务；intervals 可为 (start,end) 或 [(start,end), ...]。"""
    if isinstance(intervals, tuple) and intervals and isinstance(intervals[0], int):
        intervals = [intervals]
    ivs = [Interval(s, e) for s, e in intervals]
    return Task(key=key, class_id=kw.pop("class_id", "C1"),
                experiment_id=kw.pop("experiment_id", "E1"),
                intervals=ivs, partitions=parts, domains=domains, **kw)


class TestSolver(unittest.TestCase):
    def test_back_to_back_intervals_do_not_conflict(self):
        a = t("a", (10, 20), ["P1"], {"P1": ["M1"]})
        b = t("b", (20, 30), ["Q1"], {"Q1": ["M1"]},
              class_id="C2", experiment_id="E2")
        sol = solve_schedule([a, b])
        self.assertIsNotNone(sol)
        self.assertEqual(sol.assignments["b"]["Q1"], "M1")

    def test_overlapping_same_machine_needs_alternative_time(self):
        a = t("a", [(10, 20), (100, 110)], ["P1"], {"P1": ["M1"]})
        b = t("b", [(15, 25), (105, 115)], ["Q1"], {"Q1": ["M1"]},
              class_id="C2", experiment_id="E2")
        sol = solve_schedule([a, b])
        self.assertIsNotNone(sol)
        pair = (sol.time_choice["a"], sol.time_choice["b"])
        self.assertIn(pair, ((0, 1), (1, 0)))

    def test_impossible_single_machine_forced_overlap(self):
        a = t("a", (10, 20), ["P1"], {"P1": ["M1"]})
        b = t("b", (15, 25), ["Q1"], {"Q1": ["M1"]},
              class_id="C2", experiment_id="E2")
        self.assertIsNone(solve_schedule([a, b]))

    def test_same_class_cannot_overlap_even_with_disjoint_machines(self):
        a = t("a", (10, 20), ["P1"], {"P1": ["M1"]}, class_id="C1")
        b = t("b", (15, 25), ["Q1"], {"Q1": ["M2"]},
              class_id="C1", experiment_id="E2")
        self.assertIsNone(solve_schedule([a, b]))

    def test_same_experiment_cannot_overlap_across_classes(self):
        a = t("a", (10, 20), ["P1"], {"P1": ["M1"]},
              class_id="C1", experiment_id="E9")
        b = t("b", (15, 25), ["Q1"], {"Q1": ["M2"]},
              class_id="C2", experiment_id="E9")
        self.assertIsNone(solve_schedule([a, b]))

    def test_order_group_requires_teaching_sequence(self):
        # seq0 选 [100,110]、seq1 选 [30,40] 时时间不重叠但顺序颠倒，必须拒绝；
        # 确定性首解应为 seq0=[10,20]、seq1=[30,40]。
        s0 = t("s0", [(10, 20), (100, 110)], ["P1", "P2"],
               {"P1": ["M1"], "P2": ["M2"]}, group="g", seq=0)
        s1 = t("s1", [(30, 40), (105, 115)], ["P1", "P2"],
               {"P1": ["M1"], "P2": ["M2"]}, group="g", seq=1)
        sol = solve_schedule([s0, s1])
        self.assertIsNotNone(sol)
        self.assertEqual(sol.time_choice, {"s0": 0, "s1": 0})

    def test_reversed_order_only_is_infeasible(self):
        s0 = t("s0", (100, 110), ["P1"], {"P1": ["M1"]}, group="g", seq=0)
        s1 = t("s1", (30, 40), ["P1"], {"P1": ["M1"]}, group="g", seq=1)
        self.assertIsNone(solve_schedule([s0, s1]))

    def test_partitions_of_one_lesson_need_distinct_machines(self):
        a = t("a", (10, 20), ["P1", "P2"],
              {"P1": ["M1"], "P2": ["M1"]})
        self.assertIsNone(solve_schedule([a]))

    def test_maintenance_removes_machine_window_pair(self):
        a = t("a", [(10, 20), (30, 40)], ["P1"], {"P1": ["M1", "M2"]})
        sol = solve_schedule([a], [("M1", Interval(10, 20))])
        self.assertIsNotNone(sol)
        # 候选 0 的 M1 被检修挡住 -> 要么换候选 1，要么在候选 0 用 M2。
        if sol.time_choice["a"] == 0:
            self.assertEqual(sol.assignments["a"]["P1"], "M2")
        else:
            self.assertIn(sol.assignments["a"]["P1"], ("M1", "M2"))

    def test_fixed_running_lesson_locks_machine(self):
        a = t("a", (10, 20), ["P1"], {"P1": ["M1", "M2"]}, fixed={"P1": "M1"})
        b = t("b", (15, 25), ["Q1"], {"Q1": ["M1", "M2"]},
              class_id="C2", experiment_id="E2")
        sol = solve_schedule([a, b])
        self.assertIsNotNone(sol)
        self.assertEqual(sol.assignments["b"]["Q1"], "M2")

    def test_fixed_machine_under_maintenance_is_infeasible(self):
        a = t("a", (10, 20), ["P1"], {"P1": ["M1"]}, fixed={"P1": "M1"})
        self.assertIsNone(solve_schedule([a], [("M1", Interval(10, 20))]))

    def test_earlier_task_machine_choice_backtracks_for_locked_later_task(self):
        # 先发布的 L1 名单有富余；后发布的 L2 在重叠时段强制只用 M1/M3。
        # 求解必须回溯 L1 的机器选择（挪到 M2/M4），而不是误判无解。
        l1 = t("l1", (10, 30), ["A", "B"],
               {"A": ["M1", "M2"], "B": ["M3", "M4"]},
               class_id="C1", experiment_id="E1")
        l2 = t("l2", (20, 40), ["C", "D"],
               {"C": ["M1"], "D": ["M3"]},
               class_id="C2", experiment_id="E2")
        sol = solve_schedule([l1, l2])
        self.assertIsNotNone(sol)
        self.assertEqual(sol.assignments["l2"], {"C": "M1", "D": "M3"})
        self.assertEqual(sol.assignments["l1"]["A"], "M2")
        self.assertEqual(sol.assignments["l1"]["B"], "M4")

    def test_machine_shared_by_three_lessons_serializes(self):
        tasks = [
            t("a", (10, 20), ["P"], {"P": ["M1"]},
              class_id="C1", experiment_id="E1"),
            t("b", (20, 30), ["Q"], {"Q": ["M1"]},
              class_id="C2", experiment_id="E2"),
            t("c", (25, 35), ["R"], {"R": ["M1"]},
              class_id="C3", experiment_id="E3"),
        ]
        # a 与 b 首尾相接可共用；c [25,35) 与 b [20,30) 重叠且只有 M1 -> 无解。
        self.assertIsNone(solve_schedule(tasks))
        tasks[2] = t("c", (30, 40), ["R"], {"R": ["M1"]},
                     class_id="C3", experiment_id="E3")
        sol = solve_schedule(tasks)
        self.assertIsNotNone(sol)
        self.assertEqual(sol.assignments["c"]["R"], "M1")


if __name__ == "__main__":
    unittest.main(verbosity=2)
