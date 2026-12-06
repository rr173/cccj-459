"""实训课表发布与到场放行的端到端可复跑测试。

在进程内启动真实 HTTP 服务（与 test_server.py 同一套网络栈），
使用逻辑分钟时钟驱动时间推进。运行：

    cd traffic-sim-lab
    python3 -I -m unittest discover -s tests -v

每个用例使用独立临时数据库，结束自动清理。
"""

import json
import os
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

import server  # noqa: E402


class Client:
    def __init__(self, base_url: str):
        self.base_url = base_url

    def _call(self, method, path, body=None, token=None, expect_error=False):
        data = None
        headers = {"Content-Type": "application/json"}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        if token:
            headers["X-Process-Token"] = token
        req = urllib.request.Request(
            self.base_url + path, data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            payload = json.loads(e.read().decode("utf-8"))
            if expect_error:
                return e.code, payload
            raise AssertionError(f"{method} {path} 意外失败 {e.code}: {payload}")

    def post(self, path, body, token=None, expect_error=False, request_id=None):
        body = dict(body)
        body.setdefault("request_id", request_id or uuid.uuid4().hex)
        return self._call("POST", path, body, token, expect_error)

    def get(self, path, token=None, expect_error=False):
        return self._call("GET", path, None, token, expect_error)


class ScheduleBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "test.db")
        self.httpd = server.build_server(self.db_path, port=0)
        self.port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        self.api = Client(f"http://127.0.0.1:{self.port}")

    def tearDown(self):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=5)
        self.tmp.cleanup()

    def restart(self):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=5)
        self.httpd = server.build_server(self.db_path, port=0)
        self.port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        self.api = Client(f"http://127.0.0.1:{self.port}")

    # -- 搭建辅助 --
    def advance(self, minutes):
        status, body = self.api.post("/clock/advance", {"minutes": minutes})
        self.assertEqual(status, 200, body)
        return body["minute"]

    def clock(self):
        return self.api.get("/clock")[1]["minute"]

    def make_machines(self, names):
        for n in names:
            self.api.post("/machines", {"name": n})

    def make_experiment(self, name="交通仿真", parts=None):
        parts = parts or [("P1", "init-P1"), ("P2", "init-P2")]
        status, body = self.api.post("/experiments", {
            "name": name,
            "partitions": [{"name": n, "initial_state": s} for n, s in parts],
        })
        self.assertEqual(status, 201, body)
        return body["experiment_id"]

    @staticmethod
    def cand(*pairs):
        return [{"start": s, "end": e} for s, e in pairs]

    @staticmethod
    def session(exp, times, machines):
        return {"experiment_id": exp, "candidate_times": times, "machines": machines}

    def publish(self, class_id, sessions, request_id=None, expect_error=False):
        body = {"class_id": class_id, "sessions": sessions}
        return self.api.post("/schedules", body, request_id=request_id,
                             expect_error=expect_error)

    def lesson(self, lid):
        return self.api.get(f"/lessons/{lid}")[1]["lesson"]

    def schedule_detail(self, sid):
        return self.api.get(f"/schedules/{sid}")[1]

    def start_lesson(self, lid, request_id=None, expect_error=False):
        return self.api.post(f"/lessons/{lid}/start", {}, request_id=request_id,
                             expect_error=expect_error)

    def cancel_lesson(self, lid, expect_error=False):
        return self.api.post(f"/lessons/{lid}/cancel", {},
                             expect_error=expect_error)

    def maintenance(self, machine, start, end, note="", expect_error=False):
        return self.api.post("/maintenance",
                             {"machine": machine, "start": start, "end": end, "note": note},
                             expect_error=expect_error)

    def machine_status(self, name):
        rows = {m["name"]: m for m in self.api.get("/machines")[1]["machines"]}
        return rows[name]

    def release_run(self, exp, run_id, grants):
        """暂停一个运行并用各分区 token 确认退出，释放全部机器。"""
        self.api.post(f"/experiments/{exp}/runs/{run_id}/pause", {})
        for g in grants:
            self.api.post("/process/shutdown/ack", {}, token=g["process_token"])


class TestClock(ScheduleBase):
    def test_clock_starts_zero_and_only_advances(self):
        self.assertEqual(self.clock(), 0)
        self.assertEqual(self.advance(5), 5)
        self.assertEqual(self.clock(), 5)
        self.assertEqual(self.advance(3), 8)
        for bad in (0, -1, "x", True):
            code, _ = self.api.post("/clock/advance", {"minutes": bad},
                                    expect_error=True)
            self.assertEqual(code, 400, bad)
        # 绝对时刻只能向前。
        code, _ = self.api.post("/clock", {"minute": 3}, expect_error=True)
        self.assertEqual(code, 409)
        status, body = self.api.post("/clock", {"minute": 20})
        self.assertEqual(status, 200)
        self.assertEqual(body["minute"], 20)

    def test_candidate_start_cannot_precede_current_minute(self):
        self.make_machines(["M1", "M2"])
        exp = self.make_experiment()
        self.advance(20)
        # 候选开始时刻早于当前分钟 -> 400，且不落库。
        code, err = self.api.post("/schedules", {
            "class_id": "C1",
            "sessions": [self.session(exp, self.cand((10, 40)),
                                      {"P1": ["M1"], "P2": ["M2"]})],
        }, expect_error=True)
        self.assertEqual(code, 400)
        self.assertEqual(err["error"], "candidate_before_now")
        self.assertEqual(len(self.api.get("/schedules")[1]["schedules"]), 0)
        # 起点恰为当前分钟允许（左闭）。
        status, body = self.publish("C1", [
            self.session(exp, self.cand((20, 50)),
                         {"P1": ["M1"], "P2": ["M2"]})])
        self.assertEqual(status, 201, body)
        self.assertEqual(body["lessons"][0]["start"], 20)


class TestPublish(ScheduleBase):
    def test_publish_ordered_schedule_with_deterministic_witness(self):
        self.make_machines(["M1", "M2", "M3", "M4"])
        exp = self.make_experiment()
        status, body = self.publish("CLASS-1", [
            self.session(exp, self.cand((10, 50), (100, 140)),
                         {"P1": ["M1", "M2"], "P2": ["M3", "M4"]}),
            self.session(exp, self.cand((60, 100), (150, 190)),
                         {"P1": ["M1", "M2"], "P2": ["M3", "M4"]}),
        ])
        self.assertEqual(status, 201, body)
        self.assertEqual(body["class_id"], "CLASS-1")
        lessons = body["lessons"]
        self.assertEqual([l["seq"] for l in lessons], [0, 1])
        # 确定性首解：(候选0, 候选0) => [10,50] 后接 [60,100]，依次进行。
        self.assertEqual([(l["start"], l["end"]) for l in lessons],
                         [(10, 50), (60, 100)])
        for l in lessons:
            self.assertEqual(l["status"], "planned")
            self.assertEqual(l["phase"], "upcoming")
            pm = {p["partition"]: p["planned_machine"] for p in l["partitions"]}
            self.assertEqual(pm, {"P1": "M1", "P2": "M3"})
            self.assertIsNone(l["run_id"])
            # 候选名单原样回显。
            self.assertEqual([p["candidate_machines"] for p in l["partitions"]],
                             [["M1", "M2"], ["M3", "M4"]])

        sid = body["schedule_id"]
        detail = self.schedule_detail(sid)
        self.assertEqual(detail["schedule"]["class_id"], "CLASS-1")
        self.assertEqual(len(detail["lessons"]), 2)
        # 按班级查询。
        got = self.api.get("/classes/CLASS-1/schedules")[1]["schedules"]
        self.assertEqual([s["schedule_id"] for s in got], [sid])
        # 课次列表与单课次查询。
        all_lessons = self.api.get("/lessons")[1]["lessons"]
        self.assertEqual(len(all_lessons), 2)
        one = self.lesson(lessons[0]["lesson_id"])
        self.assertEqual(one["lesson_id"], lessons[0]["lesson_id"])
        # 未知课次 404。
        code, _ = self.api.get("/lessons/lsn_ghost", expect_error=True)
        self.assertEqual(code, 404)

    def test_publish_validation(self):
        self.make_machines(["M1", "M2"])
        exp = self.make_experiment()
        # sessions 为空。
        code, _ = self.api.post("/schedules", {"class_id": "C", "sessions": []},
                                expect_error=True)
        self.assertEqual(code, 400)
        # 实验不存在。
        code, err = self.api.post("/schedules", {
            "class_id": "C",
            "sessions": [self.session("exp_ghost", self.cand((10, 20)),
                                     {"P1": ["M1"], "P2": ["M2"]})]},
            expect_error=True)
        self.assertEqual(code, 404)
        # 分区名单不全。
        code, err = self.api.post("/schedules", {
            "class_id": "C",
            "sessions": [self.session(exp, self.cand((10, 20)),
                                       {"P1": ["M1"]})]},
            expect_error=True)
        self.assertEqual(code, 400)
        self.assertEqual(err["error"], "assignment_mismatch")
        # 未知机器。
        code, err = self.publish("C", [
            self.session(exp, self.cand((10, 20)),
                         {"P1": ["M1"], "P2": ["MX"]})],
            expect_error=True)
        self.assertEqual(code, 404)
        self.assertEqual(err["error"], "machine_not_found")
        # 候选时刻非法（结束<=开始）。
        code, _ = self.api.post("/schedules", {
            "class_id": "C",
            "sessions": [self.session(exp, [{"start": 20, "end": 20}],
                                      {"P1": ["M1"], "P2": ["M2"]})]},
            expect_error=True)
        self.assertEqual(code, 400)
        # 缺 class_id。
        code, _ = self.api.post("/schedules", {
            "sessions": [self.session(exp, self.cand((10, 20)),
                                      {"P1": ["M1"], "P2": ["M2"]})]},
            expect_error=True)
        self.assertEqual(code, 400)


class TestConflicts(ScheduleBase):
    def test_same_class_overlap_forces_later_candidate_then_hard_conflict(self):
        self.make_machines(["M1", "M2"])
        exp = self.make_experiment()
        s1, b1 = self.publish("C1", [
            self.session(exp, self.cand((10, 20)),
                         {"P1": ["M1"], "P2": ["M2"]})])
        self.assertEqual(s1, 201)
        lid_a = b1["lessons"][0]["lesson_id"]

        # 同班同实验，第二份申请的首选时刻与 A 重叠 -> 选备选 [30,40]。
        s2, b2 = self.publish("C1", [
            self.session(exp, self.cand((15, 25), (30, 40)),
                         {"P1": ["M1"], "P2": ["M2"]})])
        self.assertEqual(s2, 201, b2)
        self.assertEqual((b2["lessons"][0]["start"], b2["lessons"][0]["end"]),
                         (30, 40))

        # 第三个课次的唯一候选与 B 重叠且与 A 也不构成别的选择 -> 整体拒绝。
        code, err = self.publish("C1", [
            self.session(exp, self.cand((35, 45)),
                         {"P1": ["M1"], "P2": ["M2"]})],
            expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(err["error"], "schedule_unfeasible")
        # 拒绝不落库：仍是两条课次。
        self.assertEqual(len(self.api.get("/lessons?class_id=C1")[1]["lessons"]), 2)
        self.assertIsNotNone(self.lesson(lid_a))

    def test_same_experiment_conflict_across_classes(self):
        self.make_machines(["M1", "M2"])
        exp = self.make_experiment()
        self.publish("C1", [self.session(
            exp, self.cand((10, 20)), {"P1": ["M1"], "P2": ["M2"]})])
        # 不同班级但同一实验：重叠候选被拒，备选时刻成功。
        s, b = self.publish("C2", [self.session(
            exp, self.cand((15, 25), (30, 40)),
            {"P1": ["M1"], "P2": ["M2"]})])
        self.assertEqual(s, 201, b)
        self.assertEqual(b["lessons"][0]["start"], 30)
        # 只有重叠候选时，即使机器完全不同也不行（实验级冲突）。
        self.make_machines(["M3", "M4"])
        code, _ = self.publish("C3", [self.session(
            exp, self.cand((32, 38)), {"P1": ["M3"], "P2": ["M4"]})],
            expect_error=True)
        self.assertEqual(code, 409)

    def test_machine_contention_resolved_by_time_then_impossible(self):
        self.make_machines(["M1"])
        e1 = self.make_experiment(name="E1", parts=[("P1", "a")])
        e2 = self.make_experiment(name="E2", parts=[("Q1", "b")])
        # C1/E1 先发布，确定性取候选 0 [10,20]，见证 M1。
        s, b = self.publish("C1", [self.session(
            e1, self.cand((10, 20), (30, 40)), {"P1": ["M1"]})])
        self.assertEqual(s, 201, b)
        self.assertEqual(b["lessons"][0]["start"], 10)
        # C2/E2 只有 M1 可用：候选 [15,25] 与 C1 机器重叠；备选 [35,45] 可行。
        s, b = self.publish("C2", [self.session(
            e2, self.cand((15, 25), (35, 45)), {"Q1": ["M1"]})])
        self.assertEqual(s, 201, b)
        self.assertEqual((b["lessons"][0]["start"], b["lessons"][0]["end"]),
                         (35, 45))
        # 再来一个只能 [20,30) 用 M1 的课次：与 C1[10,20) 首尾相接可行，
        # 但与 C2[35,45) 不重叠 -> 实际 [20,30) 可行。
        s, b = self.publish("C3", [self.session(
            e2, self.cand((20, 30)), {"Q1": ["M1"]})])
        self.assertEqual(s, 201, b)

        # 强制重叠且无备选：新班级 C4/E2 唯一候选 [12, 18] 用 M1，
        # 与 C1 [10,20) 重叠 -> 无解。
        code, err = self.publish("C4", [self.session(
            e2, self.cand((12, 18)), {"Q1": ["M1"]})],
            expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(err["error"], "schedule_unfeasible")

    def test_order_direction_and_impossible_reversed_chain(self):
        self.make_machines(["M1", "M2"])
        exp = self.make_experiment()
        s, b = self.publish("C1", [
            self.session(exp, self.cand((10, 20), (100, 110)),
                         {"P1": ["M1"], "P2": ["M2"]}),
            self.session(exp, self.cand((30, 40), (105, 115)),
                         {"P1": ["M1"], "P2": ["M2"]}),
        ])
        self.assertEqual(s, 201, b)
        self.assertEqual([(l["start"], l["end"]) for l in b["lessons"]],
                         [(10, 20), (30, 40)])

        # 顺序颠倒且无法组成依次链 -> 拒绝。
        code, _ = self.publish("C2", [
            self.session(exp, self.cand((100, 110)),
                         {"P1": ["M1"], "P2": ["M2"]}),
            self.session(exp, self.cand((30, 40)),
                         {"P1": ["M1"], "P2": ["M2"]}),
        ], expect_error=True)
        self.assertEqual(code, 409)

    def test_new_publish_reshuffles_unstarted_witness_but_keeps_times(self):
        # A 课次两个分区名单有富余；B 课次强制占用 M1，与 A 时间重叠，
        # 全局求解把 A 的 P1 见证从 M1 调换到 M2；A 的公布时刻不动。
        self.make_machines(["M1", "M2", "M3", "M4", "M5"])
        e1 = self.make_experiment(name="E1", parts=[("P1", "i1"), ("P2", "i2")])
        e2 = self.make_experiment(name="E2", parts=[("Q1", "j1"), ("Q2", "j2")])
        s, bA = self.publish("C-A", [self.session(
            e1, self.cand((10, 20)),
            {"P1": ["M1", "M2"], "P2": ["M3", "M4"]})])
        self.assertEqual(s, 201, bA)
        lid_a = bA["lessons"][0]["lesson_id"]
        self.assertEqual(
            {p["partition"]: p["planned_machine"]
             for p in self.lesson(lid_a)["partitions"]},
            {"P1": "M1", "P2": "M3"})

        s, bB = self.publish("C-B", [self.session(
            e2, self.cand((10, 20)),
            {"Q1": ["M1"], "Q2": ["M5"]})])
        self.assertEqual(s, 201, bB)
        a_after = self.lesson(lid_a)
        self.assertEqual((a_after["start"], a_after["end"]), (10, 20))  # 时段不移动
        self.assertEqual(
            {p["partition"]: p["planned_machine"]
             for p in a_after["partitions"]},
            {"P1": "M2", "P2": "M3"})  # 未开跑机位被调换


class TestMaintenance(ScheduleBase):
    def test_maintenance_blocks_witness_and_registration_guard(self):
        self.make_machines(["M1", "M2", "M3", "M4"])
        exp = self.make_experiment()
        s, b = self.publish("C1", [self.session(
            exp, self.cand((10, 50)),
            {"P1": ["M1", "M2"], "P2": ["M3", "M4"]})])
        self.assertEqual(s, 201, b)
        lid = b["lessons"][0]["lesson_id"]

        # 登记 M1 在课时内检修：课表仍可解（P1 改 M2），登记成功并改写见证。
        s, m = self.maintenance("M1", 10, 50)
        self.assertEqual(s, 201, m)
        self.assertEqual(m["status"], "registered")
        pm = {p["partition"]: p["planned_machine"]
              for p in self.lesson(lid)["partitions"]}
        self.assertEqual(pm["P1"], "M2")
        wins = self.api.get("/maintenance")[1]["maintenance"]
        self.assertEqual([w["machine"] for w in wins], ["M1"])
        self.assertFalse(wins[0]["active_now"])  # 当前分钟 0，窗口 10 才开始

        # 再登记 M2 同窗检修：P1 名单全被检修覆盖 -> 已发布课表无解 -> 拒绝。
        code, err = self.maintenance("M2", 10, 50, expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(err["error"], "maintenance_conflict")
        wins = self.api.get("/maintenance")[1]["maintenance"]
        self.assertEqual([w["machine"] for w in wins], ["M1"])  # 拒绝的未写入

        # 取消课次后，M2 检修可以登记。
        s, _ = self.cancel_lesson(lid)
        self.assertEqual(s, 200)
        s, _ = self.maintenance("M2", 10, 50)
        self.assertEqual(s, 201)

    def test_maintenance_unknown_machine_and_bad_window(self):
        code, _ = self.maintenance("MX", 10, 20, expect_error=True)
        self.assertEqual(code, 404)
        self.make_machines(["M1"])
        code, _ = self.api.post("/maintenance",
                                {"machine": "M1", "start": 20, "end": 10},
                                expect_error=True)
        self.assertEqual(code, 400)

    def test_expired_lesson_ignored_by_later_maintenance_check(self):
        self.make_machines(["M1", "M2"])
        exp = self.make_experiment()
        _, b = self.publish("C1", [self.session(
            exp, self.cand((10, 20)), {"P1": ["M1"], "P2": ["M2"]})])
        lid = b["lessons"][0]["lesson_id"]
        self.advance(25)  # 课时已结束且从未开跑
        self.assertEqual(self.lesson(lid)["phase"], "expired")
        # 对其唯一机器登记课时内检修也不再受课表阻拦（课次已成历史）。
        s, m = self.maintenance("M1", 10, 20)
        self.assertEqual(s, 201, m)
        # 过期课次不能补开。
        code, err = self.start_lesson(lid, expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(err["error"], "lesson_expired")

    def test_maintenance_on_running_lesson_machine_rejected(self):
        self.make_machines(["M1", "M2"])
        exp = self.make_experiment()
        _, b = self.publish("C1", [self.session(
            exp, self.cand((10, 50)), {"P1": ["M1"], "P2": ["M2"]})])
        lid = b["lessons"][0]["lesson_id"]
        self.advance(10)
        s, sb = self.start_lesson(lid)
        self.assertEqual(s, 201, sb)
        # M1 已被运行中的课次固定到 [10,50)；登记覆盖该区间的检修必须拒绝。
        code, err = self.maintenance("M1", 20, 30, expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(err["error"], "maintenance_conflict")
        # 登记不重叠的未来检修可以。
        s, _ = self.maintenance("M1", 60, 70)
        self.assertEqual(s, 201)


class TestStart(ScheduleBase):
    def _ready_lesson(self, machines=("M1", "M2", "M3", "M4"),
                       times=((10, 50),), lists=None):
        self.make_machines(machines)
        exp = self.make_experiment()
        lists = lists or {"P1": list(machines[:2]), "P2": list(machines[2:4])}
        _, b = self.publish("C1", [self.session(
            exp, self.cand(*times), lists)])
        return exp, b["lessons"][0]

    def test_start_within_period_issues_run_and_tokens(self):
        exp, lesson = self._ready_lesson()
        self.advance(10)
        s, body = self.start_lesson(lesson["lesson_id"])
        self.assertEqual(s, 201, body)
        self.assertEqual(body["status"], "running")
        self.assertEqual(body["mode"], "start")
        self.assertTrue(body["run_id"].startswith("run_"))
        grants = {g["partition"]: g for g in body["grants"]}
        self.assertEqual(set(grants), {"P1", "P2"})
        self.assertEqual((grants["P1"]["machine"], grants["P2"]["machine"]),
                         ("M1", "M3"))
        self.assertEqual(grants["P1"]["state_label"], "init-P1")
        # 凭据可直接用于现有进程接口。
        code, sd = self.api.get("/process/shutdown",
                                 token=grants["P1"]["process_token"])
        self.assertEqual(code, 200)
        self.assertFalse(sd["shutdown_required"])
        # 运行详情与课次查询互相印证。
        run = self.api.get(f"/experiments/{exp}/runs/{body['run_id']}")[1]["run"]
        self.assertEqual(run["status"], "active")
        self.assertEqual(run["source"], "lesson")
        self.assertEqual(run["lesson_id"], lesson["lesson_id"])
        detail = self.lesson(lesson["lesson_id"])
        self.assertEqual(detail["status"], "running")
        self.assertEqual(detail["phase"], "running")
        self.assertEqual(detail["run_id"], body["run_id"])
        actual = {p["partition"]: p["actual_machine"] for p in detail["partitions"]}
        self.assertEqual(actual, {"P1": "M1", "P2": "M3"})
        self.assertEqual(self.machine_status("M1")["status"], "occupied")
        self.assertEqual(self.machine_status("M3")["status"], "occupied")

    def test_start_boundaries(self):
        exp, lesson = self._ready_lesson(times=((20, 30),))
        # 未到点（当前分钟 0）。
        code, err = self.start_lesson(lesson["lesson_id"], expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(err["error"], "lesson_not_open")
        self.advance(19)  # clock=19
        code, err = self.start_lesson(lesson["lesson_id"], expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(err["error"], "lesson_not_open")
        self.advance(1)   # clock=20，左闭，正好可开
        s, body = self.start_lesson(lesson["lesson_id"])
        self.assertEqual(s, 201, body)
        self.assertEqual(body["lesson"]["start"], 20)

    def test_no_machine_retry_after_release(self):
        self.make_machines(["M1", "M2"])
        exp_lesson = self.make_experiment(name="课表实验")
        _, b = self.publish("C1", [self.session(
            exp_lesson, self.cand((10, 50)),
            {"P1": ["M1"], "P2": ["M2"]})])
        lid = b["lessons"][0]["lesson_id"]

        # 另一个实验的手工运行先占住 M1/M2。
        exp_manual = self.make_experiment(name="手工实验", parts=[("X", "x0"), ("Y", "y0")])
        s, rb = self.api.post(f"/experiments/{exp_manual}/runs",
                              {"assignments": {"X": "M1", "Y": "M2"}})
        self.assertEqual(s, 201, rb)
        self.advance(10)
        code, err = self.start_lesson(lid, expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(err["error"], "no_machine_available")
        # 预约保留：课次仍是 planned / open。
        d = self.lesson(lid)
        self.assertEqual(d["status"], "planned")
        self.assertEqual(d["phase"], "open")

        # 暂停手工运行并确认退出，机器归还。
        self.release_run(exp_manual, rb["run_id"], rb["grants"])
        self.assertEqual(self.machine_status("M1")["status"], "idle")
        # 稍后重试成功，拿到原课次的运行凭据。
        s, body = self.start_lesson(lid)
        self.assertEqual(s, 201, body)
        self.assertEqual({g["partition"]: g["machine"] for g in body["grants"]},
                         {"P1": "M1", "P2": "M2"})

    def test_start_selection_guards_remaining_reservation(self):
        # L1 此刻开跑 [10,30)，候选 A:[M1,M2] B:[M3,M4]；
        # L2 [20,40) 只有 M1/M3 可用且与 L1 重叠。
        # 朴素首组 (M1,M3)/(M1,M4)/(M2,M3) 都会饿死 L2，
        # 服务器必须选定 (M2,M4) 这一组。
        self.make_machines(["M1", "M2", "M3", "M4"])
        e1 = self.make_experiment(name="E1", parts=[("A", "a0"), ("B", "b0")])
        e2 = self.make_experiment(name="E2", parts=[("C", "c0"), ("D", "d0")])
        _, b1 = self.publish("C1", [self.session(
            e1, self.cand((10, 30)),
            {"A": ["M1", "M2"], "B": ["M3", "M4"]})])
        _, b2 = self.publish("C2", [self.session(
            e2, self.cand((20, 40)),
            {"C": ["M1"], "D": ["M3"]})])
        l1 = b1["lessons"][0]["lesson_id"]
        l2 = b2["lessons"][0]["lesson_id"]
        # 发布 L2 时全局求解已把 L1 见证调成 M2/M4。
        self.assertEqual(
            {p["partition"]: p["planned_machine"] for p in self.lesson(l1)["partitions"]},
            {"A": "M2", "B": "M4"})

        self.advance(10)
        s, body = self.start_lesson(l1)
        self.assertEqual(s, 201, body)
        self.assertEqual({g["partition"]: g["machine"] for g in body["grants"]},
                         {"A": "M2", "B": "M4"})

        # 到 L2 开始时刻，M1/M3 仍空闲，L2 正常开跑。
        self.advance(10)  # clock=20
        s, body2 = self.start_lesson(l2)
        self.assertEqual(s, 201, body2)
        self.assertEqual({g["partition"]: g["machine"] for g in body2["grants"]},
                         {"C": "M1", "D": "M3"})

    def test_duplicate_start_one_run_and_original_receipt_replay(self):
        exp, lesson = self._ready_lesson()
        self.advance(10)
        s1, b1 = self.start_lesson(lesson["lesson_id"], request_id="start-fixed-1")
        self.assertEqual(s1, 201)
        # 同一请求号重送：框架返回原回执，不产生第二次授予。
        s2, b2 = self.api.post(f"/lessons/{lesson['lesson_id']}/start", {},
                                request_id="start-fixed-1")
        self.assertEqual((s2, b2), (s1, b1))
        # 换请求号再次开跑：返回同一运行凭据（already_started）。
        s3, b3 = self.start_lesson(lesson["lesson_id"])
        self.assertEqual(s3, 200)
        self.assertTrue(b3["already_started"])
        self.assertEqual(b3["run_id"], b1["run_id"])
        tokens1 = {g["partition"]: g["process_token"] for g in b1["grants"]}
        tokens3 = {g["partition"]: g["process_token"] for g in b3["grants"]}
        self.assertEqual(tokens3, tokens1)
        runs = self.api.get(f"/experiments/{exp}/runs")[1]["runs"]
        self.assertEqual(len(runs), 1)

    def test_lesson_start_uses_resume_state_when_experiment_paused(self):
        self.make_machines(["M1", "M2", "M3", "M4", "M5", "M6"])
        exp = self.make_experiment()
        _, b = self.publish("C1", [self.session(
            exp, self.cand((10, 50)),
            {"P1": ["M1", "M2"], "P2": ["M3", "M4"]})])
        lid = b["lessons"][0]["lesson_id"]
        # 该实验先有一次手工运行，暂停（无进度 -> 恢复状态即初始状态）并退出。
        s, rb = self.api.post(f"/experiments/{exp}/runs",
                              {"assignments": {"P1": "M5", "P2": "M6"}})
        self.assertEqual(s, 201, rb)
        self.release_run(exp, rb["run_id"], rb["grants"])
        self.advance(10)
        s, body = self.start_lesson(lid)
        self.assertEqual(s, 201, body)
        self.assertEqual(body["mode"], "resume")
        self.assertEqual({g["partition"]: g["state_label"] for g in body["grants"]},
                         {"P1": "init-P1", "P2": "init-P2"})
        self.assertEqual(body["predecessor"], rb["run_id"])

    def test_period_end_does_not_release_unacked_machines(self):
        exp, lesson = self._ready_lesson(times=((10, 20),))
        self.advance(10)
        s, body = self.start_lesson(lesson["lesson_id"])
        self.assertEqual(s, 201)
        # 课时结束后时钟继续前进；进程未确认退出，机器仍被占用。
        self.advance(30)  # clock=40
        self.assertEqual(self.lesson(lesson["lesson_id"])["phase"],
                         "running_overtime")
        self.assertEqual(self.machine_status("M1")["status"], "occupied")
        self.assertEqual(self.machine_status("M3")["status"], "occupied")
        # 新的同实验课次若想此刻手工开跑会撞上 active 运行链；
        # 但机器层面授予仍在（exited=0）。
        grants = self.api.get(f"/experiments/{exp}/runs/{body['run_id']}")[1]["grants"]
        self.assertTrue(all(g["exited"] == 0 for g in grants))


class TestCancelAndPlan(ScheduleBase):
    def test_cancel_planned_then_cannot_start(self):
        self.make_machines(["M1", "M2"])
        exp = self.make_experiment()
        _, b = self.publish("C1", [self.session(
            exp, self.cand((10, 50)), {"P1": ["M1"], "P2": ["M2"]})])
        lid = b["lessons"][0]["lesson_id"]
        s, body = self.cancel_lesson(lid)
        self.assertEqual(s, 200, body)
        self.assertEqual(body["status"], "cancelled")
        self.assertEqual(self.lesson(lid)["phase"], "cancelled")
        # 重复取消幂等语义。
        s, body = self.cancel_lesson(lid)
        self.assertEqual(s, 200)
        self.assertTrue(body["already_cancelled"])
        # 已取消不能开跑（即使到了课时内）。
        self.advance(10)
        code, err = self.start_lesson(lid, expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(err["error"], "lesson_cancelled")
        # 取消不存在的课次 404。
        code, _ = self.api.post("/lessons/lsn_nope/cancel", {}, expect_error=True)
        self.assertEqual(code, 404)

    def test_cancel_running_rejected(self):
        self.make_machines(["M1", "M2"])
        exp = self.make_experiment()
        _, b = self.publish("C1", [self.session(
            exp, self.cand((10, 50)), {"P1": ["M1"], "P2": ["M2"]})])
        lid = b["lessons"][0]["lesson_id"]
        self.advance(10)
        self.assertEqual(self.start_lesson(lid)[0], 201)
        code, err = self.cancel_lesson(lid, expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(err["error"], "lesson_started")
        self.assertEqual(self.lesson(lid)["status"], "running")

    def test_plan_swap_and_feasibility_guard(self):
        self.make_machines(["M1", "M2", "M3", "M4", "M5"])
        e1 = self.make_experiment(name="E1", parts=[("P1", "a"), ("P2", "b")])
        e2 = self.make_experiment(name="E2", parts=[("Q1", "c")])
        _, b = self.publish("C1", [self.session(
            e1, self.cand((10, 50)),
            {"P1": ["M1", "M2"], "P2": ["M3", "M4"]})])
        lid = b["lessons"][0]["lesson_id"]
        # 调换到名单内的另一组。
        s, body = self.api.post(f"/lessons/{lid}/plan",
                                {"assignments": {"P1": "M2", "P2": "M4"}})
        self.assertEqual(s, 200, body)
        pm = {p["partition"]: p["planned_machine"]
              for p in self.lesson(lid)["partitions"]}
        self.assertEqual(pm, {"P1": "M2", "P2": "M4"})
        # 名单外机器拒绝。
        code, err = self.api.post(f"/lessons/{lid}/plan",
                                  {"assignments": {"P1": "M5", "P2": "M4"}},
                                  expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(err["error"], "machine_not_in_list")

        # 另一条重叠课次强制占用 M2；发布它时全局求解把 L1 见证调成 M1/M3
        # （已发布时段不变，未开跑机位可再次调换）。
        _, b2 = self.publish("C2", [self.session(
            e2, self.cand((20, 40)), {"Q1": ["M2"]})])
        self.assertEqual(b2["lessons"][0]["start"], 20)
        pm = {p["partition"]: p["planned_machine"]
              for p in self.lesson(lid)["partitions"]}
        self.assertEqual(pm, {"P1": "M1", "P2": "M3"})

        # 试图把 L1 的 P1 固定回 M2：与 L2 的 M2 在重叠时段冲突 -> 拒绝。
        code, err = self.api.post(f"/lessons/{lid}/plan",
                                  {"assignments": {"P1": "M2", "P2": "M3"}},
                                  expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(err["error"], "plan_infeasible")
        # 被拒绝的调换不落库：见证仍是发布 L2 后的 M1/M3。
        pm = {p["partition"]: p["planned_machine"]
              for p in self.lesson(lid)["partitions"]}
        self.assertEqual(pm, {"P1": "M1", "P2": "M3"})

        # 到课时内开跑 L1：服务器自动避开被 L2 占用的 M2，选 M1/M3。
        self.advance(10)
        s, body = self.start_lesson(lid)
        self.assertEqual(s, 201, body)
        self.assertEqual({g["partition"]: g["machine"] for g in body["grants"]},
                         {"P1": "M1", "P2": "M3"})
        # 对已开跑课次调换机位被拒。
        code, err = self.api.post(f"/lessons/{lid}/plan",
                                  {"assignments": {"P1": "M2", "P2": "M4"}},
                                  expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(err["error"], "lesson_locked")


class TestManualGuard(ScheduleBase):
    def test_manual_start_must_leave_set_for_in_window_lesson(self):
        self.make_machines(["M1", "M2", "M3", "M4"])
        e_lesson = self.make_experiment(name="课表实验")
        e_manual = self.make_experiment(name="手工实验", parts=[("X", "x"), ("Y", "y")])
        _, b = self.publish("C1", [self.session(
            e_lesson, self.cand((10, 40)),
            {"P1": ["M1", "M2"], "P2": ["M3", "M4"]})])
        lid = b["lessons"][0]["lesson_id"]
        self.advance(10)
        # 手工运行取走 M1/M3：紧急课次只剩 M2/M4 可成组 -> 允许。
        s, rb = self.api.post(f"/experiments/{e_manual}/runs",
                              {"assignments": {"X": "M1", "Y": "M3"}})
        self.assertEqual(s, 201, rb)
        # 课次开跑时 M1/M3 被占，自动选 M2/M4，剩余课表（无其他课次）成立。
        s, sb = self.start_lesson(lid)
        self.assertEqual(s, 201, sb)
        self.assertEqual({g["partition"]: g["machine"] for g in sb["grants"]},
                         {"P1": "M2", "P2": "M4"})

    def test_manual_start_starving_in_window_lesson_rejected(self):
        self.make_machines(["M1", "M2", "M3"])
        e_lesson = self.make_experiment(name="课表实验")
        e_manual = self.make_experiment(name="手工实验", parts=[("X", "x"), ("Y", "y")])
        _, b = self.publish("C1", [self.session(
            e_lesson, self.cand((10, 40)),
            {"P1": ["M1"], "P2": ["M2"]})])
        lid = b["lessons"][0]["lesson_id"]
        self.advance(10)
        # 手工取走该课次唯一的两台机器 -> 拒绝，且不创建运行。
        code, err = self.api.post(f"/experiments/{e_manual}/runs",
                                  {"assignments": {"X": "M1", "Y": "M2"}},
                                  expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(err["error"], "manual_start_blocks_lesson")
        runs = self.api.get(f"/experiments/{e_manual}/runs")[1]["runs"]
        self.assertEqual(runs, [])
        self.assertEqual(self.machine_status("M1")["status"], "idle")
        self.assertEqual(self.machine_status("M2")["status"], "idle")
        # 课次仍可在机器空出后正常开跑。
        s, sb = self.start_lesson(lid)
        self.assertEqual(s, 201, sb)

    def test_manual_start_respects_current_maintenance(self):
        self.make_machines(["M1", "M8", "M9"])
        e_manual = self.make_experiment(name="手工实验", parts=[("X", "x"), ("Y", "y")])
        self.advance(10)
        # M9 的检修窗口覆盖当前分钟，且没有任何课表使用 M9 -> 登记成功。
        s, _ = self.maintenance("M9", 10, 20)
        self.assertEqual(s, 201)
        code, err = self.api.post(f"/experiments/{e_manual}/runs",
                                  {"assignments": {"X": "M9", "Y": "M8"}},
                                  expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(err["error"], "machine_under_maintenance")
        # 改用无检修机器可开。
        s, rb = self.api.post(f"/experiments/{e_manual}/runs",
                              {"assignments": {"X": "M1", "Y": "M8"}})
        self.assertEqual(s, 201, rb)

    def test_future_lesson_not_restricted_by_manual_grab(self):
        self.make_machines(["M1", "M2"])
        e_lesson = self.make_experiment()
        e_manual = self.make_experiment(name="手工实验", parts=[("X", "x"), ("Y", "y")])
        # 课次在很远的未来；当前分钟 0。
        _, b = self.publish("C1", [self.session(
            e_lesson, self.cand((100, 140)),
            {"P1": ["M1"], "P2": ["M2"]})])
        self.assertEqual(b["lessons"][0]["phase"], "upcoming")
        # 手工运行此刻占用 M1/M2（临时余量）；未来课次仍按日历保留安排，
        # 到场时再看实际退机，故手工开跑不被余量保护拒绝。
        s, rb = self.api.post(f"/experiments/{e_manual}/runs",
                              {"assignments": {"X": "M1", "Y": "M2"}})
        self.assertEqual(s, 201, rb)

    def test_manual_start_respects_started_lesson_lock_after_early_ack(self):
        self.make_machines(["M1", "M2", "M3"])
        e_lesson = self.make_experiment(name="课表实验")
        e_manual = self.make_experiment(name="手工实验", parts=[("X", "x"), ("Y", "y")])
        _, b = self.publish("C1", [self.session(
            e_lesson, self.cand((10, 50)),
            {"P1": ["M1"], "P2": ["M3"]})])
        lid = b["lessons"][0]["lesson_id"]
        self.advance(10)
        s, sb = self.start_lesson(lid)
        self.assertEqual(s, 201, sb)
        rid = sb["run_id"]
        t_p1 = {g["partition"]: g["process_token"] for g in sb["grants"]}["P1"]

        # 课次运行被暂停、P1 进程确认退出：M1 在物理层已归还（idle），
        # 但课次仍 running，M1 在日历上固定到课时结束。
        self.api.post(f"/experiments/{e_lesson}/runs/{rid}/pause", {})
        self.api.post("/process/shutdown/ack", {}, token=t_p1)
        self.assertEqual(self.machine_status("M1")["status"], "idle")
        self.assertEqual(self.lesson(lid)["status"], "running")

        # 手工开跑试图占用 M1（配 M2）：必须被已开课次机位锁拒绝。
        code, err = self.api.post(f"/experiments/{e_manual}/runs",
                                  {"assignments": {"X": "M1", "Y": "M2"}},
                                  expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(err["error"], "machine_locked_by_lesson")
        self.assertEqual(self.api.get(f"/experiments/{e_manual}/runs")[1]["runs"], [])

        # 改用不与课次固定机位重叠的 M2（M3 仍被 P2 授予占用）可以开跑。
        code, err = self.api.post(f"/experiments/{e_manual}/runs",
                                  {"assignments": {"X": "M2", "Y": "M2"}},
                                  expect_error=True)
        self.assertEqual(code, 409)  # 同运行内机器重复
        s, rb = self.api.post(f"/experiments/{e_manual}/runs",
                              {"assignments": {"X": "M2", "Y": "M1"}},
                              expect_error=True)
        # M1 仍被日历锁拒绝。
        self.assertEqual(s, 409)


class TestIdempotencyRestart(ScheduleBase):
    def test_publish_and_start_replay_and_restart(self):
        self.make_machines(["M1", "M2", "M3", "M4"])
        exp = self.make_experiment()
        pub_body = {"class_id": "C-REST", "sessions": [
            self.session(exp, self.cand((10, 50)),
                         {"P1": ["M1", "M2"], "P2": ["M3", "M4"]})]}
        s1, b1 = self.api.post("/schedules", pub_body, request_id="pub-rest-1")
        self.assertEqual(s1, 201)
        sid = b1["schedule_id"]
        lid = b1["lessons"][0]["lesson_id"]

        self.advance(10)
        s2, b2 = self.start_lesson(lid, request_id="start-rest-1")
        self.assertEqual(s2, 201)
        run_id = b2["run_id"]

        # 重启服务：同一数据库，时钟、课表、运行凭据全部保留。
        self.restart()
        self.assertEqual(self.clock(), 10)
        detail = self.schedule_detail(sid)
        self.assertEqual(detail["schedule"]["class_id"], "C-REST")
        l = detail["lessons"][0]
        self.assertEqual(l["status"], "running")
        self.assertEqual(l["run_id"], run_id)
        # token 持久化，进程仍可查询停机状态。
        token = b2["grants"][0]["process_token"]
        sd = self.api.get("/process/shutdown", token=token)[1]
        self.assertEqual(sd["run_id"], run_id)
        # 发布重送返回原回执（同一 schedule_id）。
        s3, b3 = self.api.post("/schedules", pub_body, request_id="pub-rest-1")
        self.assertEqual((s3, b3), (s1, b1))
        # 开跑重送返回原 201 回执与原 token。
        s4, b4 = self.api.post(f"/lessons/{lid}/start", {},
                                request_id="start-rest-1")
        self.assertEqual((s4, b4), (s2, b2))
        # 没有产生第二条课次/运行。
        self.assertEqual(len(self.api.get("/schedules")[1]["schedules"]), 1)
        self.assertEqual(len(self.api.get(f"/experiments/{exp}/runs")[1]["runs"]), 1)

    def test_publish_request_id_reuse_changed_body_conflict(self):
        self.make_machines(["M1", "M2"])
        exp = self.make_experiment()
        body_a = {"class_id": "C1", "sessions": [
            self.session(exp, self.cand((10, 20)),
                         {"P1": ["M1"], "P2": ["M2"]})]}
        s, _ = self.api.post("/schedules", body_a, request_id="pub-rid")
        self.assertEqual(s, 201)
        body_b = {"class_id": "C2", "sessions": [
            self.session(exp, self.cand((30, 40)),
                         {"P1": ["M1"], "P2": ["M2"]})]}
        code, err = self.api.post("/schedules", body_b, request_id="pub-rid",
                                  expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(err["error"], "request_id_conflict")

    def test_concurrent_lesson_start_only_one_run(self):
        self.make_machines(["M1", "M2"])
        exp = self.make_experiment()
        _, b = self.publish("C1", [self.session(
            exp, self.cand((10, 50)), {"P1": ["M1"], "P2": ["M2"]})])
        lid = b["lessons"][0]["lesson_id"]
        self.advance(10)

        results = []

        def attempt():
            try:
                s, body = self.start_lesson(lid)
                results.append((s, body.get("run_id"), body.get("already_started")))
            except AssertionError as e:  # 意外 HTTP 错误
                results.append(("error", str(e), None))

        threads = [threading.Thread(target=attempt) for _ in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)

        started = [r for r in results if r[0] == 201]
        replay = [r for r in results if r[0] == 200 and r[2]]
        errors = [r for r in results if r[0] == "error"]
        self.assertEqual(errors, [])
        self.assertEqual(len(started), 1, results)
        self.assertEqual(len(replay), 4, results)
        run_ids = {r[1] for r in results}
        self.assertEqual(len(run_ids), 1)
        runs = self.api.get(f"/experiments/{exp}/runs")[1]["runs"]
        self.assertEqual(len(runs), 1)
        self.assertEqual(runs[0]["id"], started[0][1])


if __name__ == "__main__":
    unittest.main(verbosity=2)
