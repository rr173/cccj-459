"""自习机时授权与核销的端到端可复跑测试。

在进程内启动真实 HTTP 服务（与 test_schedule.py 同一套网络栈），用逻辑分钟
时钟驱动机时核销。运行：

    cd traffic-sim-lab
    python3 -I -m unittest -v tests.test_quotas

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
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

import server  # noqa: E402


class Client:
    def __init__(self, base_url: str):
        self.base_url = base_url

    def _call(self, method, path, body=None, token=None):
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
            with urllib.request.urlopen(req, timeout=15) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read().decode("utf-8"))

    def post(self, path, body, token=None, request_id=None):
        body = dict(body)
        body.setdefault("request_id", request_id or uuid.uuid4().hex)
        return self._call("POST", path, body, token)

    def get(self, path, token=None):
        return self._call("GET", path, None, token)


class QuotaBase(unittest.TestCase):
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
    def machines(self, names):
        for n in names:
            s, b = self.api.post("/machines", {"name": n})
            self.assertEqual(s, 201, b)

    def experiment(self, name=None, parts=("A", "B")):
        s, b = self.api.post("/experiments", {
            "name": name or f"exp-{uuid.uuid4().hex[:6]}",
            "partitions": [{"name": p, "initial_state": f"init-{p}"} for p in parts],
        })
        self.assertEqual(s, 201, b)
        return b["experiment_id"]

    def allocation(self, groups, start, end, total, name="", request_id=None):
        body = {"groups": groups, "start": start, "end": end,
                "total_minutes": total, "name": name}
        s, b = self.api.post("/quota-allocations", body, request_id=request_id)
        return s, b

    def study_start(self, exp_id, group, pair, deadline, request_id=None):
        return self.api.post(
            f"/experiments/{exp_id}/study-runs",
            {"group_id": group, "deadline_minute": deadline,
             "assignments": {"A": pair[0], "B": pair[1]}},
            request_id=request_id)

    def advance(self, **kw):
        s, b = self.api.post("/clock/advance", kw)
        self.assertEqual(s, 200, b)
        return b

    def alloc_view(self, aid):
        s, b = self.api.get(f"/quota-allocations/{aid}")
        self.assertEqual(s, 200, b)
        return b["allocation"]

    def study_view(self, rid):
        s, b = self.api.get(f"/study-runs/{rid}")
        self.assertEqual(s, 200, b)
        return b["study_run"]


class TestAllocationRegistration(QuotaBase):
    def test_register_and_query(self):
        self.machines(["PC-01"])
        s, b = self.allocation(["G1", "G2"], 0, 100, 50, name="晚自习机时")
        self.assertEqual(s, 201, b)
        a = b["allocation"]
        self.assertTrue(a["allocation_id"].startswith("qa_"))
        self.assertEqual(a["groups"], ["G1", "G2"])
        self.assertEqual(a["interval"], [0, 100])
        self.assertEqual(a["total_minutes"], 50)
        self.assertEqual(a["used_minutes"], 0)
        self.assertEqual(a["reserved_minutes"], 0)
        self.assertEqual(a["available_minutes"], 50)

        s, b = self.api.get("/quota-allocations")
        self.assertEqual(s, 200)
        self.assertEqual(len(b["allocations"]), 1)
        # 小组过滤
        s, b = self.api.get("/quota-allocations?group_id=G2")
        self.assertEqual(len(b["allocations"]), 1)
        s, b = self.api.get("/quota-allocations?group_id=G9")
        self.assertEqual(b["allocations"], [])

    def test_bad_registration(self):
        self.machines(["PC-01"])
        s, b = self.allocation([], 0, 10, 5)
        self.assertEqual(s, 400)
        self.assertEqual(b["error"], "bad_request")
        s, b = self.allocation(["G1"], 10, 10, 5)  # 空区间
        self.assertEqual(s, 400)
        s, b = self.allocation(["G1"], 0, 10, -1)  # 负总额
        self.assertEqual(s, 400)
        s, b = self.allocation(["G1"], -1, 10, 5)
        self.assertEqual(s, 400)
        s, b = self.api.post("/quota-allocations",
                             {"groups": "G1", "start": 0, "end": 10})  # 缺总额
        self.assertEqual(s, 400)


class TestStudyStartCoverage(QuotaBase):
    def test_basic_authorization_and_plan(self):
        self.machines(["PC-01", "PC-02"])
        eid = self.experiment()
        s, b = self.allocation(["G1"], 0, 100, 40)
        aid = b["allocation"]["allocation_id"]

        s, b = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=10)
        self.assertEqual(s, 201, b)
        self.assertEqual(b["authorization_interval"], [0, 10])
        # 2 台 * 10 分钟 = 20 单位，全部落在唯一拨款上。
        self.assertEqual(b["coverage_plan"],
                         [{"allocation_id": aid, "units": 20,
                           "minute_ranges": [[0, 10]]}])
        a = self.alloc_view(aid)
        self.assertEqual(a["reserved_minutes"], 20)
        self.assertEqual(a["available_minutes"], 20)

        # 同一实验不能并发两个运行（既有约束），且运行详情附带机时小结。
        rid = b["run_id"]
        s, b = self.api.get(f"/experiments/{eid}/runs/{rid}")
        self.assertEqual(s, 200)
        self.assertEqual(b["quota"]["group_id"], "G1")
        self.assertEqual(b["quota"]["authorization_interval"], [0, 10])
        self.assertEqual(b["run"]["source"], "study")

    def test_insufficient_total_rejected(self):
        self.machines(["PC-01", "PC-02"])
        eid = self.experiment()
        self.allocation(["G1"], 0, 100, 19)  # 差 1 个单位
        s, b = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=10)
        self.assertEqual(s, 409)
        self.assertEqual(b["error"], "quota_insufficient_coverage")
        # 被拒后没有发放机位、没有残留运行 / 预留。
        s, b = self.api.get("/study-runs")
        self.assertEqual(b["study_runs"], [])
        s, b = self.api.get("/machines")
        self.assertTrue(all(m["status"] == "idle" for m in b["machines"]))

    def test_unknown_group_has_no_coverage(self):
        self.machines(["PC-01", "PC-02"])
        eid = self.experiment()
        self.allocation(["G1"], 0, 100, 100)
        s, b = self.study_start(eid, "G-OTHER", ("PC-01", "PC-02"), deadline=10)
        self.assertEqual(s, 409)
        self.assertEqual(b["error"], "quota_insufficient_coverage")

    def test_window_boundary_minute_end_excluded(self):
        self.machines(["PC-01", "PC-02"])
        eid = self.experiment()
        # 拨款 [0,10)：分钟 10 不在区间内。
        self.allocation(["G1"], 0, 10, 20)
        s, b = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=11)
        self.assertEqual(s, 409)
        self.assertEqual(b["error"], "quota_insufficient_coverage")
        # 截止 10 恰好只用到分钟 0..9。
        s, b = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=10)
        self.assertEqual(s, 201, b)

    def test_window_not_started(self):
        self.machines(["PC-01", "PC-02"])
        eid = self.experiment()
        # 拨款分钟 5 才生效；当前分钟 0 开跑需要分钟 0..4，无覆盖。
        self.allocation(["G1"], 5, 15, 20)
        s, b = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=10)
        self.assertEqual(s, 409)
        self.advance(minutes=5)
        s, b = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=10)
        self.assertEqual(s, 201, b)

    def test_split_across_multiple_allocations(self):
        self.machines(["PC-01", "PC-02"])
        eid = self.experiment()
        # 两笔同组拨款：a1 更早到期（贪心优先用尽），a2 寿命更长兜底。
        s, b1 = self.allocation(["G1"], 0, 8, 10, name="小额早到期")
        a1 = b1["allocation"]["allocation_id"]
        s, b2 = self.allocation(["G1"], 0, 20, 30, name="大额")
        a2 = b2["allocation"]["allocation_id"]
        # 需求 20：两笔一起才能覆盖。
        s, b = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=10)
        self.assertEqual(s, 201, b)
        plan = {p["allocation_id"]: p for p in b["coverage_plan"]}
        self.assertEqual(sum(p["units"] for p in plan.values()), 20)
        # a1 最早到期被优先用尽（分钟 0..4 共 10 单位），余下由 a2 承担。
        self.assertEqual(plan[a1]["units"], 10)
        self.assertEqual(plan[a1]["minute_ranges"], [[0, 5]])
        self.assertEqual(plan[a2]["units"], 10)
        self.assertEqual(plan[a2]["minute_ranges"], [[5, 10]])

    def test_split_across_different_time_windows(self):
        self.machines(["PC-01", "PC-02"])
        eid = self.experiment()
        s, b1 = self.allocation(["G1"], 0, 5, 10)   # 分钟 0..4
        a1 = b1["allocation"]["allocation_id"]
        s, b2 = self.allocation(["G1"], 5, 10, 10)  # 分钟 5..9
        a2 = b2["allocation"]["allocation_id"]
        s, b = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=10)
        self.assertEqual(s, 201, b)
        plan = {p["allocation_id"]: p for p in b["coverage_plan"]}
        self.assertEqual(plan[a1]["minute_ranges"], [[0, 5]])
        self.assertEqual(plan[a2]["minute_ranges"], [[5, 10]])

    def test_concurrent_runs_share_pool_and_full_cover_required(self):
        # 两个实验（同一小组）并行自习：总额须同时覆盖两条运行。
        self.machines(["PC-01", "PC-02", "PC-03", "PC-04"])
        e1, e2 = self.experiment(), self.experiment()
        s, b = self.allocation(["G1"], 0, 100, 30)  # 每条运行需 20
        aid = b["allocation"]["allocation_id"]
        s, b1 = self.study_start(e1, "G1", ("PC-01", "PC-02"), deadline=10)
        self.assertEqual(s, 201, b1)
        s, b2 = self.study_start(e2, "G1", ("PC-03", "PC-04"), deadline=10)
        self.assertEqual(s, 409)
        self.assertEqual(b2["error"], "quota_insufficient_coverage")
        # 额度提到 40 后两条都能放下。
        s, b = self.api.post(f"/quota-allocations/{aid}/adjust",
                             {"total_minutes": 40})
        self.assertEqual(s, 200, b)
        s, b2 = self.study_start(e2, "G1", ("PC-03", "PC-04"), deadline=10)
        self.assertEqual(s, 201, b2)

    def test_machine_conditions_unchanged(self):
        self.machines(["PC-01", "PC-02", "PC-03", "PC-04"])
        eid = self.experiment()
        self.allocation(["G1"], 0, 100, 100)
        # 占用中的机器不能再授。
        s, b = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=10)
        self.assertEqual(s, 201, b)
        other = self.experiment()
        s, b = self.study_start(other, "G1", ("PC-01", "PC-03"), deadline=10)
        self.assertEqual(s, 409)
        self.assertEqual(b["error"], "machine_unavailable")
        # 检修中的机器拒绝。
        s, b = self.api.post("/maintenance",
                             {"machine": "PC-04", "start": 0, "end": 10})
        self.assertEqual(s, 201, b)
        s, b = self.study_start(other, "G1", ("PC-03", "PC-04"), deadline=10)
        self.assertEqual(s, 409)
        self.assertEqual(b["error"], "machine_under_maintenance")

    def test_deadline_must_be_later_than_now(self):
        self.machines(["PC-01", "PC-02"])
        eid = self.experiment()
        self.allocation(["G1"], 0, 100, 100)
        s, b = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=0)
        self.assertEqual(s, 409)
        self.assertEqual(b["error"], "deadline_in_past")
        self.advance(minutes=5)
        s, b = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=5)
        self.assertEqual(s, 409)
        self.assertEqual(b["error"], "deadline_in_past")

    def test_cross_group_pool_complete_coverage(self):
        # 端到端复现贪心反例：拨款 X 服务 {G1,G2} 总额 5（早到期），
        # 拨款 Y 只服务 G2 总额 5。先开 G2（每分钟 2 单位、3 分钟需 6），
        # 再开 G1（每分钟 2 单位、2 分钟需 4）。最大流完整求解应让两条运行
        # 都放行（具体分笔是多种合法扣法之一，只校验不变量）。
        self.machines(["PC-01", "PC-02", "PC-03", "PC-04"])
        e1, e2 = self.experiment(), self.experiment()
        s, bx = self.allocation(["G1", "G2"], 0, 10, 5)
        x = bx["allocation"]["allocation_id"]
        s, by = self.allocation(["G2"], 0, 10, 5)
        y = by["allocation"]["allocation_id"]
        s, r_g2 = self.study_start(e2, "G2", ("PC-03", "PC-04"), deadline=3)
        self.assertEqual(s, 201, r_g2)
        s, r_g1 = self.study_start(e1, "G1", ("PC-01", "PC-02"), deadline=2)
        self.assertEqual(s, 201, r_g1)  # 贪心会在此误判 409，最大流正确放行
        # G1 只能由 X 承担（Y 的名单不含 G1），因此 X 至少要留给 G1 4 单位。
        g1 = self.study_view(r_g1["run_id"])
        g1_sources = {p["allocation_id"] for p in g1["remaining_plan"]}
        self.assertEqual(g1_sources, {x})
        # 核销后两笔拨款合计 10，每笔不超过其总额，且 G1 的 4 单位全部落在 X。
        b = self.advance(minutes=3)
        self.assertEqual(
            sum(item["machine_minutes"] for item in b["settlement"]["settled"]),
            10)
        used_x, used_y = (self.alloc_view(x)["used_minutes"],
                          self.alloc_view(y)["used_minutes"])
        self.assertLessEqual(used_x, 5)
        self.assertLessEqual(used_y, 5)
        self.assertEqual(used_x + used_y, 10)
        g1_after = self.study_view(r_g1["run_id"])
        self.assertEqual(g1_after["usage"]["used_machine_minutes"], 4)
        self.assertEqual(
            {d["allocation_id"] for d in g1_after["usage"]["deductions"]}, {x})
        # Y 只可能服务 G2。
        g2_after = self.study_view(r_g2["run_id"])
        for d in g2_after["usage"]["deductions"]:
            self.assertIn(d["allocation_id"], (x, y))

    def test_manual_run_remains_free(self):        # 普通手工开跑不计费、不建自习记录，即使没有任何拨款。
        self.machines(["PC-01", "PC-02"])
        eid = self.experiment()
        s, b = self.api.post(f"/experiments/{eid}/runs",
                             {"assignments": {"A": "PC-01", "B": "PC-02"}})
        self.assertEqual(s, 201, b)
        rid = b["run_id"]
        s, b = self.api.get(f"/experiments/{eid}/runs/{rid}")
        self.assertNotIn("quota", b)
        s, b = self.api.get("/study-runs")
        self.assertEqual(b["study_runs"], [])
        b = self.advance(minutes=3)
        self.assertEqual(b["settlement"], {"settled": [], "auto_paused": []})


class TestClockSettlement(QuotaBase):
    def _two_machine_run(self, total=40, deadline=10):
        self.machines(["PC-01", "PC-02"])
        eid = self.experiment()
        s, b = self.allocation(["G1"], 0, 100, total)
        aid = b["allocation"]["allocation_id"]
        s, run = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=deadline)
        self.assertEqual(s, 201, run)
        return eid, aid, run

    def test_usage_registered_minute_by_minute(self):
        eid, aid, run = self._two_machine_run(total=40, deadline=10)
        rid = run["run_id"]
        b = self.advance(minutes=5)
        settled = b["settlement"]["settled"]
        self.assertEqual(len(settled), 1)
        self.assertEqual(settled[0]["from_minute"], 0)
        self.assertEqual(settled[0]["to_minute"], 5)
        self.assertEqual(settled[0]["machine_minutes"], 10)  # 2 台 * 5 分钟
        a = self.alloc_view(aid)
        self.assertEqual(a["used_minutes"], 10)
        self.assertEqual(a["reserved_minutes"], 10)
        self.assertEqual(a["available_minutes"], 20)
        sr = self.study_view(rid)
        self.assertEqual(sr["usage"]["used_machine_minutes"], 10)
        self.assertEqual(sr["usage"]["deductions"][0]["minute_ranges"], [[0, 5]])
        self.assertEqual(sr["remaining_plan"][0]["minute_ranges"], [[5, 10]])

    def test_deadline_auto_pause_and_capped_billing(self):
        eid, aid, run = self._two_machine_run(total=40, deadline=10)
        rid = run["run_id"]
        # 一次越过截止分钟。
        b = self.advance(minute=15)
        self.assertEqual(b["minute"], 15)
        # 只计到截止分钟 10：2 台 * 10 = 20。
        a = self.alloc_view(aid)
        self.assertEqual(a["used_minutes"], 20)
        self.assertEqual(a["reserved_minutes"], 0)
        auto = b["settlement"]["auto_paused"]
        self.assertEqual(len(auto), 1)
        self.assertEqual(auto[0]["run_id"], rid)
        self.assertEqual(auto[0]["paused_at_minute"], 10)
        # 运行已暂停，凭据失效；再次推进不产生新费用。
        s, r = self.api.get(f"/experiments/{eid}/runs/{rid}")
        self.assertEqual(r["run"]["status"], "paused")
        b2 = self.advance(minutes=10)
        self.assertEqual(b2["settlement"], {"settled": [], "auto_paused": []})
        self.assertEqual(self.alloc_view(aid)["used_minutes"], 20)
        # 旧凭据不能再推进仿真。
        token = run["grants"][0]["process_token"]
        s, b = self.api.post("/process/messages",
                             {"channel_id": "ch_x", "content": "z"}, token=token)
        self.assertEqual(s, 409)
        self.assertEqual(b["error"], "run_not_active")

    def test_multiple_deadlines_in_one_jump(self):
        self.machines(["PC-01", "PC-02", "PC-03", "PC-04"])
        e1, e2 = self.experiment(), self.experiment()
        s, b = self.allocation(["G1"], 0, 100, 40)
        aid = b["allocation"]["allocation_id"]
        s, r1 = self.study_start(e1, "G1", ("PC-01", "PC-02"), deadline=5)
        self.assertEqual(s, 201)
        s, r2 = self.study_start(e2, "G1", ("PC-03", "PC-04"), deadline=8)
        self.assertEqual(s, 201)
        # 时钟一次从 0 跳到 12：各运行只用到自己的截止分钟。
        b = self.advance(minute=12)
        used = {x["run_id"]: x["machine_minutes"]
                for x in b["settlement"]["settled"]}
        self.assertEqual(used[r1["run_id"]], 10)  # 2 * [0,5)
        self.assertEqual(used[r2["run_id"]], 16)  # 2 * [0,8)
        paused = {x["run_id"] for x in b["settlement"]["auto_paused"]}
        self.assertEqual(paused, {r1["run_id"], r2["run_id"]})
        self.assertEqual(self.alloc_view(aid)["used_minutes"], 26)

    def test_early_pause_releases_unused_quota(self):
        self.machines(["PC-01", "PC-02", "PC-03", "PC-04"])
        e1, e2 = self.experiment(), self.experiment()
        s, b = self.allocation(["G1"], 0, 100, 40)
        aid = b["allocation"]["allocation_id"]
        s, r1 = self.study_start(e1, "G1", ("PC-01", "PC-02"), deadline=10)
        self.assertEqual(s, 201)
        self.advance(minutes=4)
        # 分钟 4 手动暂停：计费终点收缩到 4，释放 [4,10) 的 12 单位预留。
        s, p = self.api.post(f"/experiments/{e1}/runs/{r1['run_id']}/pause", {})
        self.assertEqual(s, 200, p)
        self.assertEqual(p["study_billing"]["billing_end_minute"], 4)
        self.assertEqual(p["study_billing"]["stopped_early"], True)
        a = self.alloc_view(aid)
        self.assertEqual(a["used_minutes"], 8)   # 2 * 4
        self.assertEqual(a["reserved_minutes"], 0)
        # 旧进程确认退出前机位仍占；确认退出不计机时。
        token = r1["grants"][0]["process_token"]
        s, m = self.api.get("/machines")
        self.assertTrue(any(x["name"] == "PC-01" and x["status"] == "pending_exit"
                            for x in m["machines"]))
        before = self.alloc_view(aid)["used_minutes"]
        s, ack = self.api.post("/process/shutdown/ack", {}, token=token)
        self.assertEqual(s, 200, ack)
        self.advance(minutes=3)
        self.assertEqual(self.alloc_view(aid)["used_minutes"], before)
        # 释放的额度可安排给新运行（分钟 7 起、截止 10，需 6 单位）。
        for g in r1["grants"][1:]:
            self.api.post("/process/shutdown/ack", {}, token=g["process_token"])
        s, r2 = self.study_start(e2, "G1", ("PC-01", "PC-02"), deadline=10)
        self.assertEqual(s, 201, r2)

    def test_waiting_exit_occupies_machine_but_no_billing(self):
        eid, aid, run = self._two_machine_run()
        rid = run["run_id"]
        self.advance(minute=10)  # 自动暂停
        # 不确认退出：机器仍占，但再推进不收费。
        s, m = self.api.get("/machines")
        self.assertTrue(all(x["status"] == "pending_exit" for x in m["machines"]))
        used = self.alloc_view(aid)["used_minutes"]
        self.advance(minutes=20)  # 时钟到分钟 30
        self.assertEqual(self.alloc_view(aid)["used_minutes"], used)
        # 新机位申请拿不到未退出的机器（截止分钟取未来时刻，先过时间校验）。
        other = self.experiment()
        s, b = self.study_start(other, "G1", ("PC-01", "PC-02"), deadline=40)
        self.assertEqual(s, 409)
        self.assertEqual(b["error"], "machine_unavailable")

class TestAdjustmentProtection(QuotaBase):
    def test_cannot_lower_below_used(self):
        self.machines(["PC-01", "PC-02"])
        eid = self.experiment()
        s, b = self.allocation(["G1"], 0, 100, 40)
        aid = b["allocation"]["allocation_id"]
        s, run = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=10)
        self.assertEqual(s, 201)
        self.advance(minutes=5)  # 已核销 10
        s, b = self.api.post(f"/quota-allocations/{aid}/adjust",
                             {"total_minutes": 9})
        self.assertEqual(s, 409)
        self.assertEqual(b["error"], "quota_total_below_used")

    def test_cannot_break_remaining_commitments(self):
        self.machines(["PC-01", "PC-02"])
        eid = self.experiment()
        s, b = self.allocation(["G1"], 0, 100, 40)
        aid = b["allocation"]["allocation_id"]
        s, run = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=10)
        self.assertEqual(s, 201)
        self.advance(minutes=5)  # 已用 10，剩余承诺 10
        # 总额 15：已用 10 后只剩 5，无法覆盖剩余 10 -> 拒绝且不改库。
        s, b = self.api.post(f"/quota-allocations/{aid}/adjust",
                             {"total_minutes": 15})
        self.assertEqual(s, 409)
        self.assertEqual(b["error"], "quota_adjust_conflict")
        self.assertEqual(self.alloc_view(aid)["total_minutes"], 40)
        # 总额 20 恰好保住（10 已用 + 10 剩余）。
        s, b = self.api.post(f"/quota-allocations/{aid}/adjust",
                             {"total_minutes": 20})
        self.assertEqual(s, 200, b)
        self.assertEqual(self.alloc_view(aid)["total_minutes"], 20)

    def test_adjust_unknown_allocation_404(self):
        s, b = self.api.post("/quota-allocations/qa_nope/adjust",
                             {"total_minutes": 1})
        self.assertEqual(s, 404)
        self.assertEqual(b["error"], "quota_not_found")

    def test_zero_total_allows_no_new_run(self):
        self.machines(["PC-01", "PC-02"])
        eid = self.experiment()
        s, b = self.allocation(["G1"], 0, 100, 0)
        aid = b["allocation"]["allocation_id"]
        s, b = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=10)
        self.assertEqual(s, 409)
        self.assertEqual(b["error"], "quota_insufficient_coverage")
        # 上调后即可开跑。
        s, b = self.api.post(f"/quota-allocations/{aid}/adjust",
                             {"total_minutes": 20})
        self.assertEqual(s, 200)
        s, b = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=10)
        self.assertEqual(s, 201, b)


class TestReservationRearrangement(QuotaBase):
    def test_unused_quota_rearranged_but_usage_immutable(self):
        # 两条运行 + 两笔拨款：早到期拨款 X 必须优先让给短窗口运行，
        # 第二条运行加入时未用预留被整体重排；已核销的扣款不可改挂。
        self.machines(["PC-01", "PC-02", "PC-03", "PC-04"])
        e1, e2 = self.experiment(), self.experiment()
        s, bx = self.allocation(["G1"], 0, 10, 20)
        x = bx["allocation"]["allocation_id"]
        s, by = self.allocation(["G1"], 0, 20, 40)
        y = by["allocation"]["allocation_id"]
        # 运行一：截止 10，需 20；此刻全部由 X 承担（最早到期优先）。
        s, r1 = self.study_start(e1, "G1", ("PC-01", "PC-02"), deadline=10)
        self.assertEqual(s, 201, r1)
        before = {p["allocation_id"] for p in r1["coverage_plan"]}
        self.assertEqual(before, {x})
        # 运行二：截止 20，需 40。整体重排后必须可行（X 让一部分给运行一，
        # 余额由 Y 兜底）；两笔的预留总量都不超总额。
        s, r2 = self.study_start(e2, "G1", ("PC-03", "PC-04"), deadline=20)
        self.assertEqual(s, 201, r2)
        ax, ay = self.alloc_view(x), self.alloc_view(y)
        self.assertLessEqual(ax["reserved_minutes"], 20)
        self.assertLessEqual(ay["reserved_minutes"], 40)
        self.assertEqual(ax["reserved_minutes"] + ay["reserved_minutes"], 60)
        # 核销几分钟后，已用记录只增不减、不会因后续操作改挂拨款。
        self.advance(minutes=3)
        used_snapshot = {
            aid: self.alloc_view(aid)["used_minutes"] for aid in (x, y)}
        # 新增第三笔拨款（30 单位），再开一条短运行触发整体重排；
        # 重排只影响未用预留，不动已核销。
        s, r3_plan = self.allocation(["G1"], 0, 30, 30)
        z = r3_plan["allocation"]["allocation_id"]
        e3 = self.experiment()
        self.machines(["PC-05", "PC-06"])
        s, _r3 = self.study_start(e3, "G1", ("PC-05", "PC-06"), deadline=8)
        self.assertEqual(s, 201)
        for aid in (x, y):
            self.assertEqual(
                self.alloc_view(aid)["used_minutes"], used_snapshot[aid],
                "已核销用量在预留重排后保持不变")
        # 每个已核销分钟仍能在某笔拨款上追溯到原始扣款。
        for rid in (r1["run_id"], r2["run_id"]):
            view = self.study_view(rid)
            self.assertGreater(view["usage"]["used_machine_minutes"], 0)
            self.assertTrue(view["usage"]["deductions"])
        _ = z  # 第三笔拨款参与重排即可，断言重点在不变量。


class TestIdempotencyRestartConcurrency(QuotaBase):
    def test_replayed_start_does_not_duplicate(self):
        self.machines(["PC-01", "PC-02"])
        eid = self.experiment()
        self.allocation(["G1"], 0, 100, 40)
        body = {"request_id": "study-idem-1", "group_id": "G1",
                "deadline_minute": 10,
                "assignments": {"A": "PC-01", "B": "PC-02"}}
        s1, b1 = self.api.post(f"/experiments/{eid}/study-runs", body)
        s2, b2 = self.api.post(f"/experiments/{eid}/study-runs", body)
        self.assertEqual((s1, s2), (201, 201))
        self.assertEqual(b1["run_id"], b2["run_id"])
        self.assertEqual(b1["grants"], b2["grants"])
        s, b = self.api.get("/study-runs")
        self.assertEqual(len(b["study_runs"]), 1)
        # 同号异体冲突。
        other = dict(body, deadline_minute=11)
        s, b = self.api.post(f"/experiments/{eid}/study-runs", other)
        self.assertEqual(s, 409)
        self.assertEqual(b["error"], "request_id_conflict")

    def test_replayed_settlement_no_double_charge(self):
        self.machines(["PC-01", "PC-02"])
        eid = self.experiment()
        s, b = self.allocation(["G1"], 0, 100, 40)
        aid = b["allocation"]["allocation_id"]
        s, run = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=10)
        self.assertEqual(s, 201)
        body = {"request_id": "clk-idem-1", "minutes": 5}
        s1, b1 = self.api.post("/clock/advance", body)
        s2, b2 = self.api.post("/clock/advance", body)
        self.assertEqual(s1, s2, 200)
        self.assertEqual(b1, b2)
        self.assertEqual(self.alloc_view(aid)["used_minutes"], 10)

    def test_restart_preserves_authorization_and_settles(self):
        self.machines(["PC-01", "PC-02"])
        eid = self.experiment()
        s, b = self.allocation(["G1"], 0, 100, 40)
        aid = b["allocation"]["allocation_id"]
        s, run = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=10)
        rid = run["run_id"]
        self.advance(minutes=3)
        self.restart()
        # 重启后预留 / 已用 / 时钟全部恢复。
        self.assertEqual(self.alloc_view(aid)["used_minutes"], 6)
        self.assertEqual(self.alloc_view(aid)["reserved_minutes"], 14)
        s, b = self.api.get("/clock")
        self.assertEqual(b["minute"], 3)
        # 继续推进：到截止分钟自动暂停并核销余下机时。
        b = self.advance(minute=10)
        paused = {x["run_id"] for x in b["settlement"]["auto_paused"]}
        self.assertIn(rid, paused)
        self.assertEqual(self.alloc_view(aid)["used_minutes"], 20)
        sr = self.study_view(rid)
        self.assertEqual(sr["status"], "paused")
        self.assertEqual(sr["authorization"]["interval"], [0, 10])

    def test_concurrent_starts_serialized_within_total(self):
        # 8 个实验抢一笔总额 60 的拨款：每条运行需 20，恰好 3 条成功。
        names = [f"PC-{i:02d}" for i in range(1, 17)]
        self.machines(names)
        eids = [self.experiment() for _ in range(8)]
        s, b = self.allocation(["G1"], 0, 100, 60)
        aid = b["allocation"]["allocation_id"]

        def attempt(i):
            eid = eids[i]
            return self.study_start(
                eid, "G1", (names[2 * i], names[2 * i + 1]), deadline=10,
                request_id=f"conc-start-{i}")

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(attempt, range(8)))
        codes = sorted(s for s, _ in results)
        self.assertEqual(codes.count(201), 3)
        self.assertEqual(codes.count(409), 5)
        a = self.alloc_view(aid)
        self.assertEqual(a["reserved_minutes"], 60)
        self.assertEqual(a["available_minutes"], 0)

    def test_concurrent_clock_advances_charge_exactly_once(self):
        self.machines(["PC-01", "PC-02"])
        eid = self.experiment()
        s, b = self.allocation(["G1"], 0, 100, 100)
        aid = b["allocation"]["allocation_id"]
        s, run = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=20)
        self.assertEqual(s, 201)

        def advance(i):
            return self.api.post("/clock/advance",
                                 {"request_id": f"conc-clk-{i}", "minutes": 1})

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(advance, range(8)))
        self.assertTrue(all(s == 200 for s, _ in results), results)
        s, b = self.api.get("/clock")
        self.assertEqual(b["minute"], 8)
        # 8 分钟 * 2 台 = 16，绝不重复扣款。
        self.assertEqual(self.alloc_view(aid)["used_minutes"], 16)


class TestCoverageSolver(unittest.TestCase):
    """直接对覆盖求解器做完整性 / 边界单测（不经过 HTTP）。"""

    @staticmethod
    def _alloc(aid, groups, start, end, total):
        return {"id": aid, "name": "", "start": start, "end": end,
                "total": total, "note": "", "groups": set(groups)}

    def _assert_covers(self, plan, demands):
        # 每个需求格的分配合计等于需求量，且只引用合法拨款。
        need = {(r, m): u for m, r, _g, u in demands}
        for key, units in need.items():
            self.assertEqual(sum(u for _a, u in plan[key]), units)

    def test_greedy_counterexample_is_solved_by_maxflow(self):
        # X 同时服务 G1/G2（先到期），Y 只服务 G2。贪心若先处理 G2 会吃满 X，
        # 使 G1 无来源；完整求解应找到 G2->Y、G1->X 的可行方案。
        quotas_mod = server.quotas
        allocations = {
            "X": self._alloc("X", ["G1", "G2"], 0, 10, 5),
            "Y": self._alloc("Y", ["G2"], 0, 10, 5),
        }
        demands = [
            (0, "run-g2", "G2", 5),
            (0, "run-g1", "G1", 5),
        ]
        plan = quotas_mod.solve_coverage(demands, allocations, {})
        self.assertIsNotNone(plan, "存在可行覆盖（G2->Y, G1->X），不得判无解")
        self._assert_covers(plan, demands)
        g1_sources = {a for a, _u in plan[("run-g1", 0)]}
        self.assertEqual(g1_sources, {"X"})
        g2_sources = {a for a, _u in plan[("run-g2", 0)]}
        self.assertEqual(g2_sources, {"Y"})

    def test_infeasible_when_total_exceeded(self):
        quotas_mod = server.quotas
        allocations = {"A": self._alloc("A", ["G1"], 0, 10, 3)}
        demands = [(m, "r", "G1", 1) for m in range(5)]  # 共需 5，总额 3
        self.assertIsNone(quotas_mod.solve_coverage(demands, allocations, {}))

    def test_window_and_group_eligibility(self):
        quotas_mod = server.quotas
        allocations = {
            "A": self._alloc("A", ["G1"], 0, 5, 10),
            "B": self._alloc("B", ["G2"], 0, 10, 10),
        }
        # G1 的分钟 5..6 没有任何拨款覆盖（A 在分钟 5 已到期）。
        demands = [(m, "r", "G1", 1) for m in range(5, 7)]
        self.assertIsNone(quotas_mod.solve_coverage(demands, allocations, {}))
        # 已核销用量参与容量：A 总额 10、已核销 9，只剩 1。
        demands = [(0, "r", "G1", 2)]
        self.assertIsNone(
            quotas_mod.solve_coverage(demands, allocations, {"A": 9}))
        plan = quotas_mod.solve_coverage(
            [(0, "r", "G1", 1)], allocations, {"A": 9})
        self.assertEqual(plan[("r", 0)], [("A", 1)])

    def test_totals_override_used_for_adjustment(self):
        quotas_mod = server.quotas
        allocations = {"A": self._alloc("A", ["G1"], 0, 10, 100)}
        demands = [(0, "r", "G1", 10)]
        # 模拟下调总额到 5（已核销 0）：无法覆盖 10。
        self.assertIsNone(
            quotas_mod.solve_coverage(demands, allocations, {}, {"A": 5}))
        plan = quotas_mod.solve_coverage(
            demands, allocations, {}, {"A": 10})
        self.assertEqual(plan[("r", 0)], [("A", 10)])

    def test_empty_demand(self):
        quotas_mod = server.quotas
        self.assertEqual(
            quotas_mod.solve_coverage([], {"A": self._alloc(
                "A", ["G1"], 0, 10, 1)}, {}), {})


class TestStepModeStudyRun(QuotaBase):
    def test_step_mode_auto_paused_at_deadline(self):
        self.machines(["PC-01", "PC-02"])
        s, exp = self.api.post("/experiments", {
            "name": "步模式自习",
            "partitions": [
                {"name": "A", "initial_state": "A0"},
                {"name": "B", "initial_state": "B0"}],
            "channels": [{"sender": "A", "receiver": "B"},
                         {"sender": "B", "receiver": "A"}],
        })
        self.assertEqual(s, 201, exp)
        eid = exp["experiment_id"]
        channels = {c["sender"]: c["channel_id"] for c in exp["channels"]}
        s, b = self.api.post(f"/experiments/{eid}/step-mode", {
            "channels": [
                {"channel_id": channels["A"], "min_steps": 1},
                {"channel_id": channels["B"], "min_steps": 1}],
        })
        self.assertEqual(s, 201, b)
        s, b = self.allocation(["G1"], 0, 100, 40)
        aid = b["allocation"]["allocation_id"]
        s, run = self.study_start(eid, "G1", ("PC-01", "PC-02"), deadline=5)
        self.assertEqual(s, 201, run)
        rid = run["run_id"]
        # 越过截止分钟：步模式运行同样自动暂停并保存快照。
        b = self.advance(minute=8)
        auto = b["settlement"]["auto_paused"]
        self.assertEqual(len(auto), 1)
        self.assertEqual(auto[0]["pause"]["mode"], "step")
        self.assertEqual(self.alloc_view(aid)["used_minutes"], 10)  # 2*5
        s, view = self.api.get(f"/experiments/{eid}/runs/{rid}/pause")
        self.assertEqual(s, 200)
        self.assertEqual(view["mode"], "step")
        # 旧凭据不能再报步。
        token = run["grants"][0]["process_token"]
        s, b = self.api.post("/process/step-submit", {
            "step": 1, "new_state_id": "A1",
            "basis": {"step": 1}, "out_messages": [],
        }, token=token)
        self.assertEqual(s, 409)
        self.assertEqual(b["error"], "run_not_active")


if __name__ == "__main__":
    unittest.main()
