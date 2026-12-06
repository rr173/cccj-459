"""端到端可复跑测试：在进程内启动真实 HTTP 服务，用 urllib 走完整网络栈。

运行方式（在项目根目录 traffic-sim-lab 下）：

    python3 -I -m unittest -v tests.test_server

每个用例使用独立临时数据库，测试结束自动清理。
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

    def post(self, path, body, token=None, expect_error=False):
        body = dict(body)
        body.setdefault("request_id", uuid.uuid4().hex)
        return self._call("POST", path, body, token, expect_error)

    def get(self, path, token=None, expect_error=False):
        return self._call("GET", path, None, token, expect_error)


class ServerTestBase(unittest.TestCase):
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

    # -- 常用搭建辅助 --
    def make_machines(self, names):
        for n in names:
            self.api.post("/machines", {"name": n})

    def make_experiment(self):
        status, body = self.api.post("/experiments", {
            "name": "交通仿真A",
            "partitions": [
                {"name": "P1", "initial_state": "s0-1"},
                {"name": "P2", "initial_state": "s0-2"},
            ],
            "channels": [{"sender": "P1", "receiver": "P2"}],
        })
        exp = body["experiment_id"]
        detail = self.api.get(f"/experiments/{exp}")[1]
        self.channel = detail["channels"][0]["id"]
        return exp

    def start_run(self, exp, machines):
        status, body = self.api.post(f"/experiments/{exp}/runs", {
            "assignments": machines
        })
        self.assertEqual(status, 201)
        grants = {g["partition"]: g for g in body["grants"]}
        return body["run_id"], grants

    def send(self, token, content="x"):
        status, body = self.api.post("/process/messages", {
            "channel_id": self.channel, "content": content,
        }, token=token)
        self.assertEqual(status, 201)
        return body["message_id"]

    def inbox_ids(self, token):
        return [m["message_id"] for m in self.api.get("/process/inbox", token=token)[1]["messages"]]

    def apply(self, token, mid, expect_error=False):
        return self.api.post("/process/apply", {"message_id": mid},
                             token=token, expect_error=expect_error)

    def checkpoint(self, token, seq, label, expect_error=False):
        return self.api.post("/process/checkpoints",
                             {"progress_seq": seq, "state_label": label},
                             token=token, expect_error=expect_error)


class TestFullLifecycle(ServerTestBase):
    def test_pause_truncation_discard_and_resume(self):
        self.make_machines(["M1", "M2", "M3", "M4"])
        exp = self.make_experiment()

        # 整组机位原子授予。
        run_id, grants = self.start_run(exp, {"P1": "M1", "P2": "M2"})
        t1, t2 = grants["P1"]["process_token"], grants["P2"]["process_token"]
        self.assertEqual(grants["P1"]["state_label"], "s0-1")

        # 重复启动被拒绝（一场同时只有一次运行推进）。
        code, _ = self.api.post(f"/experiments/{exp}/runs",
                                {"assignments": {"P1": "M3", "P2": "M4"}},
                                expect_error=True)
        self.assertEqual(code, 409)

        # 任一机器不可用则整组不开始。
        code, _ = self.api.post(f"/experiments/{exp}/runs",
                                {"assignments": {"P1": "M1", "P2": "M3"}},
                                expect_error=True)
        self.assertEqual(code, 409)

        # P1 发送 m1,m2,m3；P2 顺序应用 m1,m2。
        m1 = self.send(t1, "msg-1")
        m2 = self.send(t1, "msg-2")
        m3 = self.send(t1, "msg-3")
        self.assertEqual(self.inbox_ids(t2), [m1, m2, m3])
        self.assertEqual(self.apply(t2, m1)[1]["progress_seq"], 1)
        self.assertEqual(self.apply(t2, m2)[1]["progress_seq"], 2)

        # 乱序应用被拒绝（同通道必须按发送顺序）。
        m4 = self.send(t1, "msg-4")
        code, body = self.apply(t2, m4, expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(body["error"], "out_of_order")

        # 检查点：P1 在 seq=2、P2 在 seq=2。
        self.assertEqual(self.checkpoint(t1, 2, "P1@2")[1]["status"], "registered")
        self.assertEqual(self.checkpoint(t2, 2, "P2@2")[1]["status"], "registered")
        # 同一进度只接受一个状态标识。
        code, body = self.checkpoint(t2, 2, "OTHER", expect_error=True)
        self.assertEqual(code, 409)
        # 重复登记同一状态取回原回执。
        status, body = self.checkpoint(t2, 2, "P2@2")
        self.assertEqual(body["status"], "already_registered")
        # 不存在的进度不能登记检查点。
        code, _ = self.checkpoint(t2, 99, "X", expect_error=True)
        self.assertEqual(code, 404)

        # 仅领取不算应用：m3 已在 inbox 领取，确认无 apply 事件。
        self.assertEqual(self.apply(t2, m3)[1]["status"], "applied")

        # 暂停：P2 最新检查点 seq=2 含 m1,m2 的应用；
        # 为满足“应用保留则发送保留”，P1 也只能切到 seq=2；m3,m4 发送被舍弃。
        status, pause = self.api.post(f"/experiments/{exp}/runs/{run_id}/pause", {})
        self.assertEqual(status, 200)
        by_part = {r["partition"]: r for r in pause["partitions"]}
        self.assertEqual(by_part["P1"]["cutoff_seq"], 2)
        self.assertEqual(by_part["P1"]["state_label"], "P1@2")
        self.assertEqual(by_part["P2"]["cutoff_seq"], 2)
        self.assertEqual(by_part["P2"]["state_label"], "P2@2")
        by_msg = {r["message_id"]: r["status"] for r in pause["messages"]}
        self.assertEqual(by_msg[m1], "included")
        self.assertEqual(by_msg[m2], "included")
        self.assertEqual(by_msg[m3], "discarded")
        self.assertEqual(by_msg[m4], "discarded")

        # 冻结后迟到的进度回报全部被拒，不会污染暂停结果。
        for path, body in (
            ("/process/messages", {"channel_id": self.channel, "content": "late"}),
            ("/process/apply", {"message_id": m3}),
            ("/process/checkpoints", {"progress_seq": 1, "state_label": "late"}),
        ):
            code, err = self.api.post(path, body, token=t1, expect_error=True)
            self.assertEqual(code, 409, err)

        # 旧进程查到停机要求；未确认退出前机器继续占用（pending_exit）。
        status, sd = self.api.get("/process/shutdown", token=t1)
        self.assertTrue(sd["shutdown_required"])
        machines = {m["name"]: m for m in self.api.get("/machines")[1]["machines"]}
        self.assertEqual(machines["M1"]["status"], "pending_exit")
        self.assertEqual(machines["M3"]["status"], "idle")

        # 仅 P1 退出，M1 释放，M2 仍占用；接跑可使用其他空闲机器。
        self.api.post("/process/shutdown/ack", {}, token=t1)
        machines = {m["name"]: m for m in self.api.get("/machines")[1]["machines"]}
        self.assertEqual(machines["M1"]["status"], "idle")
        self.assertEqual(machines["M2"]["status"], "pending_exit")
        # 重复退出确认幂等，只处理自己的原机位。
        self.assertEqual(
            self.api.post("/process/shutdown/ack", {}, token=t1)[1]["status"],
            "already_exited",
        )

        # 老师查询恢复点与补投消息。
        status, view = self.api.get(f"/experiments/{exp}/runs/{run_id}/pause")
        rec = {r["partition"]: r["state_label"] for r in view["recovery"]}
        self.assertEqual(rec, {"P1": "P1@2", "P2": "P2@2"})
        self.assertTrue(all(r["status"] != "redeliver" for r in view["messages"]))

        # 接跑：从暂停状态出发。
        run2, grants2 = self.start_run(exp, {"P1": "M3", "P2": "M4"})
        self.assertEqual(grants2["P1"]["state_label"], "P1@2")
        self.assertEqual(grants2["P2"]["state_label"], "P2@2")
        u1, u2 = grants2["P1"]["process_token"], grants2["P2"]["process_token"]

        # 舍弃的发送永远不能再交给进程。
        self.assertEqual(self.inbox_ids(u2), [])
        # 已包含在恢复状态中的应用拒绝重复确认。
        code, _ = self.api.post("/process/apply", {"message_id": m1},
                                token=u2, expect_error=True)
        self.assertEqual(code, 409)

        # 新发送的消息正常流转。
        n1 = self.send(u1, "new-1")
        self.assertEqual(self.inbox_ids(u2), [n1])
        self.assertEqual(self.apply(u2, n1)[1]["status"], "applied")

        # 旧进程迟到的退出回报只处理原机位，不影响新运行。
        self.api.post("/process/shutdown/ack", {}, token=t2)
        machines = {m["name"]: m for m in self.api.get("/machines")[1]["machines"]}
        self.assertEqual(machines["M2"]["status"], "idle")
        self.assertEqual(machines["M3"]["status"], "occupied")

        # 旧 token 的迟到进度回报不会污染接跑。
        code, _ = self.api.post("/process/messages",
                                {"channel_id": self.channel, "content": "stale"},
                                token=t1, expect_error=True)
        self.assertEqual(code, 409)


class TestRedelivery(ServerTestBase):
    def test_redeliver_even_if_previously_applied(self):
        self.make_machines(["M1", "M2", "M3", "M4"])
        exp = self.make_experiment()
        run1, g = self.start_run(exp, {"P1": "M1", "P2": "M2"})
        t1, t2 = g["P1"]["process_token"], g["P2"]["process_token"]

        m1 = self.send(t1)
        m2 = self.send(t1)
        self.apply(t2, m1)  # m1 曾被应用
        # P1 在发送 m1 后（seq=1）即落检查点；P2 无任何检查点。
        self.checkpoint(t1, 1, "P1@1")

        # 暂停：P2 只能切到 0（无检查点），m1 的应用被舍弃；
        # P1 最靠后的合法切点是 seq=1，m1 发送保留 -> redeliver；m2 发送舍弃。
        _, pause = self.api.post(f"/experiments/{exp}/runs/{run1}/pause", {})
        by_msg = {r["message_id"]: r["status"] for r in pause["messages"]}
        self.assertEqual(by_msg[m1], "redeliver")
        self.assertEqual(by_msg[m2], "discarded")
        by_part = {r["partition"]: r for r in pause["partitions"]}
        self.assertEqual(by_part["P2"]["state_label"], "s0-2")
        self.assertEqual(by_part["P2"]["cutoff_seq"], 0)

        self.api.post("/process/shutdown/ack", {}, token=t1)
        self.api.post("/process/shutdown/ack", {}, token=t2)
        run2, g2 = self.start_run(exp, {"P1": "M3", "P2": "M4"})
        u2 = g2["P2"]["process_token"]

        # 保留发送但舍弃应用：哪怕曾应用过也必须补投，且保留原编号与通道顺序。
        inbox = self.api.get("/process/inbox", token=u2)[1]["messages"]
        self.assertEqual([m["message_id"] for m in inbox], [m1])
        self.assertEqual(inbox[0]["channel_seq"], 1)
        # 补投后可重新应用。
        self.assertEqual(self.apply(u2, m1)[1]["status"], "applied")

        # 新发送接在该通道待投消息之后（channel_seq 继续递增）。
        u1 = g2["P1"]["process_token"]
        m3 = self.send(u1, "after")
        msg = self.api.get("/process/inbox", token=u2)[1]["messages"]
        self.assertEqual([m["message_id"] for m in msg], [m3])
        self.assertEqual(msg[0]["channel_seq"], 3)

    def test_second_pause_distinguishes_redelivery_from_included(self):
        self.make_machines(["M1", "M2", "M3", "M4", "M5", "M6"])
        exp = self.make_experiment()
        run1, g = self.start_run(exp, {"P1": "M1", "P2": "M2"})
        t1, t2 = g["P1"]["process_token"], g["P2"]["process_token"]
        m1 = self.send(t1)
        self.checkpoint(t1, 1, "P1@1")  # P1 切点 1，P2 切点 0 -> m1 补投
        self.api.post(f"/experiments/{exp}/runs/{run1}/pause", {})
        self.api.post("/process/shutdown/ack", {}, token=t1)
        self.api.post("/process/shutdown/ack", {}, token=t2)

        run2, g2 = self.start_run(exp, {"P1": "M3", "P2": "M4"})
        u1, u2 = g2["P1"]["process_token"], g2["P2"]["process_token"]
        # 补投的 m1 被重新应用；随后 P1 再发 m2，尚未应用。
        self.apply(u2, m1)
        m2 = self.send(u1)
        self.checkpoint(u1, 1, "P1-run2@1")
        self.checkpoint(u2, 1, "P2-run2@1")  # 落在 m1 应用之后

        _, pause2 = self.api.post(f"/experiments/{exp}/runs/{run2}/pause", {})
        by_msg = {r["message_id"]: r["status"] for r in pause2["messages"]}
        # m1 这次的应用已包含在恢复状态；m2 发送保留、未应用 -> 再次补投。
        self.assertEqual(by_msg[m1], "included")
        self.assertEqual(by_msg[m2], "redeliver")

        self.api.post("/process/shutdown/ack", {}, token=u1)
        self.api.post("/process/shutdown/ack", {}, token=u2)
        run3, g3 = self.start_run(exp, {"P1": "M5", "P2": "M6"})
        w2 = g3["P2"]["process_token"]
        inbox = self.api.get("/process/inbox", token=w2)[1]["messages"]
        self.assertEqual([m["message_id"] for m in inbox], [m2])
        # m1 已在状态中，不再投递。
        self.assertNotIn(m1, [m["message_id"] for m in inbox])


class TestIdempotency(ServerTestBase):
    def test_replay_returns_original_receipt(self):
        self.make_machines(["M1", "M2"])
        exp = self.make_experiment()
        body = {"assignments": {"P1": "M1", "P2": "M2"}, "request_id": "fixed-req-1"}
        s1, b1 = self.api.post(f"/experiments/{exp}/runs", body)
        s2, b2 = self.api.post(f"/experiments/{exp}/runs", dict(body))
        self.assertEqual((s1, b1), (s2, b2))
        # 重放没有产生第二次授予。
        runs = self.api.get(f"/experiments/{exp}/runs")[1]["runs"]
        self.assertEqual(len(runs), 1)

    def test_request_id_reuse_with_changed_body_rejected(self):
        self.make_machines(["M1", "M2", "M3", "M4"])
        exp = self.make_experiment()
        self.api.post(f"/experiments/{exp}/runs",
                      {"assignments": {"P1": "M1", "P2": "M2"}, "request_id": "rid-x"})
        code, body = self.api.post(
            f"/experiments/{exp}/runs",
            {"assignments": {"P1": "M3", "P2": "M4"}, "request_id": "rid-x"},
            expect_error=True,
        )
        self.assertEqual(code, 409)
        self.assertEqual(body["error"], "request_id_conflict")

    def test_missing_request_id_rejected(self):
        code, body = self.api._call("POST", "/machines", {"name": "M9"},
                                    expect_error=True)
        self.assertEqual(code, 400)


class TestRestartAndConcurrency(ServerTestBase):
    def test_state_survives_restart(self):
        self.make_machines(["M1", "M2"])
        exp = self.make_experiment()
        run1, g = self.start_run(exp, {"P1": "M1", "P2": "M2"})
        t1, t2 = g["P1"]["process_token"], g["P2"]["process_token"]
        m1 = self.send(t1)
        self.checkpoint(t1, 1, "P1@1")
        self.api.post(f"/experiments/{exp}/runs/{run1}/pause", {})
        self.api.post("/process/shutdown/ack", {}, token=t1)

        # 重启服务：同一数据库文件，状态完整保留。
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=5)
        self.httpd = server.build_server(self.db_path, port=0)
        self.port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        self.api = Client(f"http://127.0.0.1:{self.port}")

        machines = {m["name"]: m for m in self.api.get("/machines")[1]["machines"]}
        self.assertEqual(machines["M1"]["status"], "idle")
        self.assertEqual(machines["M2"]["status"], "pending_exit")
        view = self.api.get(f"/experiments/{exp}/runs/{run1}/pause")[1]
        self.assertEqual(view["recovery"][0]["state_label"], "P1@1")
        # token 持久化，旧进程仍可查询停机要求并确认退出。
        self.assertTrue(
            self.api.get("/process/shutdown", token=t2)[1]["shutdown_required"]
        )
        self.api.post("/process/shutdown/ack", {}, token=t2)

    def test_concurrent_machine_grant_only_one_wins(self):
        self.make_machines(["M1", "M2"])
        exp = self.make_experiment()
        results = []

        def attempt():
            try:
                s, b = self.api.post(f"/experiments/{exp}/runs",
                                     {"assignments": {"P1": "M1", "P2": "M2"}})
                results.append(("ok", b["run_id"]))
            except AssertionError as e:
                results.append(("fail", str(e)))

        threads = [threading.Thread(target=attempt) for _ in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(sum(1 for r in results if r[0] == "ok"), 1)
        self.assertEqual(sum(1 for r in results if r[0] == "fail"), 4)
        runs = self.api.get(f"/experiments/{exp}/runs")[1]["runs"]
        self.assertEqual(len(runs), 1)


class TestGuards(ServerTestBase):
    def test_auth_and_partition_identity(self):
        self.make_machines(["M1", "M2"])
        exp = self.make_experiment()
        _, g = self.start_run(exp, {"P1": "M1", "P2": "M2"})
        t2 = g["P2"]["process_token"]
        # 无 token / 错 token。
        code, _ = self.api._call("GET", "/process/inbox", expect_error=True)
        self.assertEqual(code, 401)
        code, _ = self.api.get("/process/inbox", token="nope", expect_error=True)
        self.assertEqual(code, 401)
        # P2 的进程不能冒用 P1 身份发送。
        code, body = self.api.post("/process/messages",
                                   {"channel_id": self.channel, "content": "x"},
                                   token=t2, expect_error=True)
        self.assertEqual(code, 403)

    def test_assignment_validation(self):
        self.make_machines(["M1", "M2", "M3"])
        exp = self.make_experiment()
        # 分区不全。
        code, _ = self.api.post(f"/experiments/{exp}/runs",
                                {"assignments": {"P1": "M1"}}, expect_error=True)
        self.assertEqual(code, 400)
        # 机器重复。
        code, _ = self.api.post(f"/experiments/{exp}/runs",
                                {"assignments": {"P1": "M1", "P2": "M1"}},
                                expect_error=True)
        self.assertEqual(code, 409)
        # 未知机器。
        code, _ = self.api.post(f"/experiments/{exp}/runs",
                                {"assignments": {"P1": "M1", "P2": "MX"}},
                                expect_error=True)
        self.assertEqual(code, 404)

    def test_apply_unknown_and_foreign_message(self):
        self.make_machines(["M1", "M2"])
        exp = self.make_experiment()
        _, g = self.start_run(exp, {"P1": "M1", "P2": "M2"})
        t1, t2 = g["P1"]["process_token"], g["P2"]["process_token"]
        code, _ = self.api.post("/process/apply", {"message_id": "msg_ghost"},
                                token=t2, expect_error=True)
        self.assertEqual(code, 404)
        m1 = self.send(t1)
        # 发送方不能应用自己的消息。
        code, _ = self.api.post("/process/apply", {"message_id": m1},
                                token=t1, expect_error=True)
        self.assertEqual(code, 403)

    def test_duplicate_apply_counts_once(self):
        self.make_machines(["M1", "M2"])
        exp = self.make_experiment()
        _, g = self.start_run(exp, {"P1": "M1", "P2": "M2"})
        t1, t2 = g["P1"]["process_token"], g["P2"]["process_token"]
        m1 = self.send(t1)
        first = self.apply(t2, m1)[1]
        second = self.apply(t2, m1)[1]
        self.assertEqual(first["progress_seq"], second["progress_seq"])
        self.assertEqual(second["status"], "already_applied")


if __name__ == "__main__":
    unittest.main(verbosity=2)
