"""步结算模式（step mode）端到端可复跑测试。

在进程内启动真实 HTTP 服务，用 urllib 走完整网络栈，覆盖任务说明的全部
关键规则：

* 启用时为每条单向通道登记正整数最短通行步数；
* 老师指令登记 / 替换（版本递增）/ 撤销、同分区同步唯一、完成后锁定与
  追溯拒绝；
* 进程凭原授予 token 读当前依据、带回依据提交、消息到达步下界与按步计入；
* 暂定结果 / 暂定消息参与依据；指令版本、前一步、消息集合变化导致失效与
  级联；依据未变继续有效；迟到旧依据不能覆盖；
* 自动正式完成条件与 ``max(0, t-d)`` 发送方完成度公式；
* 老师进度只计正式步与实际指令；
* 暂停快照（正式进度 / 指令 / 在途正式消息）、换机器接跑、逻辑步与消息
  编号延续、旧凭据失效、重启续报与请求号幂等；
* 旧逐条消息 / 检查点接口在新模式下被拦截；课表开跑凭据同样可用；并发。

运行（在项目根目录 traffic-sim-lab 下）：

    python3 -I -m unittest tests.test_step_mode -v
    python3 -I -m unittest discover -s tests -v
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
            with urllib.request.urlopen(req, timeout=15) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            payload = json.loads(e.read().decode("utf-8"))
            if expect_error:
                return e.code, payload
            raise AssertionError(f"{method} {path} 意外失败 {e.code}: {payload}")

    def post(self, path, body=None, token=None, expect_error=False,
             request_id=None):
        body = dict(body or {})
        body.setdefault("request_id", request_id or uuid.uuid4().hex)
        return self._call("POST", path, body, token, expect_error)

    def get(self, path, token=None, expect_error=False):
        return self._call("GET", path, None, token, expect_error)


class StepBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "step-test.db")
        self.httpd = server.build_server(self.db_path, port=0)
        self.port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever,
                                       daemon=True)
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
        self.thread = threading.Thread(target=self.httpd.serve_forever,
                                       daemon=True)
        self.thread.start()
        self.api = Client(f"http://127.0.0.1:{self.port}")

    # -- 搭建辅助 -------------------------------------------------------
    def make_machines(self, names):
        for n in names:
            st, _ = self.api.post("/machines", {"name": n})
            self.assertEqual(st, 201)

    def create_experiment(self, parts, channels):
        """parts: [(name, initial_state)]；channels: [(sender,receiver,d)]。"""
        st, body = self.api.post("/experiments", {
            "name": "步结算实验室",
            "partitions": [{"name": n, "initial_state": s} for n, s in parts],
            "channels": [{"sender": s, "receiver": r}
                         for s, r, _d in channels],
        })
        self.assertEqual(st, 201, body)
        eid = body["experiment_id"]
        detail = self.api.get(f"/experiments/{eid}")[1]
        cmap = {(c["sender"], c["receiver"]): c["id"]
                for c in detail["channels"]}
        return eid, cmap

    def enable_mode(self, eid, channels, cmap):
        payload = {"channels": [
            {"channel_id": cmap[(s, r)], "min_steps": d}
            for s, r, d in channels]}
        st, body = self.api.post(f"/experiments/{eid}/step-mode", payload)
        self.assertEqual(st, 201, body)
        return body

    def start_run(self, eid, parts, machine_names):
        assignments = {n: machine_names[i]
                       for i, (n, _s) in enumerate(parts)}
        st, body = self.api.post(f"/experiments/{eid}/runs",
                                 {"assignments": assignments})
        self.assertEqual(st, 201, body)
        tokens = {g["partition"]: g["process_token"] for g in body["grants"]}
        return body["run_id"], tokens, body

    def world(self, parts=(("A", "init-A"), ("B", "init-B")),
             channels=(("A", "B", 2), ("B", "A", 1)),
             machines=("M1", "M2")):
        self.make_machines(list(machines))
        eid, cmap = self.create_experiment(list(parts), list(channels))
        self.enable_mode(eid, list(channels), cmap)
        run_id, tokens, start_body = self.start_run(eid, list(parts),
                                                    list(machines))
        return {"eid": eid, "cmap": cmap, "run_id": run_id,
                "tokens": tokens, "parts": [n for n, _ in parts],
                "machines": list(machines), "start": start_body}

    # -- 步接口辅助 -----------------------------------------------------
    def basis(self, token, step):
        st, body = self.api.get(f"/process/step-basis?step={step}", token=token)
        self.assertEqual(st, 200, body)
        return body

    def submit(self, token, step, state, messages=None, basis=None,
               request_id=None, expect_error=False):
        if basis is None:
            basis = self.basis(token, step)["basis"]
        body = {"step": step, "new_state_id": state, "basis": basis,
                "out_messages": messages or []}
        return self.api.post("/process/step-submit", body, token=token,
                             request_id=request_id, expect_error=expect_error)

    def instruction(self, eid, step, targets, content, expect_error=False,
                    request_id=None):
        return self.api.post(
            f"/experiments/{eid}/step-instructions",
            {"step": step, "targets": targets, "content": content},
            expect_error=expect_error, request_id=request_id)

    def replace_instruction(self, eid, iid, content, expect_error=False):
        return self.api.post(
            f"/experiments/{eid}/step-instructions/{iid}/replace",
            {"content": content}, expect_error=expect_error)

    def revoke_instruction(self, eid, iid, expect_error=False):
        return self.api.post(
            f"/experiments/{eid}/step-instructions/{iid}/revoke", {},
            expect_error=expect_error)

    def progress(self, eid, partition=None):
        path = f"/experiments/{eid}/step-progress"
        if partition:
            path += f"?partition={partition}"
        st, body = self.api.get(path)
        self.assertEqual(st, 200, body)
        return body

    def pause_run(self, eid, rid):
        return self.api.post(f"/experiments/{eid}/runs/{rid}/pause", {})

    def pause_view(self, eid, rid):
        st, body = self.api.get(f"/experiments/{eid}/runs/{rid}/pause")
        self.assertEqual(st, 200, body)
        return body

    @staticmethod
    def keys(pairs):
        return {(x.get("partition"), x.get("step")) for x in pairs}


# ---------------------------------------------------------------------------
# 1. 启用与通道步数登记
# ---------------------------------------------------------------------------

class TestStepModeRegistration(StepBase):
    def test_enable_validates_every_channel_and_positive_int(self):
        self.make_machines(["M1", "M2"])
        eid, cmap = self.create_experiment(
            [("A", "iA"), ("B", "iB")], [("A", "B", 2)])
        cid = cmap[("A", "B")]

        # 一条通道都不登记 -> 集合不匹配。
        code, body = self.api.post(f"/experiments/{eid}/step-mode",
                                   {"channels": []}, expect_error=True)
        self.assertEqual(code, 400)
        self.assertEqual(body["error"], "channel_durations_mismatch")

        # 非正整数 / 非整数一律拒绝，且失败不落库。
        for bad in (0, -3, 1.5, "2", True):
            code, body = self.api.post(
                f"/experiments/{eid}/step-mode",
                {"channels": [{"channel_id": cid, "min_steps": bad}]},
                expect_error=True)
            self.assertEqual(code, 400, (bad, body))
            self.assertEqual(body["error"], "bad_request")

        # 未知通道 -> 404。
        code, body = self.api.post(
            f"/experiments/{eid}/step-mode",
            {"channels": [{"channel_id": "ch_ghost", "min_steps": 2}]},
            expect_error=True)
        self.assertEqual(code, 404)
        self.assertEqual(body["error"], "channel_not_found")

        # 用 durations 映射登记成功。
        st, body = self.api.post(
            f"/experiments/{eid}/step-mode",
            {"durations": {cid: 3}})
        self.assertEqual(st, 201, body)
        self.assertEqual(body["channels"][0]["min_steps"], 3)

        st, view = self.api.get(f"/experiments/{eid}/step-mode")
        self.assertEqual(st, 200)
        self.assertTrue(view["enabled"])
        self.assertEqual(view["channels"][0]["min_steps"], 3)

        detail = self.api.get(f"/experiments/{eid}")[1]
        self.assertTrue(detail["step_mode_enabled"])
        self.assertEqual(detail["channels"][0]["min_steps"], 3)

    def test_disabled_mode_query_and_duplicate_enable(self):
        # 无通道实验：空 channels 也可启用；未启用时查询返回 enabled=false。
        self.make_machines(["M1"])
        eid, _ = self.create_experiment([("S", "init-S")], [])
        st, view = self.api.get(f"/experiments/{eid}/step-mode")
        self.assertEqual(st, 200)
        self.assertFalse(view["enabled"])

        st, body = self.api.post(f"/experiments/{eid}/step-mode",
                                 {"channels": []})
        self.assertEqual(st, 201, body)
        # 再次启用（新请求号）被拒绝。
        code, body = self.api.post(f"/experiments/{eid}/step-mode",
                                   {"channels": []}, expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(body["error"], "step_mode_exists")

    def test_enable_accepts_endpoint_names_and_request_id_replay(self):
        self.make_machines(["M1", "M2"])
        eid, _ = self.create_experiment(
            [("C", "iC"), ("D", "iD")], [("C", "D", 1)])
        body = {"channels": [{"sender": "C", "receiver": "D",
                              "min_steps": 1}]}
        s1, b1 = self.api.post(f"/experiments/{eid}/step-mode", body,
                               request_id="enable-fixed-1")
        s2, b2 = self.api.post(f"/experiments/{eid}/step-mode", dict(body),
                               request_id="enable-fixed-1")
        self.assertEqual(s1, 201)
        self.assertEqual((s1, b1), (s2, b2))
        # 同号异体 -> 409 request_id_conflict（全局请求号规则）。
        code, body = self.api.post(
            f"/experiments/{eid}/step-mode",
            {"channels": [{"sender": "C", "receiver": "D", "min_steps": 2}]},
            request_id="enable-fixed-1", expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(body["error"], "request_id_conflict")


# ---------------------------------------------------------------------------
# 2. 老师指令
# ---------------------------------------------------------------------------

class TestStepInstructions(StepBase):
    def test_lifecycle_register_replace_same_content_revoke(self):
        w = self.world(channels=(), machines=("M1", "M2"))
        eid = w["eid"]

        st, body = self.instruction(eid, 2, ["A", "B"], "封闭中山路")
        self.assertEqual(st, 201, body)
        ins = body["instruction"]
        iid = ins["instruction_id"]
        self.assertEqual(ins["version"], 1)
        self.assertEqual(ins["status"], "active")
        self.assertFalse(ins["locked"])
        self.assertEqual({t["partition"] for t in ins["targets"]},
                         {"A", "B"})
        # 目标重复名去重。
        st, body = self.instruction(eid, 4, ["A", "A", "B"], "重复目标")
        self.assertEqual(st, 201)
        self.assertEqual(len(body["instruction"]["targets"]), 2)

        st, body = self.replace_instruction(eid, iid, "改走人民路")
        self.assertEqual(st, 200, body)
        self.assertTrue(body["changed"])
        self.assertEqual(body["instruction"]["version"], 2)
        self.assertEqual(body["instruction"]["content"], "改走人民路")

        # 相同内容替换不递增版本、不触发失效。
        st, body = self.replace_instruction(eid, iid, "改走人民路")
        self.assertEqual(st, 200, body)
        self.assertFalse(body["changed"])
        self.assertEqual(body["instruction"]["version"], 2)

        st, lst = self.api.get(
            f"/experiments/{eid}/step-instructions?step=2")
        self.assertEqual(st, 200)
        self.assertEqual(lst["count"], 1)
        st, lst = self.api.get(
            f"/experiments/{eid}/step-instructions?partition=A")
        self.assertEqual(st, 200)
        self.assertEqual(lst["count"], 2)  # step2 与 step4 都含 A
        st, lst = self.api.get(
            f"/experiments/{eid}/step-instructions?step=9")
        self.assertEqual(st, 200)
        self.assertEqual(lst["count"], 0)

        st, body = self.revoke_instruction(eid, iid)
        self.assertEqual(st, 200)
        self.assertEqual(body["instruction"]["status"], "revoked")
        self.assertFalse(body["already_revoked"])
        st, body = self.revoke_instruction(eid, iid)
        self.assertEqual(st, 200)
        self.assertTrue(body["already_revoked"])

        code, body = self.replace_instruction(eid, iid, "再改",
                                              expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(body["error"], "instruction_revoked")

        # 撤销后该 (分区,步) 可登记新指令。
        st, body = self.instruction(eid, 2, ["A"], "新指令")
        self.assertEqual(st, 201, body)
        self.assertEqual(body["instruction"]["targets"][0]["partition"], "A")

    def test_one_active_instruction_per_partition_step_and_validation(self):
        w = self.world(parts=(("A", "iA"), ("B", "iB"), ("C", "iC")),
                       channels=(), machines=("M1", "M2", "M3"))
        eid = w["eid"]

        st, _ = self.instruction(eid, 2, ["A", "B"], "I1")
        self.assertEqual(st, 201)
        code, body = self.instruction(eid, 2, ["A"], "I2", expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(body["error"], "instruction_conflict")

        # 不相交目标集合同一步可以。
        st, _ = self.instruction(eid, 2, ["C"], "I3")
        self.assertEqual(st, 201)
        # 与既有有效指令在 B/C 上重叠。
        code, body = self.instruction(eid, 2, ["B", "C"], "I4",
                                       expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(body["error"], "instruction_conflict")

        code, body = self.instruction(eid, 2, ["Z"], "x", expect_error=True)
        self.assertEqual(code, 404)
        self.assertEqual(body["error"], "partition_not_found")

        for bad_step in (0, -1, "2", 1.0):
            code, body = self.instruction(eid, bad_step, ["A"], "x",
                                          expect_error=True)
            self.assertEqual(code, 400, (bad_step, body))

        code, _ = self.instruction(eid, 2, [], "x", expect_error=True)
        self.assertEqual(code, 400)
        code, _ = self.api.post(
            f"/experiments/{eid}/step-instructions",
            {"step": 2, "targets": ["A"]}, expect_error=True)
        self.assertEqual(code, 400)

    def test_completed_step_blocks_registration_and_locks_existing(self):
        w = self.world(channels=(), machines=("M1", "M2"))
        eid, ta = w["eid"], w["tokens"]["A"]

        st, b = self.submit(ta, 1, "A-1")
        self.assertEqual((st, b["status"]), (201, "formal"))
        st, b = self.submit(ta, 2, "A-2")
        self.assertEqual(b["status"], "formal")

        # 已正式完成的步不能补登记追溯指令。
        code, body = self.instruction(eid, 2, ["A"], "迟到指令",
                                      expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(body["error"], "step_already_completed")
        code, _ = self.instruction(eid, 1, ["A"], "迟到指令",
                                   expect_error=True)
        self.assertEqual(code, 409)

        # 第 3 步登记指令并被 A 正式使用 -> 指令立即锁定。
        st, body = self.instruction(eid, 3, ["A", "B"], "plan-3")
        iid = body["instruction"]["instruction_id"]
        st, b = self.submit(ta, 3, "A-3")
        self.assertEqual(st, 201)
        self.assertEqual(b["status"], "formal")

        code, body = self.replace_instruction(eid, iid, "改",
                                              expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(body["error"], "instruction_locked")
        code, body = self.revoke_instruction(eid, iid, expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(body["error"], "instruction_locked")

        ins = self.api.get(
            f"/experiments/{eid}/step-instructions?step=3")[1]["instructions"][0]
        self.assertTrue(ins["locked"])

        prog = self.progress(eid, "A")["partitions"][0]
        self.assertEqual(prog["formal_frontier"], 3)
        step3 = [s for s in prog["formal_steps"] if s["step"] == 3][0]
        self.assertEqual(step3["state_id"], "A-3")
        self.assertEqual(step3["instruction"]["instruction_id"], iid)
        self.assertEqual(step3["instruction"]["version"], 1)
        self.assertEqual(step3["instruction"]["content"], "plan-3")
        # 暂定 / 失效槽位不计入正式进度。
        self.assertEqual([s["step"] for s in prog["formal_steps"]], [1, 2, 3])


# ---------------------------------------------------------------------------
# 3. 依据读取与提交校验
# ---------------------------------------------------------------------------

class TestBasisAndSubmission(StepBase):
    def test_step1_basis_boots_from_initial_state(self):
        w = self.world(channels=(("A", "B", 2),))
        ta = w["tokens"]["A"]

        b = self.basis(ta, 1)
        pred = b["basis"]["predecessor"]
        self.assertEqual(pred["kind"], "initial")
        self.assertEqual(pred["step"], 0)
        self.assertEqual(pred["state_id"], "init-A")
        self.assertTrue(pred["identity"].startswith("initial:"))
        self.assertEqual(b["basis"]["incoming_messages"], [])
        self.assertIsNone(b["basis"]["instruction"])
        self.assertTrue(b["basis"]["basis_fingerprint"].startswith("sha256:"))
        self.assertIsNone(b["current_result"])
        self.assertTrue(b["settlement"]["incoming_determined"])

        code, _ = self.api.get("/process/step-basis?step=0", token=ta,
                               expect_error=True)
        self.assertEqual(code, 400)
        code, _ = self.api.get("/process/step-basis?step=abc", token=ta,
                               expect_error=True)
        self.assertEqual(code, 400)
        code, _ = self.api.get("/process/step-basis?step=1",
                               expect_error=True)
        self.assertEqual(code, 401)

    def test_submit_requires_fresh_basis_and_validates_arrival(self):
        w = self.world(channels=(("A", "B", 2),))
        eid, cmap = w["eid"], w["cmap"]
        ta, tb = w["tokens"]["A"], w["tokens"]["B"]
        cid = cmap[("A", "B")]

        code, body = self.api.post(
            "/process/step-submit",
            {"step": 1, "new_state_id": "A1", "out_messages": []},
            token=ta, expect_error=True)
        self.assertEqual(code, 400)
        self.assertEqual(body["error"], "basis_required")

        code, body = self.submit(
            ta, 1, "A1", basis={"basis_fingerprint": "sha256:deadbeef"},
            expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(body["error"], "basis_stale")

        b1 = self.basis(ta, 1)["basis"]
        code, body = self.submit(
            ta, 1, "A1",
            [{"channel_id": cid, "arrive_step": 2, "content": "too-early"}],
            basis=b1, expect_error=True)
        self.assertEqual(code, 400)
        self.assertEqual(body["error"], "arrive_before_minimum")

        # 恰好等于 send+d = 1+2 = 3 合法。
        st, body = self.submit(
            ta, 1, "A-1",
            [{"channel_id": cid, "arrive_step": 3, "content": "hello"}])
        self.assertEqual(st, 201)
        self.assertEqual(body["status"], "formal")
        self.assertEqual(body["messages"][0]["channel_seq"], 1)
        self.assertEqual(body["messages"][0]["status"], "formal")

        # B 的进程不能在 A->B 通道上以 A 身份发消息。
        bb = self.basis(tb, 1)["basis"]
        code, body = self.submit(
            tb, 1, "B1",
            [{"channel_id": cid, "arrive_step": 3, "content": "x"}],
            basis=bb, expect_error=True)
        self.assertEqual(code, 403)
        self.assertEqual(body["error"], "forbidden")

        # 未知通道 / 非法 content。
        code, body = self.submit(
            ta, 2, "A2",
            [{"channel_id": "ch_ghost", "arrive_step": 5, "content": "x"}],
            expect_error=True)
        self.assertEqual(code, 404)
        self.assertEqual(body["error"], "channel_not_found")
        code, body = self.submit(
            ta, 2, "A2",
            [{"channel_id": cid, "arrive_step": 5, "content": 123}],
            expect_error=True)
        self.assertEqual(code, 400)

    def test_messages_count_only_at_their_arrival_step(self):
        w = self.world(channels=(("A", "B", 1),))
        cid = w["cmap"][("A", "B")]
        ta, tb = w["tokens"]["A"], w["tokens"]["B"]

        st, b = self.submit(ta, 1, "A1", [
            {"channel_id": cid, "arrive_step": 2, "content": "to-2"},
            {"channel_id": cid, "arrive_step": 3, "content": "to-3"},
        ])
        self.assertEqual(b["status"], "formal")
        m_at2 = [m for m in b["messages"] if m["arrive_step"] == 2][0]["message_id"]
        m_at3 = [m for m in b["messages"] if m["arrive_step"] == 3][0]["message_id"]

        ids_b2 = [m["message_id"] for m in self.basis(tb, 2)["basis"]["incoming_messages"]]
        self.assertEqual(ids_b2, [m_at2])
        ids_b3_before = [m["message_id"]
                         for m in self.basis(tb, 3)["basis"]["incoming_messages"]]
        self.assertEqual(ids_b3_before, [m_at3])

        # 更晚的发送（A 第 2 步）同样可以指定到达第 3 步：到达先后不受发送顺序限制。
        st, bA2 = self.submit(ta, 2, "A2", [
            {"channel_id": cid, "arrive_step": 3, "content": "later-to-3"}])
        self.assertEqual(st, 201)
        self.assertEqual(bA2["status"], "formal")
        self.assertEqual(bA2["messages"][0]["channel_seq"], 3)

        incoming = self.basis(tb, 3)["basis"]["incoming_messages"]
        self.assertEqual(sorted(m["content"] for m in incoming),
                         ["later-to-3", "to-3"])
        # 两条消息编号不同且沿用。
        self.assertEqual(len({m["message_id"] for m in incoming}), 2)

    def test_process_can_list_all_own_results(self):
        w = self.world(channels=(), machines=("M1", "M2"))
        ta = w["tokens"]["A"]
        self.submit(ta, 1, "A-1")
        st, b = self.api.get("/process/step-results", token=ta)
        self.assertEqual(st, 200)
        self.assertEqual(b["formal_frontier"], 1)
        self.assertEqual([r["step"] for r in b["results"]], [1])
        self.assertEqual(b["results"][0]["status"], "formal")
        self.assertTrue(b["results"][0]["basis_matches_current"])


# ---------------------------------------------------------------------------
# 4. 结算：自动正式化公式、失效级联、重算
# ---------------------------------------------------------------------------

class TestSettlementAndCascade(StepBase):
    def test_completion_formula_sender_frontier_max0_t_minus_d(self):
        w = self.world(channels=(("A", "B", 2),))
        ta, tb = w["tokens"]["A"], w["tokens"]["B"]

        # B 独自推进到第 2 步；d=2 时第 2 步只要求发送方完成到 max(0,0)=0。
        self.assertEqual(self.submit(tb, 1, "B1", [])[1]["status"], "formal")
        self.assertEqual(self.submit(tb, 2, "B2", [])[1]["status"], "formal")

        b3 = self.basis(tb, 3)
        waiting = b3["settlement"]["waiting_channels"]
        self.assertEqual(len(waiting), 1)
        self.assertEqual(waiting[0]["channel_id"], w["cmap"][("A", "B")])
        self.assertEqual(waiting[0]["min_steps"], 2)
        self.assertEqual(waiting[0]["required_sender_step"], 1)
        self.assertEqual(waiting[0]["sender_formal_frontier"], 0)

        st, b = self.submit(tb, 3, "B3", [])
        self.assertEqual(st, 201)
        self.assertEqual(b["status"], "tentative")
        self.assertEqual(b["settlement"]["formalized"], [])

        # A 正式完成第 1 步且不带出消息：依据集合不变，B3 应在同一结算中自动完成，
        # 不需要老师发布，也不等任何无关分区。
        st, bA1 = self.submit(ta, 1, "A1", [])
        self.assertEqual(st, 201)
        self.assertIn(("B", 3), self.keys(bA1["settlement"]["formalized"]))
        after = self.basis(tb, 3)
        self.assertEqual(after["current_result"]["status"], "formal")
        self.assertTrue(after["settlement"]["incoming_determined"])

    def test_instruction_version_change_invalidates_and_recompute_formals(self):
        # B->A d=1：A 第 2 步要等 B 正式完成第 1 步。
        w = self.world(channels=(("B", "A", 1),))
        eid, ta, tb = w["eid"], w["tokens"]["A"], w["tokens"]["B"]

        self.assertEqual(self.submit(ta, 1, "A-1", [])[1]["status"], "formal")
        st, b = self.instruction(eid, 2, ["A"], "plan-v1")
        iid = b["instruction"]["instruction_id"]

        bA2_old = self.basis(ta, 2)["basis"]
        self.assertEqual(bA2_old["instruction"]["version"], 1)
        st, b = self.submit(ta, 2, "A-2-v1", [])
        self.assertEqual(b["status"], "tentative")

        st, b = self.replace_instruction(eid, iid, "plan-v2")
        self.assertEqual(st, 200)
        self.assertEqual(b["instruction"]["version"], 2)
        self.assertIn(("A", 2), self.keys(b["invalidated"]))

        # 旧依据重提被拒，且不覆盖当前结果。
        code, body = self.submit(ta, 2, "A-2-stale", [], basis=bA2_old,
                                 expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(body["error"], "basis_stale")

        cur = self.basis(ta, 2)["current_result"]
        self.assertEqual(cur["status"], "invalid")
        self.assertEqual(cur["invalid_reason"], "instruction_changed")

        # 用新依据重算，仍因 B1 未完成而暂定。
        st, b = self.submit(ta, 2, "A-2-v2", [])
        self.assertEqual(b["status"], "tentative")

        # B1 不带消息正式完成：A2 依据未变，条件满足后自动正式化。
        st, bB1 = self.submit(tb, 1, "B-1", [])
        self.assertEqual(bB1["status"], "formal")
        self.assertIn(("A", 2), self.keys(bB1["settlement"]["formalized"]))

        part = self.progress(eid, "A")["partitions"][0]
        self.assertEqual(part["formal_frontier"], 2)
        step2 = [s for s in part["formal_steps"] if s["step"] == 2][0]
        self.assertEqual(step2["state_id"], "A-2-v2")
        self.assertEqual(step2["instruction"]["version"], 2)
        self.assertEqual(step2["instruction"]["content"], "plan-v2")

    def test_revoke_instruction_invalidates_tentative(self):
        w = self.world(channels=(("B", "A", 1),))
        eid, ta = w["eid"], w["tokens"]["A"]
        self.submit(ta, 1, "A-1", [])
        st, b = self.instruction(eid, 2, ["A"], "临时指令")
        iid = b["instruction"]["instruction_id"]
        self.assertEqual(self.submit(ta, 2, "A-2-old", [])[1]["status"],
                         "tentative")

        st, b = self.revoke_instruction(eid, iid)
        self.assertEqual(st, 200)
        self.assertIn(("A", 2), self.keys(b["invalidated"]))
        view = self.basis(ta, 2)
        self.assertEqual(view["current_result"]["status"], "invalid")
        self.assertIsNone(view["basis"]["instruction"])

    def test_message_addition_and_removal_both_invalidate_cascade_chain(self):
        # B->A d=1 与 C->B d=1：构造“暂定消息被后续依据使用，随后发送方
        # 修订出消息集合（撤掉一条 / 加入一条）”的完整级联。
        w = self.world(
            parts=(("A", "iA"), ("B", "iB"), ("C", "iC")),
            channels=(("B", "A", 1), ("C", "B", 1)),
            machines=("M1", "M2", "M3"))
        eid, cmap = w["eid"], w["cmap"]
        ta, tb, tc = w["tokens"]["A"], w["tokens"]["B"], w["tokens"]["C"]
        chBA = cmap[("B", "A")]

        self.assertEqual(self.submit(ta, 1, "A1", [])[1]["status"], "formal")
        self.assertEqual(self.submit(tb, 1, "B1", [])[1]["status"], "formal")
        self.assertEqual(self.submit(ta, 2, "A2", [])[1]["status"], "formal")

        # B 第 2 步因等 C1 而暂定；其两条到达第 3 步的暂定消息进入 A3 依据。
        st, bB2 = self.submit(tb, 2, "B2-v1", [
            {"channel_id": chBA, "arrive_step": 3, "content": "drop-me"},
            {"channel_id": chBA, "arrive_step": 3, "content": "keep-me"},
        ])
        self.assertEqual(st, 201)
        self.assertEqual(bB2["status"], "tentative")
        old_ids = {m["content"]: m["message_id"] for m in bB2["messages"]}

        bA3 = self.basis(ta, 3)
        self.assertEqual(sorted(m["content"] for m in
                                bA3["basis"]["incoming_messages"]),
                         ["drop-me", "keep-me"])
        self.assertTrue(all(m["status"] == "tentative"
                            for m in bA3["basis"]["incoming_messages"]))
        st, bA3 = self.submit(ta, 3, "A3-v1", [])
        self.assertEqual(bA3["status"], "tentative")

        # B 重算第 2 步：撤掉 drop-me（旧消息 stale），保留的 keep-me 换新编号。
        st, bB2v2 = self.submit(tb, 2, "B2-v2", [
            {"channel_id": chBA, "arrive_step": 3, "content": "keep-me"},
        ])
        self.assertEqual(st, 201)
        self.assertIn(("A", 3), self.keys(bB2v2["settlement"]["invalidated"]))

        bA3now = self.basis(ta, 3)
        self.assertEqual(bA3now["current_result"]["status"], "invalid")
        self.assertEqual(bA3now["current_result"]["invalid_reason"],
                         "incoming_changed")
        incoming = bA3now["basis"]["incoming_messages"]
        self.assertEqual([m["content"] for m in incoming], ["keep-me"])
        self.assertNotEqual(incoming[0]["message_id"], old_ids["keep-me"])
        self.assertNotIn(old_ids["drop-me"],
                         {m["message_id"] for m in incoming})

        # C1 正式后 B2 现行结果自动正式，新 keep 消息转为正式且编号不变。
        st, bC1 = self.submit(tc, 1, "C1", [])
        self.assertEqual(bC1["status"], "formal")
        self.assertIn(("B", 2), self.keys(bC1["settlement"]["formalized"]))
        keep_new_id = bB2v2["messages"][0]["message_id"]
        bA3ready = self.basis(ta, 3)
        keep_msg = [m for m in bA3ready["basis"]["incoming_messages"]
                    if m["message_id"] == keep_new_id][0]
        self.assertEqual(keep_msg["status"], "formal")

        # A 重算失效的第 3 步 -> 条件满足，自动正式。
        st, bA3final = self.submit(ta, 3, "A3-final", [])
        self.assertEqual(st, 201)
        self.assertEqual(bA3final["status"], "formal")
        self.assertEqual(self.progress(eid, "A")["partitions"][0]
                         ["formal_frontier"], 3)

    def test_predecessor_revision_change_cascades_to_later_tentative(self):
        w = self.world(channels=(("B", "A", 1),))
        ta, tb = w["tokens"]["A"], w["tokens"]["B"]
        self.submit(ta, 1, "A1", [])
        # A2 因 B1 未完成而暂定；A3 基于暂定的 A2 先交。
        self.assertEqual(self.submit(ta, 2, "A2-state-1", [])[1]["status"],
                         "tentative")
        st, bA3 = self.submit(ta, 3, "A3-state-1", [])
        self.assertEqual(bA3["status"], "tentative")
        used_pred = self.basis(ta, 3)["basis"]["predecessor"]
        self.assertEqual(used_pred["state_id"], "A2-state-1")
        self.assertEqual(used_pred["revision"], 1)

        # A2 在依据未变的情况下重算并给出新状态标识（修订号 +1）。
        st, bA2v2 = self.submit(ta, 2, "A2-state-2", [])
        self.assertEqual(st, 201)
        self.assertEqual(bA2v2["revision"], 2)
        self.assertIn(("A", 3),
                      self.keys(bA2v2["settlement"]["invalidated"]))
        cur3 = self.basis(ta, 3)["current_result"]
        self.assertEqual(cur3["status"], "invalid")
        self.assertEqual(cur3["invalid_reason"], "predecessor_changed")


# ---------------------------------------------------------------------------
# 5. 暂停 / 接跑 / 重启 / 幂等
# ---------------------------------------------------------------------------

class TestPauseResumeRestart(StepBase):
    def test_pause_snapshot_resume_machines_and_restart_continue(self):
        w = self.world(
            parts=(("A", "init-A"), ("B", "init-B")),
            channels=(("A", "B", 2), ("B", "A", 1)),
            machines=("M1", "M2", "M3", "M4"))
        eid, cmap, rid = w["eid"], w["cmap"], w["run_id"]
        ta, tb = w["tokens"]["A"], w["tokens"]["B"]
        chAB, chBA = cmap[("A", "B")], cmap[("B", "A")]

        # 正式推进到 A2 / B2，并留下若干在途正式消息。
        self.submit(ta, 1, "A-1",
                    [{"channel_id": chAB, "arrive_step": 3, "content": "A1@3"}])
        self.submit(tb, 1, "B-1",
                    [{"channel_id": chBA, "arrive_step": 2, "content": "B1@2"}])
        st, b = self.instruction(eid, 2, ["A", "B"], "同一时刻封路")
        iid = b["instruction"]["instruction_id"]
        st, bA2 = self.submit(ta, 2, "A-2", [
            {"channel_id": chAB, "arrive_step": 4, "content": "A2@4"}])
        self.assertEqual(bA2["status"], "formal")
        st, bB2 = self.submit(tb, 2, "B-2", [
            {"channel_id": chBA, "arrive_step": 3, "content": "B2@3"}])
        self.assertEqual(bB2["status"], "formal")
        b2_msg_id = bB2["messages"][0]["message_id"]

        # 暂停：保存正式进度、指令、在途正式消息。
        st, pause = self.pause_run(eid, rid)
        self.assertEqual(st, 200, pause)
        self.assertEqual(pause["mode"], "step")
        fp = {x["partition"]: x for x in pause["formal_progress"]}
        self.assertEqual(fp["A"]["step"], 2)
        self.assertEqual(fp["A"]["state_id"], "A-2")
        self.assertEqual(fp["B"]["step"], 2)
        self.assertEqual(fp["B"]["state_id"], "B-2")
        self.assertIn(iid, [i["instruction_id"] for i in pause["instructions"]])
        pending_ids = {m["message_id"] for m in pause["pending_messages"]}
        self.assertIn(b2_msg_id, pending_ids)
        self.assertTrue(any(m["content"] == "A2@4"
                            for m in pause["pending_messages"]))

        view = self.pause_view(eid, rid)
        self.assertEqual(view["mode"], "step")
        self.assertEqual(len(view["pending_messages"]), len(pause["pending_messages"]))
        # B1@2 已被 A2 的正式依据消费，不在在途清单；A1@3 / A2@4 / B2@3 在。
        pending_contents = {m["content"] for m in pause["pending_messages"]}
        self.assertEqual(pending_contents, {"A1@3", "A2@4", "B2@3"})

        # 旧凭据不能再改动计算。
        basis3 = self.basis(ta, 3)["basis"]
        code, body = self.submit(ta, 3, "late", [], basis=basis3,
                                 expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(body["error"], "run_not_active")

        # 重开同一个库：快照与凭据都在。
        self.restart()
        view2 = self.pause_view(eid, rid)
        self.assertEqual({m["message_id"] for m in view2["pending_messages"]},
                         pending_ids)
        st, sd = self.api.get("/process/shutdown", token=ta)
        self.assertEqual(st, 200)
        self.assertTrue(sd["shutdown_required"])

        # 旧进程确认退出、释放原机器；换 M3/M4 接跑。
        st, _ = self.api.post("/process/shutdown/ack", {}, token=ta)
        self.assertEqual(st, 200)
        st, _ = self.api.post("/process/shutdown/ack", {}, token=tb)
        self.assertEqual(st, 200)
        st, resume = self.api.post(
            f"/experiments/{eid}/runs",
            {"assignments": {"A": "M3", "B": "M4"}})
        self.assertEqual(st, 201, resume)
        self.assertEqual(resume["mode"], "resume")
        state_by_part = {g["partition"]: g["state_label"]
                         for g in resume["grants"]}
        self.assertEqual(state_by_part, {"A": "A-2", "B": "B-2"})
        ta2 = {g["partition"]: g["process_token"]
               for g in resume["grants"]}["A"]

        # 接跑沿用逻辑步与待处理消息编号。
        bA3 = self.basis(ta2, 3)
        routed = [m for m in bA3["basis"]["incoming_messages"]
                  if m["message_id"] == b2_msg_id]
        self.assertEqual(len(routed), 1)
        self.assertEqual(routed[0]["content"], "B2@3")
        self.assertEqual(routed[0]["status"], "formal")

        # 新凭据继续报第 3 步并自动正式完成。
        st, bA3f = self.submit(ta2, 3, "A-3", [
            {"channel_id": chAB, "arrive_step": 5, "content": "A3@5"}])
        self.assertEqual(st, 201, bA3f)
        self.assertEqual(bA3f["status"], "formal")

        # 旧运行凭据仍然不能改动。
        code, body = self.submit(ta, 3, "old-token", [],
                                 basis=self.basis(ta2, 3)["basis"],
                                 expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(body["error"], "run_not_active")

        prog = self.progress(eid)
        by_name = {p["partition"]: p for p in prog["partitions"]}
        self.assertEqual(by_name["A"]["formal_frontier"], 3)
        self.assertEqual(by_name["B"]["formal_frontier"], 2)
        a3 = [s for s in by_name["A"]["formal_steps"] if s["step"] == 3][0]
        self.assertEqual(a3["state_id"], "A-3")
        self.assertIsNone(a3["instruction"])  # 第 3 步无指令

    def test_active_run_restart_continues_and_step_request_id_replay(self):
        w = self.world(channels=(), machines=("M1", "M2"))
        eid, ta = w["eid"], w["tokens"]["A"]

        basis1 = self.basis(ta, 1)["basis"]
        body = {"step": 1, "new_state_id": "A-1", "basis": basis1,
                "out_messages": []}
        s1, r1 = self.api.post("/process/step-submit", body, token=ta,
                               request_id="step-req-1")
        self.assertEqual(s1, 201)
        self.assertEqual(r1["status"], "formal")
        # 同请求号同体重放返回原回执，不产生第二次修订。
        s2, r2 = self.api.post("/process/step-submit", dict(body), token=ta,
                               request_id="step-req-1")
        self.assertEqual((s1, r1), (s2, r2))

        # 服务重启（同一数据库）后原 token 仍可报步。
        self.restart()
        st, b = self.submit(ta, 2, "A-2")
        self.assertEqual(st, 201, b)
        self.assertEqual(b["status"], "formal")

        # 同请求号异体 -> 全局请求号冲突。
        code, body = self.api.post(
            "/process/step-submit",
            {"step": 2, "new_state_id": "DIFFERENT",
             "basis": self.basis(ta, 2)["basis"], "out_messages": []},
            token=ta, request_id="step-req-1", expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(body["error"], "request_id_conflict")


# ---------------------------------------------------------------------------
# 6. 旧接口隔离 / 课表集成 / 并发
# ---------------------------------------------------------------------------

class TestLegacyAndIntegration(StepBase):
    def test_legacy_message_and_checkpoint_apis_are_blocked(self):
        w = self.world(channels=(("A", "B", 1),))
        cid = w["cmap"][("A", "B")]
        ta, tb = w["tokens"]["A"], w["tokens"]["B"]

        code, body = self.api.post(
            "/process/messages",
            {"channel_id": cid, "content": "old-style"},
            token=ta, expect_error=True)
        self.assertEqual(code, 409)
        self.assertEqual(body["error"], "step_mode_active")

        code, _ = self.api.get("/process/inbox", token=tb, expect_error=True)
        self.assertEqual(code, 409)
        code, _ = self.api.post("/process/apply", {"message_id": "msg_x"},
                                token=tb, expect_error=True)
        self.assertEqual(code, 409)
        code, _ = self.api.post("/process/checkpoints",
                                {"progress_seq": 1, "state_label": "cp"},
                                token=ta, expect_error=True)
        self.assertEqual(code, 409)

        # 停机查询 / 退出确认链路不受影响。
        st, sd = self.api.get("/process/shutdown", token=ta)
        self.assertEqual(st, 200)
        self.assertFalse(sd["shutdown_required"])

    def test_lesson_start_credentials_work_with_step_mode(self):
        for name in ("PC-01", "PC-02", "PC-03", "PC-04"):
            self.make_machines([name])
        eid, cmap = self.create_experiment(
            [("A", "lesson-init-A"), ("B", "lesson-init-B")],
            [("A", "B", 2)])
        self.enable_mode(eid, [("A", "B", 2)], cmap)

        st, pub = self.api.post("/schedules", {
            "class_id": "CLASS-STEP-01",
            "sessions": [{
                "experiment_id": eid,
                "candidate_times": [{"start": 0, "end": 40}],
                "machines": {"A": ["PC-01", "PC-02"],
                             "B": ["PC-03", "PC-04"]},
            }],
        })
        self.assertEqual(st, 201, pub)
        lid = pub["lessons"][0]["lesson_id"]
        self.assertEqual(pub["clock_minute"], 0)

        st, start = self.api.post(f"/lessons/{lid}/start", {})
        self.assertEqual(st, 201, start)
        self.assertEqual(start["mode"], "start")
        tokens = {g["partition"]: g["process_token"] for g in start["grants"]}
        self.assertEqual(set(tokens), {"A", "B"})

        # 课表开跑发放的原授予身份直接用于步结算。
        st, b = self.submit(tokens["A"], 1, "lesson-A-1", [])
        self.assertEqual(st, 201, b)
        self.assertEqual(b["status"], "formal")
        machines = {m["name"]: m for m in self.api.get("/machines")[1]["machines"]}
        self.assertEqual(machines[start["grants"][0]["machine"]]["status"],
                         "occupied")

    def test_concurrent_instruction_registration_step_submit_and_pause(self):
        w = self.world(channels=(), machines=("M1", "M2"))
        eid, ta, tb, rid = w["eid"], w["tokens"]["A"], w["tokens"]["B"], w["run_id"]

        # 阶段一：8 个线程并发为同一 (分区,步) 登记指令，恰一个成功。
        barrier = threading.Barrier(8)
        ins_results = []

        def register(i):
            barrier.wait()
            try:
                code, body = self.api.post(
                    f"/experiments/{eid}/step-instructions",
                    {"step": 7, "targets": ["A"], "content": f"c{i}"},
                    expect_error=True)
                ins_results.append((code, body.get("error")))
            except Exception as exc:  # noqa: BLE001
                ins_results.append(("exc", repr(exc)))

        threads = [threading.Thread(target=register, args=(i,))
                   for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=20)
        self.assertEqual(sum(1 for c, _ in ins_results if c == 201), 1,
                         ins_results)
        self.assertEqual(sum(1 for c, e in ins_results
                             if c == 409 and e == "instruction_conflict"), 7,
                         ins_results)
        self.assertTrue(all(c != 500 for c, _ in ins_results))

        # 阶段二：6 个线程并发提交 A 第 1 步；首个正式化后其余不得覆盖。
        basis_a1 = self.basis(ta, 1)["basis"]
        barrier2 = threading.Barrier(6)
        sub_results = []

        def submit_same(i):
            barrier2.wait()
            try:
                code, body = self.api.post(
                    "/process/step-submit",
                    {"step": 1, "new_state_id": f"A1-race-{i}",
                     "basis": basis_a1, "out_messages": []},
                    token=ta, expect_error=True)
                sub_results.append((code, body.get("status"), body.get("error")))
            except Exception as exc:  # noqa: BLE001
                sub_results.append(("exc", None, repr(exc)))

        threads = [threading.Thread(target=submit_same, args=(i,))
                   for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=20)
        self.assertEqual(sum(1 for c, _s, _e in sub_results if c == 201), 1,
                         sub_results)
        self.assertEqual(sum(1 for c, _s, e in sub_results
                             if c == 409 and e == "step_already_formal"), 5,
                         sub_results)
        prog = self.progress(eid, "A")["partitions"][0]
        self.assertEqual(prog["formal_frontier"], 1)
        self.assertEqual(len(prog["formal_steps"]), 1)
        self.assertIn(prog["formal_steps"][0]["state_id"],
                      {f"A1-race-{i}" for i in range(6)})

        # 阶段三：暂停与 B 第 1 步提交并发，两种顺序都必须给出一致终态。
        basis_b1 = self.basis(tb, 1)["basis"]
        barrier3 = threading.Barrier(2)
        race = []

        def do_pause():
            barrier3.wait()
            try:
                code, body = self.api.post(
                    f"/experiments/{eid}/runs/{rid}/pause", {},
                    expect_error=True)
                race.append(("pause", code, body.get("status"),
                             body.get("error")))
            except Exception as exc:  # noqa: BLE001
                race.append(("pause-exc", None, None, repr(exc)))

        def do_submit_b():
            barrier3.wait()
            try:
                code, body = self.api.post(
                    "/process/step-submit",
                    {"step": 1, "new_state_id": "B1-race",
                     "basis": basis_b1, "out_messages": []},
                    token=tb, expect_error=True)
                race.append(("submit", code, body.get("status"),
                             body.get("error")))
            except Exception as exc:  # noqa: BLE001
                race.append(("submit-exc", None, None, repr(exc)))

        t1 = threading.Thread(target=do_pause)
        t2 = threading.Thread(target=do_submit_b)
        t1.start(); t2.start()
        t1.join(timeout=20); t2.join(timeout=20)
        self.assertEqual(len(race), 2, race)
        for r in race:
            self.assertNotIn("exc", r[0], race)
            self.assertNotEqual(r[1], 500, race)
        pause_out = [r for r in race if r[0] == "pause"][0]
        submit_out = [r for r in race if r[0] == "submit"][0]
        self.assertEqual(pause_out[1], 200)
        self.assertIn(submit_out[1], (201, 409))
        if submit_out[1] == 409:
            self.assertEqual(submit_out[3], "run_not_active")
        else:
            self.assertEqual(submit_out[2], "formal")

        run = self.api.get(f"/experiments/{eid}/runs/{rid}")[1]["run"]
        self.assertEqual(run["status"], "paused")
        snap = self.pause_view(eid, rid)
        self.assertEqual(snap["mode"], "step")
        # 无论谁先谁后，查询都反映一次完整办理后的状态。
        prog_final = self.progress(eid)
        self.assertEqual({p["partition"]: p["formal_frontier"]
                          for p in prog_final["partitions"]},
                         {"A": 1, "B": 1 if submit_out[1] == 201 else 0})


if __name__ == "__main__":
    unittest.main(verbosity=2)
