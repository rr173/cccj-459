#!/usr/bin/env python3
"""步结算模式（step mode）全流程可复跑演示（仅 Python 标准库）。

在进程内启动真实 HTTP 服务（临时数据库），用短字符串模拟 A/B 两个分区的
计算进程，完整走一遍任务说明的故事：

  老师在仿真进行中临时封闭道路 -> 为未来第 4 步登记并修订指令；
  快分区 A 抢先交出暂定结果 -> 指令版本变更 / 后到消息先后使旧依据失效、
  级联；A 重算后自动正式完成，老师进度只认正式步且指令随即锁定；
  老师申请暂停 -> 换机器接跑 -> 逻辑步号、状态与在途消息编号延续。

运行（在项目根目录 traffic-sim-lab 下）：

    python3 -I scripts/demo_step_mode.py

脚本对每一步关键结果自带校验，任一不符以非零码退出。
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import threading
import urllib.error
import urllib.request
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "app"))

import server  # noqa: E402


class Api:
    def __init__(self, base: str):
        self.base = base

    def call(self, method, path, body=None, token=None):
        data = json.dumps(body or {}, ensure_ascii=False).encode("utf-8")
        headers = {"Content-Type": "application/json"}
        if token:
            headers["X-Process-Token"] = token
        req = urllib.request.Request(self.base + path, data=data,
                                    headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read().decode("utf-8"))

    def post(self, path, body=None, token=None):
        body = dict(body or {})
        body.setdefault("request_id", "demo-step-" + uuid.uuid4().hex)
        return self.call("POST", path, body, token)

    def get(self, path, token=None):
        return self.call("GET", path, None, token)


def main() -> int:
    tmp = tempfile.TemporaryDirectory()
    db = os.path.join(tmp.name, "demo-step.db")
    httpd = server.build_server(db, port=0)
    port = httpd.server_address[1]
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    api = Api(f"http://127.0.0.1:{port}")
    failures: list[str] = []

    def check(cond: bool, msg: str) -> None:
        print(("  ✓ " if cond else "  ✗ ") + msg)
        if not cond:
            failures.append(msg)

    def line(title: str) -> None:
        print(f"\n--- {title} ---")

    def basis(token: str, step: int) -> dict:
        st, b = api.get(f"/process/step-basis?step={step}", token=token)
        assert st == 200, b
        return b

    def submit(token: str, step: int, state: str, messages=None,
               used_basis: dict | None = None):
        b = used_basis if used_basis is not None else basis(token, step)["basis"]
        return api.post("/process/step-submit", {
            "step": step, "new_state_id": state, "basis": b,
            "out_messages": messages or []}, token=token)

    try:
        # 1. 登记机器、实验（两条单向通道 A->B、B->A）并开跑。
        line("1. 登记机器 / 实验 / 开跑（原实验、机位接口不变）")
        for name in ("PC-01", "PC-02", "PC-03", "PC-04"):
            st, _ = api.post("/machines", {"name": name})
            check(st == 201, f"登记机器 {name}")
        st, exp = api.post("/experiments", {
            "name": "临时封路交通仿真",
            "partitions": [
                {"name": "A", "initial_state": "init-A"},
                {"name": "B", "initial_state": "init-B"},
            ],
            "channels": [
                {"sender": "A", "receiver": "B"},
                {"sender": "B", "receiver": "A"},
            ],
        })
        check(st == 201, "实验登记成功（含两条单向通道）")
        eid = exp["experiment_id"]
        cid_ab = next(c["channel_id"] for c in exp["channels"]
                      if c["sender"] == "A")
        cid_ba = next(c["channel_id"] for c in exp["channels"]
                      if c["sender"] == "B")

        st, run = api.post(f"/experiments/{eid}/runs", {
            "assignments": {"A": "PC-01", "B": "PC-02"}})
        check(st == 201, "整组机位原子授予，返回原进程凭据")
        rid = run["run_id"]
        ta = {g["partition"]: g["process_token"] for g in run["grants"]}["A"]
        tb = {g["partition"]: g["process_token"] for g in run["grants"]}["B"]

        # 2. 启用步结算模式：每条通道登记正整数最短通行步数（这里均为 2）。
        line("2. 启用步结算模式：A->B d=2，B->A d=2（逻辑步从第0步起始状态起）")
        st, mode = api.post(f"/experiments/{eid}/step-mode", {"channels": [
            {"channel_id": cid_ab, "min_steps": 2},
            {"channel_id": cid_ba, "min_steps": 2},
        ]})
        check(st == 201 and len(mode["channels"]) == 2,
              "两条通道的最短通行步数已登记")
        st, blocked = api.post("/process/messages",
                               {"channel_id": cid_ab, "content": "old"},
                               token=ta)
        check(st == 409 and blocked["error"] == "step_mode_active",
              "旧逐条消息 / 检查点接口在新模式下被拦截，不能绕过步结算")

        # 3. 第 1 步：依据是第 0 步起始状态；到达步 >= 发送步 + d。
        line("3. 两个分区完成第 1 步（依据=第0步起始状态；消息指定到达步）")
        bA1 = basis(ta, 1)
        check(bA1["basis"]["predecessor"]["kind"] == "initial"
              and bA1["basis"]["predecessor"]["state_id"] == "init-A",
              "A 第1步依据引用第0步起始状态 init-A")
        st, rA1 = submit(ta, 1, "A@1", [
            {"channel_id": cid_ab, "arrive_step": 3, "content": "A1 车流@步3"}])
        check(st == 201 and rA1["status"] == "formal",
              "A 第1步条件满足即自动正式完成，消息编号沿用转正式")
        m_a1 = rA1["messages"][0]["message_id"]

        st, rB1 = submit(tb, 1, "B@1", [
            {"channel_id": cid_ba, "arrive_step": 3, "content": "B1 车流@步3"}])
        check(rB1["status"] == "formal", "B 第1步自动正式完成")
        m_b1 = rB1["messages"][0]["message_id"]

        # 4. 快分区 A 继续推进到第 3 步（第 2、3 步对 B 完成度的要求被
        #    max(0,t-d) 放宽；A 不等 B 追上）。
        line("4. 快进程 A 连续完成第 2、3 步（不等慢分区 B）")
        st, rA2 = submit(ta, 2, "A@2", [
            {"channel_id": cid_ab, "arrive_step": 4, "content": "A2 车流@步4"}])
        check(rA2["status"] == "formal", "A 第2步自动正式完成")
        st, rA3 = submit(ta, 3, "A@3", [
            {"channel_id": cid_ab, "arrive_step": 5, "content": "A3 车流@步5"}])
        check(rA3["status"] == "formal",
              "A 第3步正式（d=2 时接收方第3步只要求 B 完成到 max(0,3-2)=1）")

        # 5. 老师在仿真进行中临时封路：为未来第 4 步登记指令 v1（目标 A）。
        line("5. 老师临时封闭道路：为第4步登记指令 v1，目标分区 A")
        st, ins = api.post(f"/experiments/{eid}/step-instructions", {
            "step": 4, "targets": ["A"],
            "content": "第4步起封闭中山路 A->B，受影响车辆绕行人民路"})
        check(st == 201 and ins["instruction"]["version"] == 1, "指令登记成功 v1")
        iid = ins["instruction"]["instruction_id"]

        # 6. A 抢交第 4 步暂定结果：此时 B 正式前沿只有 1，
        #    A 第4步的入通道确定要求 B 完成到 max(0,4-2)=2 -> 保持暂定。
        line("6. A 抢先提交第4步（带 v1 依据），因 B 未到第2步而为暂定")
        a4_basis_v1 = basis(ta, 4)["basis"]
        check(a4_basis_v1["instruction"] and a4_basis_v1["instruction"]["version"] == 1,
              "A4 依据包含指令 v1 及版本号")
        st, rA4_early = submit(ta, 4, "A@4-封路v1抢先", [
            {"channel_id": cid_ab, "arrive_step": 6, "content": "A4 v1 出消息@步6"}],
            used_basis=a4_basis_v1)
        check(rA4_early["status"] == "tentative", "A4 抢先结果为暂定")

        # 7. 老师修订指令内容 -> 版本 v2；基于 v1 依据的暂定 A4 立即失效。
        line("7. 老师替换指令内容（v1 -> v2）：旧依据暂定结果失效")
        st, rep = api.post(
            f"/experiments/{eid}/step-instructions/{iid}/replace",
            {"content": "第4步起封闭中山路，改走城北立交（最新方案）"})
        check(st == 200 and rep["instruction"]["version"] == 2, "指令版本递增到 v2")
        check(any(x["partition"] == "A" and x["step"] == 4
                  for x in rep["invalidated"]),
              "A4 暂定结果被标记失效（instruction_changed 级联）")
        cur4 = basis(ta, 4)["current_result"]
        check(cur4["status"] == "invalid"
              and cur4["invalid_reason"] == "instruction_changed",
              f"查询可见 A4 已失效（{cur4['invalid_reason']}）")
        st, stale = submit(ta, 4, "A@4-迟到旧依据", [], used_basis=a4_basis_v1)
        check(st == 409 and stale["error"] == "basis_stale",
              "迟到的旧依据被拒绝，不能覆盖当前结果")

        # 8. A 按 v2 重算 A4，仍暂定；随后 B 完成第 2 步，其到达第4步的
        #    消息“后来加入”A4 应收集合 -> 再次失效（与消息撤掉同处理）。
        line("8. A 按 v2 重算；B 第2步的消息后到，A4 再次因消息集合变化失效")
        st, rA4_v2 = submit(ta, 4, "A@4-封路v2重算", [
            {"channel_id": cid_ab, "arrive_step": 6, "content": "A4 v2 出消息@步6"}])
        check(rA4_v2["status"] == "tentative", "重算结果在来件确定前仍暂定")

        st, rB2 = submit(tb, 2, "B@2", [
            {"channel_id": cid_ba, "arrive_step": 4,
             "content": "B2 后到车流@步4"}])
        check(rB2["status"] == "formal", "B 第2步自动正式完成")
        m_b2 = rB2["messages"][0]["message_id"]

        cur4b = basis(ta, 4)["current_result"]
        check(cur4b["status"] == "invalid"
              and cur4b["invalid_reason"] == "incoming_changed",
              "后到消息使 A4 失效（消息加入 / 撤掉同等处理）")
        incoming4 = basis(ta, 4)["basis"]["incoming_messages"]
        check(any(m["message_id"] == m_b2 for m in incoming4),
              "A4 当前依据包含后到消息及其编号")

        # 9. A 用完整最新依据第三次提交 A4：条件齐备 -> 自动正式完成。
        line("9. A 用最新依据重算 A4，条件满足自动正式完成")
        st, rA4_final = submit(ta, 4, "A@4-封路v2最终状态", [
            {"channel_id": cid_ab, "arrive_step": 6,
             "content": "A4 封路绕行最终出消息@步6"}])
        check(st == 201 and rA4_final["status"] == "formal",
              "A4 正式完成（无需老师发布，也不等无关分区）")
        m_a4_final = rA4_final["messages"][0]["message_id"]

        # 10. 指令锁定；老师进度只含正式步、状态与实际使用的指令版本。
        line("10. 目标分区已正式完成第4步 -> 指令锁定；老师查正式进度")
        st, rep2 = api.post(
            f"/experiments/{eid}/step-instructions/{iid}/replace",
            {"content": "又想改"})
        check(st == 409 and rep2["error"] == "instruction_locked",
              "不能再修改已锁定指令")
        st, rev = api.post(
            f"/experiments/{eid}/step-instructions/{iid}/revoke", {})
        check(st == 409 and rev["error"] == "instruction_locked",
              "不能再撤销已锁定指令")

        st, prog = api.get(f"/experiments/{eid}/step-progress")
        check(st == 200, "老师按分区查询进度成功")
        by = {p["partition"]: p for p in prog["partitions"]}
        a4 = next(s for s in by["A"]["formal_steps"] if s["step"] == 4)
        check(by["A"]["formal_frontier"] == 4, "A 正式前沿 = 第4步")
        check(a4["state_id"] == "A@4-封路v2最终状态",
              "老师看到的 A4 状态是最终正式状态（暂定 / 失效不计入）")
        check(a4["instruction"] and a4["instruction"]["version"] == 2
              and "城北立交" in a4["instruction"]["content"],
              "正式步记录实际使用的指令 v2（不是抢先时的 v1）")
        print("  老师视角 A 正式步:",
              [(s["step"], s["state_id"],
                (s["instruction"] or {}).get("version"))
               for s in by["A"]["formal_steps"]])
        print("  老师视角 B 正式步:",
              [(s["step"], s["state_id"]) for s in by["B"]["formal_steps"]])

        # 11. 暂停：保存正式进度、指令与“已正式发送但到达步未正式完成”的消息。
        line("11. 申请暂停：保存正式进度 / 指令 / 在途正式消息；暂定留待重算")
        st, pause = api.post(f"/experiments/{eid}/runs/{rid}/pause", {})
        check(st == 200 and pause.get("mode") == "step", "步模式暂停成功")
        pend_ids = {m["message_id"] for m in pause["pending_messages"]}
        check(m_a4_final in pend_ids and m_a1 in pend_ids,
              "A 已正式发送、B 尚未完成到达步的消息按原编号保存")
        check(m_b2 not in pend_ids and m_b1 not in pend_ids,
              "已被 A 正式步消费的 B 消息不在在途清单")
        check(iid in {i["instruction_id"] for i in pause["instructions"]},
              "已生效 / 待生效指令（含 v2 内容）已保存")
        print("  暂停 counts:", json.dumps(pause["counts"], ensure_ascii=False))

        code, body = api.post("/process/step-submit", {
            "step": 4, "new_state_id": "暂停后旧凭据",
            "basis": basis(ta, 4)["basis"], "out_messages": []}, token=ta)
        check(code == 409 and body["error"] == "run_not_active",
              "原运行凭据暂停后不能再改动计算")

        # 12. 旧进程退出、换机器接跑；逻辑步号 / 状态 / 消息编号延续。
        line("12. 旧进程退出确认，换 PC-03 / PC-04 接跑")
        st, _ = api.post("/process/shutdown/ack", {}, token=ta)
        check(st == 200, "A 旧进程确认退出、释放 PC-01")
        st, _ = api.post("/process/shutdown/ack", {}, token=tb)
        check(st == 200, "B 旧进程确认退出、释放 PC-02")
        st, resume = api.post(f"/experiments/{eid}/runs", {
            "assignments": {"A": "PC-03", "B": "PC-04"}})
        check(st == 201 and resume["mode"] == "resume", "换机器接跑成功")
        ntok = {g["partition"]: g["process_token"] for g in resume["grants"]}
        check({g["partition"]: g["state_label"] for g in resume["grants"]}
              == {"A": "A@4-封路v2最终状态", "B": "B@2"},
              "接跑凭据携带暂停时的正式状态")
        ta2, tb2 = ntok["A"], ntok["B"]

        bA4_after = basis(ta2, 4)
        check(any(m["message_id"] == m_b2 for m in
                  bA4_after["basis"]["incoming_messages"]),
              "接跑后待处理消息原编号仍在依据中")

        # 13. 接跑后继续报步：B3、A5 均自动正式，前沿延续。
        line("13. 接跑后沿用逻辑步数继续结算（B3 -> A5）")
        st, rB3 = submit(tb2, 3, "B@3", [
            {"channel_id": cid_ba, "arrive_step": 5, "content": "B3@步5"}])
        check(rB3["status"] == "formal", "B 用新凭据报第3步并自动正式")
        st, rA5 = submit(ta2, 5, "A@5-接跑后", [
            {"channel_id": cid_ab, "arrive_step": 7, "content": "A5@步7"}])
        check(st == 201 and rA5["status"] == "formal",
              "A 沿用逻辑步号报第5步并自动正式完成")

        st, prog2 = api.get(f"/experiments/{eid}/step-progress")
        frontier = {p["partition"]: p["formal_frontier"]
                    for p in prog2["partitions"]}
        check(frontier == {"A": 5, "B": 3},
              f"接跑后正式前沿延续为 {frontier}（逻辑步数不重置）")

        print("\n演示完成。" + ("全部校验通过 ✅" if not failures
                              else f"存在 {len(failures)} 个失败 ❌: {failures}"))
        return 0 if not failures else 1
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=5)
        tmp.cleanup()


if __name__ == "__main__":
    raise SystemExit(main())
