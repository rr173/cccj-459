#!/usr/bin/env python3
"""自习机时授权与核销的可复跑演示（仅标准库）。

在进程内启动真实 HTTP 服务（临时数据库），按“登记拨款 -> 覆盖校验开跑 ->
推进时钟核销 -> 截止自动暂停 -> 调整保护 -> 重放幂等”的顺序调用接口并打印
关键回执。运行：

    cd traffic-sim-lab
    python3 -I scripts/demo_quotas.py

脚本最后逐句校验关键结果，任一不符以非零码退出。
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

    def call(self, method: str, path: str, body: dict | None = None,
             token: str | None = None):
        data = json.dumps(body or {}, ensure_ascii=False).encode("utf-8") \
            if body is not None else None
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

    def post(self, path: str, body: dict | None = None, token: str | None = None):
        body = dict(body or {})
        body.setdefault("request_id", "demo-" + uuid.uuid4().hex)
        return self.call("POST", path, body, token)

    def get(self, path: str, token: str | None = None):
        return self.call("GET", path, None, token)


def show(title: str, status: int, payload) -> None:
    print(f"\n== {title} [HTTP {status}] ==")
    print(json.dumps(payload, ensure_ascii=False, indent=2)[:2400])


def main() -> int:
    tmp = tempfile.TemporaryDirectory()
    db = os.path.join(tmp.name, "demo.db")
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

    try:
        # 1. 登记 6 台机器与两个实验（同小组 G1 的两次自习并行，实验各自独立）。
        for name in ("PC-01", "PC-02", "PC-03", "PC-04", "PC-05", "PC-06"):
            s, _ = api.post("/machines", {"name": name})
            check(s == 201, f"登记机器 {name}")

        def experiment(name: str) -> str:
            s, b = api.post("/experiments", {
                "name": name,
                "partitions": [
                    {"name": "A", "initial_state": "init-A"},
                    {"name": "B", "initial_state": "init-B"}],
            })
            check(s == 201, f"登记实验 {name}")
            return b["experiment_id"]

        exp1, exp2 = experiment("晚高峰仿真-一组"), experiment("晚高峰仿真-二组")

        # 2. 登记两笔拨款：小额早到期 + 兜底（同一小组 G1），合计恰好 20 单位。
        s, a1 = api.post("/quota-allocations", {
            "name": "实训处机时-早段", "groups": ["G1"],
            "start": 0, "end": 8, "total_minutes": 10})
        show("登记拨款 1", s, a1)
        check(s == 201, "拨款 1 登记成功（[0,8) 总额 10）")
        qa1 = a1["allocation"]["allocation_id"]
        s, a2 = api.post("/quota-allocations", {
            "name": "实训处机时-全天", "groups": ["G1"],
            "start": 0, "end": 100, "total_minutes": 10})
        check(s == 201, "拨款 2 登记成功（[0,100) 总额 10）")
        qa2 = a2["allocation"]["allocation_id"]

        # 3. 自习开跑：2 台机器、截止分钟 10，共需 20 单位，分摊到两笔拨款。
        s, run1 = api.post(f"/experiments/{exp1}/study-runs", {
            "group_id": "G1", "deadline_minute": 10,
            "assignments": {"A": "PC-01", "B": "PC-02"}})
        show("自习开跑（分摊两笔拨款）", s, run1)
        check(s == 201, "第一条自习运行授权成功")
        plan = {p["allocation_id"]: p for p in run1["coverage_plan"]}
        check(plan[qa1]["units"] == 10 and plan[qa1]["minute_ranges"] == [[0, 5]],
              "早到期拨款优先用尽分钟 0..4（10 单位）")
        check(plan[qa2]["units"] == 10 and plan[qa2]["minute_ranges"] == [[5, 10]],
              "余额由全天拨款承担分钟 5..9（10 单位）")
        rid1 = run1["run_id"]

        # 4. 额度不足时拒绝开跑（再要 20，但两笔合计只剩 40）。
        s, denied = api.post(f"/experiments/{exp2}/study-runs", {
            "group_id": "G1", "deadline_minute": 10,
            "assignments": {"A": "PC-03", "B": "PC-04"}})
        show("覆盖不足被拒", s, denied)
        check(s == 409 and denied["error"] == "quota_insufficient_coverage",
              "无全额覆盖方案时拒绝开跑且不发放机位")
        check(all(m["status"] == "idle" for m in
                  api.get("/machines")[1]["machines"]
                  if m["name"] in ("PC-03", "PC-04")),
              "被拒请求不占用机器")

        # 5. 上调拨款 2 总额到 30（新增 20）后第二条运行可开跑。
        s, adj = api.post(f"/quota-allocations/{qa2}/adjust",
                          {"total_minutes": 30})
        check(s == 200 and adj["allocation"]["total_minutes"] == 30,
              "拨款 2 总额上调到 30")
        s, run2 = api.post(f"/experiments/{exp2}/study-runs", {
            "group_id": "G1", "deadline_minute": 8,
            "assignments": {"A": "PC-03", "B": "PC-04"}})
        check(s == 201, "第二条自习运行授权成功（截止分钟 8）")
        rid2 = run2["run_id"]

        # 6. 推进 5 分钟：按预留逐笔核销。
        #    第二条运行加入时整体重排了未用预留（题面允许的合法重安排）：
        #    早到期拨款 qa1 让给只在分钟 0..7 运行的运行二（用满 10），
        #    运行一的 20 单位全部改由 qa2 承担。已发生分钟 0..4 核销结果：
        s, clk = api.post("/clock/advance", {"minutes": 5})
        show("时钟推进 5 分钟后的核销", s, clk["settlement"])
        check(clk["minute"] == 5, "时钟到分钟 5")
        view1 = api.get(f"/quota-allocations/{qa1}")[1]["allocation"]
        view2 = api.get(f"/quota-allocations/{qa2}")[1]["allocation"]
        check(view1["used_minutes"] == 10,
              f"拨款 1 已核销 10（重排后专供运行二，实际 {view1['used_minutes']}）")
        check(view2["used_minutes"] == 10,
              f"拨款 2 已核销 10（运行一分钟 0..4，实际 {view2['used_minutes']}）")

        sr = api.get(f"/study-runs/{rid1}")[1]["study_run"]
        show("自习运行用量查询", 200, sr)
        check(sr["authorization"]["interval"] == [0, 10], "授权区间 [0,10)")
        check(sr["usage"]["used_machine_minutes"] == 10, "运行一实际用量 10 机器分钟")
        check({d["allocation_id"] for d in sr["usage"]["deductions"]} == {qa2},
              "运行一重排后扣自兜底拨款，分笔扣款仍可追溯到具体拨款与分钟区间")

        # 7. 当前分钟 5 提前暂停运行二：分钟 0..4 已核销（5*2=10），从分钟 5 起
        #    停止计费，[5,8) 的预留释放给其他运行。
        s, pause = api.post(f"/experiments/{exp2}/runs/{rid2}/pause", {})
        show("提前暂停运行二", s, pause.get("study_billing"))
        check(pause["study_billing"]["billing_end_minute"] == 5,
              f"暂停分钟 5 起停止用量（计费终点 {pause['study_billing']['billing_end_minute']}）")
        check(pause["study_billing"]["used_machine_minutes"] == 10,
              "运行二暂停时已核销 10 机器分钟（分钟 0..4）")
        for g in run2["grants"]:
            api.post("/process/shutdown/ack", {}, token=g["process_token"])
        # 释放出的 [5,8) 余额可安排给新的自习运行（3 分钟 *2 台 = 6 单位）。
        s, run3 = api.post(f"/experiments/{exp2}/study-runs", {
            "group_id": "G1", "deadline_minute": 8,
            "assignments": {"A": "PC-03", "B": "PC-04"}})
        check(s == 201, "释放出的余额可安排给新的自习运行（接跑）")

        # 8. 时钟一次跳到 12：越过多个截止分钟，各自只用到自己的截止分钟并自动暂停。
        s, clk = api.post("/clock/advance", {"minute": 12})
        show("跳到分钟 12：自动暂停", s,
             [{"run_id": x["run_id"], "paused_at_minute": x["paused_at_minute"]}
              for x in clk["settlement"]["auto_paused"]])
        paused_ids = {x["run_id"] for x in clk["settlement"]["auto_paused"]}
        check(rid1 in paused_ids and run3["run_id"] in paused_ids,
              "运行一计到分钟 10、接跑运行计到分钟 8，均自动暂停并保存进度")
        # 最终：qa1 用满 10（运行二），qa2 承担运行一 20 + 接跑运行 6 = 26。
        check(api.get(f"/quota-allocations/{qa1}")[1]["allocation"]["used_minutes"] == 10,
              "拨款 1 用量停在总额 10，截止后不继续计费")
        check(api.get(f"/quota-allocations/{qa2}")[1]["allocation"]["used_minutes"] == 26,
              "拨款 2 最终核销 26（运行一 20 + 接跑运行 6），分笔分摊与承诺一致")

        # 9. 旧凭据不能再推进仿真；等待退机不计机时。
        token = run1["grants"][0]["process_token"]
        s, bad = api.post("/process/messages",
                          {"channel_id": "ch_x", "content": "z"}, token=token)
        check(s == 409 and bad["error"] == "run_not_active",
              "暂停后旧凭据不能再推进仿真")
        used_before = api.get(f"/quota-allocations/{qa2}")[1]["allocation"]["used_minutes"]
        api.post("/process/shutdown/ack", {}, token=token)
        api.post("/clock/advance", {"minutes": 4})
        check(api.get(f"/quota-allocations/{qa2}")[1]["allocation"]["used_minutes"]
              == used_before, "等待退机期间不计机时")

        # 10. 调整保护：不能把总额降到已用量以下，也不能打破剩余承诺。
        s, bad = api.post(f"/quota-allocations/{qa2}/adjust",
                          {"total_minutes": 1})
        check(s == 409 and bad["error"] == "quota_total_below_used",
              "总额低于已核销用量时拒绝调整")

        # 11. 写请求重放不重复扣款 / 不重复发放机位。
        #     原拨款已近用尽，先给小组补一笔新拨款供接跑使用。
        s, a3 = api.post("/quota-allocations", {
            "name": "追加机时", "groups": ["G1"],
            "start": 0, "end": 100, "total_minutes": 40})
        check(s == 201, "为接跑补登一笔拨款")
        body = {"request_id": "demo-replay-1", "group_id": "G1",
                "deadline_minute": 20,
                "assignments": {"A": "PC-01", "B": "PC-02"}}
        for g in run1["grants"]:
            api.post("/process/shutdown/ack", {}, token=g["process_token"])
        s1, r1 = api.call("POST", f"/experiments/{exp1}/study-runs", body)
        s2, r2 = api.call("POST", f"/experiments/{exp1}/study-runs", body)
        check(s1 == 201 and s2 == 201 and r1["run_id"] == r2["run_id"],
              "同请求号重送返回同一运行，不重复发放机位")
        check(len(api.get("/study-runs")[1]["study_runs"]) == 4,
              "自习运行总数不因重放而增加（重放只返回原运行）")

        print("\n演示完成。" + ("全部校验通过 ✅" if not failures
                              else f"存在 {len(failures)} 个失败 ❌"))
        return 0 if not failures else 1
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=5)
        tmp.cleanup()


if __name__ == "__main__":
    raise SystemExit(main())
