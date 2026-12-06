#!/usr/bin/env python3
"""实训课表发布 + 到场放行的可复跑演示（仅标准库）。

在进程内启动真实 HTTP 服务（临时数据库），按“登记 -> 排课 -> 推进时钟 ->
到场开跑 -> 查询”的顺序调用接口并打印关键回执。运行：

    cd traffic-sim-lab
    python3 -I scripts/demo_schedule.py

也可以用它做冒烟：脚本最后会校验每一步的关键结果，任一不符以非零码退出。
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
        # 1. 登记机器与实验（两个分区）。
        for name in ("PC-01", "PC-02", "PC-03", "PC-04"):
            s, _ = api.post("/machines", {"name": name})
            check(s == 201, f"登记机器 {name}")
        s, exp = api.post("/experiments", {
            "name": "路网交通仿真实训",
            "partitions": [
                {"name": "A", "initial_state": "init-A"},
                {"name": "B", "initial_state": "init-B"},
            ],
            "channels": [{"sender": "A", "receiver": "B"}],
        })
        check(s == 201, "登记实验")
        exp_id = exp["experiment_id"]

        # 2. 教务发布一个班级的两次顺序课次；每课次给候选时刻与分区机器名单。
        s, pub = api.post("/schedules", {
            "class_id": "班-2026-01",
            "sessions": [
                {
                    "experiment_id": exp_id,
                    "candidate_times": [
                        {"start": 10, "end": 50},
                        {"start": 120, "end": 160},
                    ],
                    "machines": {"A": ["PC-01", "PC-02"], "B": ["PC-03", "PC-04"]},
                },
                {
                    "experiment_id": exp_id,
                    "candidate_times": [
                        {"start": 60, "end": 100},
                        {"start": 170, "end": 210},
                    ],
                    "machines": {"A": ["PC-01", "PC-02"], "B": ["PC-03", "PC-04"]},
                },
            ],
        })
        show("发布课表", s, pub)
        check(s == 201, "课表发布成功（全部课次一起可排）")
        lessons = pub["lessons"]
        check([(l["start"], l["end"]) for l in lessons] == [(10, 50), (60, 100)],
              "确定起止时刻按授课顺序为 [10,50)、[60,100)")
        lid = lessons[0]["lesson_id"]

        # 3. 值班员把机房时钟推进到第一课次开始时刻。
        s, clock = api.post("/clock/advance", {"minutes": 10})
        show("时钟推进", s, clock)
        check(clock["minute"] == 10, "当前分钟 = 10")

        # 4. 老师查询课次状态（待开 / 可开）。
        s, view = api.get(f"/lessons/{lid}")
        show("开跑前查询课次", s, view)
        check(view["lesson"]["phase"] == "open", "第一课次处于课时内 open")

        # 5. 到场凭课次编号开跑：服务端选此刻实际空闲且保证剩余课表可行的整组机器，
        #    并发放现有运行与进程凭据（启动状态）。
        s, start = api.post(f"/lessons/{lid}/start", {})
        show("到场开跑", s, start)
        check(s == 201, "第一课次开跑成功")
        check(start["mode"] == "start", "使用启动状态 start")
        grants = {g["partition"]: g for g in start["grants"]}
        check(set(grants) == {"A", "B"}, "发放 A/B 两分区凭据")
        check({p: grants[p]["machine"] for p in grants} ==
              {"A": "PC-01", "B": "PC-03"}, "选配机器 PC-01 / PC-03")
        token_a = grants["A"]["process_token"]

        # 6. 进程凭据可直接使用现有接口（查询停机要求）。
        s, sd = api.get("/process/shutdown", token=token_a)
        show("进程凭据查询", s, sd)
        check(s == 200 and sd["shutdown_required"] is False, "进程凭据可用")

        # 7. 老师查询发布课次：状态已开、运行编号与机器已发放。
        s, sch = api.get(f"/schedules/{pub['schedule_id']}")
        show("查询课表", s, {
            "clock_minute": sch["clock_minute"],
            "lessons": [{
                "lesson_id": l["lesson_id"], "seq": l["seq"],
                "time": [l["start"], l["end"]], "status": l["status"],
                "phase": l["phase"], "run_id": l["run_id"],
                "machines": {p["partition"]: p["actual_machine"]
                             for p in l["partitions"]},
            } for l in sch["lessons"]],
        })
        check(sch["lessons"][0]["status"] == "running", "第一课次状态 running")
        check(sch["lessons"][0]["run_id"] == start["run_id"], "能查到运行编号")

        # 8. 重复开跑只对应同一运行（换请求号返回原凭据）。
        s, again = api.post(f"/lessons/{lid}/start", {})
        check(s == 200 and again["already_started"]
              and again["run_id"] == start["run_id"], "重复开跑返回同一运行")

        # 9. 登记一条不冲突的检修；再演示一条会冲掉课表的检修被拒绝。
        s, m1 = api.post("/maintenance",
                         {"machine": "PC-04", "start": 60, "end": 90,
                          "note": "第二课次前后的保养"})
        check(s == 201, "登记 PC-04 [60,90) 检修（第二课次 B 用 PC-03，仍可排）")
        s, m2 = api.post("/maintenance",
                         {"machine": "PC-03", "start": 10, "end": 50})
        check(s == 409 and m2["error"] == "maintenance_conflict",
              "登记 PC-03 覆盖已开跑课次机位的检修被拒绝")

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
