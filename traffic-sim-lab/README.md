# 多机交通仿真实验——暂停 / 接跑 + 实训课表发布 / 到场放行管理后端

职校实训机房多机交通仿真的机位与实验进度管理服务。工作进程与检查点文件均由
客户端用短字符串（`process_token`、`state_label`、消息 `content`）模拟，
服务端**不运行任何仿真程序**，只负责：

- 实验、分区、单向通道与共用机器名单的登记；
- 每次运行的整组机位原子授予（任一机器不可用则整体不开始）；
- 分区进度（已受理发送 + 已应用，按受理顺序统一编号）与检查点管理；
- 暂停时冻结进度，计算**逐分区尽可能靠后的合法检查点组合**，
  判定消息的保留 / 补投 / 舍弃；
- 旧进程停机确认与机器释放、换批机器接跑、再次暂停；
- **实训课表发布**：班级 + 按授课顺序的课次 + 每课次候选时刻与各分区机器名单，
  一次性求出全部课次的确定起止时刻与机位见证，并保证此前已发布课时仍可兑现；
- **到场放行**：课时内凭课次编号开跑，按此刻实际空闲机器整组选配，
  且保证固定后其余预约仍能按公布时间安排，发放现有运行与进程凭据；
- 逻辑分钟时钟（值班员向前推进）、机器检修登记及其对课表的可行性保护、
  课次取消与未开跑机位调换、手工开跑的课表余量保护；
- 请求号幂等、并发与重启后的一致性。

仅依赖 Python 3 标准库（`http.server` + `sqlite3`），无需安装任何第三方包。

## 运行

```bash
cd traffic-sim-lab
python3 -I app/server.py --db /tmp/lab.db --port 8000
# 服务已启动: http://127.0.0.1:8000  数据库: /tmp/lab.db
```

删除数据库文件即可得到一套全新环境；数据库文件保留则重启后状态完整恢复
（WAL 模式，所有写操作在 `BEGIN IMMEDIATE` 事务内完成）。

## 测试与演示

```bash
cd traffic-sim-lab
python3 -I -m unittest discover -s tests -v   # 56 个用例，全部走真实 HTTP 栈
python3 -I scripts/demo_schedule.py           # 课表全流程可复跑演示（自带校验）
```

测试分三个文件：

| 文件 | 用例数 | 覆盖 |
| --- | --- | --- |
| `tests/test_server.py` | 12 | 原有暂停截断 / 补投 / 幂等 / 并发抢机 / 重启 / 鉴权 |
| `tests/test_scheduling.py` | 13 | 排程求解器纯算法：顺序、班级 / 实验冲突、机器互斥、检修、固定机位、回溯 |
| `tests/test_schedule.py` | 31 | 课表发布、时钟、检修保护、边界开跑、无机位重试、剩余课表保证、取消 / 调机、手工余量保护、并发开跑、重启重放 |

每个用例使用独立临时数据库与随机端口，可任意重复运行。

---

# 实训课表子系统

## 时间模型

- 机房时间是**从 0 开始的整数分钟**，由值班员通过时钟接口向前推进；
  服务端不使用墙钟作为课表时间。
- 课时与检修时段都是**左闭右开**区间 `[start, end)`：
  `[10,20)` 与 `[20,30)` 首尾相接不冲突；在分钟 `20` 可以开 `[20,30)` 的课，
  到分钟 `30` 该课已结束、未开跑不能补开。
- 排课求解只考虑当前分钟起仍有效的时段：已彻底结束且未开跑的课次不再参与
  未来排程；暂时在跑的普通进程（手工运行，无公布结束时刻）**不当作未来的
  检修或预约**，只在开跑瞬间按授予占用判定实际空闲。

## 排程规则（求解器 `app/scheduling.py`）

一次发布在单个事务内把**本次申请的全部新课次**与**此前所有未取消、仍有效
的已发布课次**放在一起求解，任一约束无解则整次发布拒绝、不落库：

1. 申请中的课次按数组顺序为授课顺序，选出的时刻必须依次进行：
   前一课次 `end <=` 后一课次 `start`。
2. 同一班级的任意两课次区间不得重叠；同一实验的任意两课次区间不得重叠
   （跨班级同样约束实验）。
3. 每个课次的每个分区在整个课时内使用**同一台**机器，机器只能来自该分区
   申请时给出的名单；同一课次各分区机器互不相同。
4. 一台机器在任意重叠时段只能服务一个分区（跨课次、跨实验、跨班级统一约束）。
5. 机器在课时区间上若存在已登记检修窗口（区间相交）则该 `(机器, 候选时刻)`
   组合不可用。
6. 已发布课次的**时刻固定不移动**；未开跑课次的计划机位只是求解见证，
   后续发布 / 检修登记 / 调机 / 开跑选配都可以调换。
7. 已开跑课次把实际分机固定到本课时结束，求解时作为固定机位约束；
   取消只允许针对 `planned` 课次。

求解器是带 MRV 的完整回溯（课次候选时刻 + 课次内分区机器联合回溯），
返回第一个完整解；题目允许“多种排法任选一种”，确定性首解也让测试可复跑。

## 接口一览（课表部分）

所有写操作（POST）请求体必须带字符串字段 `request_id`；同号同体重送返回
原回执，同号异体返回 `409 request_id_conflict`。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/clock` | 当前逻辑分钟 `{minute}` |
| POST | `/clock/advance` | `{minutes: 正整数}` 向前推进；也接受 `{minute: T}` 只向前设到 T |
| GET | `/maintenance`（或 `/maintenances`） | 检修名单，可加 `?machine=PC-01`；每条含 `active_now` |
| POST | `/maintenance` | 登记检修 `{machine, start, end, note?}`；若使已发布课表无解则 `409 maintenance_conflict` 且不写入 |
| POST | `/schedules` | 发布课表（请求体见下）；成功 `201` 返回 `schedule_id` 与每次确定的起止时刻 |
| GET | `/schedules` | 全部课表摘要 |
| GET | `/schedules/{id}` | 课表详情：每课次时间、状态、阶段、分区名单 / 计划机位 / 实际机位 / 运行编号 |
| GET | `/classes/{class_id}/schedules` | 按班级查课表 |
| GET | `/lessons` | 全部课次，可加 `?class_id=&status=planned|running|cancelled` |
| GET | `/lessons/{id}` | 单个课次完整详情 `{lesson}` |
| POST | `/lessons/{id}/start` | 课时内到场开跑，发放运行与进程凭据 |
| POST | `/lessons/{id}/cancel` | 取消尚未开跑的课次 |
| POST | `/lessons/{id}/plan` | 调换未开跑课次的计划机位 `{assignments:{分区:机器}}`，带全局可行性校验 |

课次阶段 `phase`（由当前时钟实时计算）：

- `upcoming`：`planned` 且 `now < start`（未到课时，不能开跑）；
- `open`：`planned` 且 `start <= now < end`（已进入课时，可开跑）；
- `expired`：`planned` 且 `now >= end`（课时已结束，不能补开）；
- `running` / `running_overtime`：已开跑（后者表示已过公布结束时刻但进程未确认退出）；
- `cancelled`：已取消。

### 发布请求与响应

请求：

```json
{
  "request_id": "pub-20260106-1",
  "class_id": "CLASS-2026-01",
  "sessions": [
    {
      "experiment_id": "exp_0f...",
      "candidate_times": [
        {"start": 10, "end": 50},
        {"start": 120, "end": 160}
      ],
      "machines": {
        "A": ["PC-01", "PC-02"],
        "B": ["PC-03", "PC-04"]
      }
    },
    {
      "experiment_id": "exp_0f...",
      "candidate_times": [
        {"start": 60, "end": 100},
        {"start": 170, "end": 210}
      ],
      "machines": {"A": ["PC-01", "PC-02"], "B": ["PC-03", "PC-04"]}
    }
  ]
}
```

- `candidate_times` 也接受 `{"start_minute","end_minute"}` 或二元数组 `[s,e]`；
  `machines` 也可用别名 `machine_lists` / `partition_machines`；
  课次数组也可用 `lessons` / `items`；班级也接受 `class_no` / `class`。
- `machines` 的键必须恰好是该实验的全部分区名（与既有运行接口的
  `assignments` 同一套分区命名）；名单中的机器必须已登记。
- 每个候选 `start` 必须 `>= 当前分钟`，否则 `400 candidate_before_now`。

成功响应（节选）：

```json
{
  "schedule_id": "sch_aaaaaaaaaaaaaaaa",
  "class_id": "CLASS-2026-01",
  "clock_minute": 0,
  "lessons": [
    {
      "lesson_id": "lsn_bbbbbbbbbbbbbbbb",
      "seq": 0,
      "experiment_id": "exp_0f...",
      "status": "planned",
      "phase": "upcoming",
      "candidate_times": [{"start": 10, "end": 50}, {"start": 120, "end": 160}],
      "start": 10, "end": 50,
      "run_id": null,
      "partitions": [
        {"partition": "A", "candidate_machines": ["PC-01", "PC-02"],
         "planned_machine": "PC-01", "actual_machine": null, "grant_id": null},
        {"partition": "B", "candidate_machines": ["PC-03", "PC-04"],
         "planned_machine": "PC-03", "actual_machine": null, "grant_id": null}
      ]
    }
  ]
}
```

失败码：`400 bad_request / candidate_before_now / assignment_mismatch`、
`404 not_found / experiment 或机器不存在`、
`409 schedule_unfeasible`（本次申请与既有课表、检修、名单联合无解）。

### 到场开跑

`POST /lessons/{lesson_id}/start`（请求体至少带 `request_id`，可为 `{}` 外加
框架要求的 `request_id` 字段）。服务端：

1. 校验课次存在、未取消、状态为 `planned`，且当前分钟落在 `[start,end)`；
   否则分别返回 `409 lesson_cancelled / lesson_not_open / lesson_expired`。
2. 对每个分区，从其候选名单中筛出**此刻实际空闲**
   （不存在 `exited=0` 的授予，含 active 与 pending_exit）且**当前不在检修中**
   的机器。
3. 枚举各分区的不重复组合，对每组把本课次固定为该选配，运行剩余日历求解：
   其他待开课次时刻保持公布值、机位可换；其他已开跑课次固定实际机位；
   检修约束照常。取第一组使“其余预约仍能按公布时间安排”的选配。
4. 复用既有运行创建逻辑发放运行与每分区 `process_token`：
   若该实验最近一次运行处于 `paused`，本次为 `mode=resume`，各分区
   `state_label` 取暂停恢复点；否则 `mode=start`，取实验 `initial_state`。
   运行行标记 `source='lesson'` 与 `lesson_id`。
5. 课次置 `running`，回写各分区 `actual_machine` 与 `grant_id`。

成功响应与手工开跑同构并附带课次详情：

```json
{
  "lesson_id": "lsn_...",
  "status": "running",
  "clock_minute": 10,
  "run_id": "run_cccccccccccccccc",
  "mode": "start",
  "predecessor": null,
  "grants": [
    {"grant_id": "gr_...", "partition": "A", "machine": "PC-01",
     "process_token": "9f...", "state_label": "init-A"},
    {"grant_id": "gr_...", "partition": "B", "machine": "PC-03",
     "process_token": "1a...", "state_label": "init-B"}
  ],
  "lesson": { "lesson_id": "lsn_...", "status": "running", "phase": "running", "...": "..." }
}
```

- 没有任何组合可行时返回 `409 no_machine_available`（消息提示可稍后重试），
  **课次与预约原样保留**；值班员推进时钟、进程确认退出或检修结束后可重试。
- 每个课次只能开跑一次：同一 `request_id` 重送走幂等表返回原 `201` 回执；
  换新 `request_id` 再请求返回 `200 already_started` 与同一 `run_id` / tokens。
- 开跑后所有既有进程接口（`/process/messages`、`/process/inbox`、
  `/process/apply`、`/process/checkpoints`、`/process/shutdown`、
  `/process/shutdown/ack`、暂停与接跑）凭 `X-Process-Token` 原样可用。
- 课时结束本身不改动任何授予：未确认退出的机器继续占用
  （`/machines` 仍为 `occupied` / `pending_exit`），不会自动交还。

### 检修登记的课表保护

`POST /maintenance` 在写入前把新窗口加入完整日历重解：若任何未取消课次
（含已开跑课次的固定机位）在新检修下无法兑现，返回
`409 maintenance_conflict` 且该窗口不写入。登记成功后，求解给出的新机位
见证会回写待开课次的 `planned_machine`。

### 取消与机位调换

- `POST /lessons/{id}/cancel`：仅 `planned` 可取消；`running` 返回
  `409 lesson_started`（实际分机已固定到课时结束）；重复取消返回
  `200 already_cancelled`。取消后该课次退出全部排程约束。
- `POST /lessons/{id}/plan`：体为全分区 `assignments`；机器必须在该分区
  候选名单内且同课次不重复；服务端把该课次按建议机位固定后重解整个剩余
  日历，无解返回 `409 plan_infeasible` 且不改库；对非 `planned` 课次返回
  `409 lesson_locked`。

### 原手工开跑的增强

既有 `POST /experiments/{id}/runs`（`assignments` 同前）现在额外保证：

- 所选机器若正处于覆盖当前分钟的检修窗口，`409 machine_under_maintenance`；
- 所选机器若已被某个仍在课时内的**已开跑课次**固定（即使其旧进程已提前
  确认退出），`409 machine_locked_by_lesson`；
- **临时余量保护**：把本次手工取走的机器从“当下剩余空闲池”中扣除后，
  所有“已进入课时但尚未开跑”的课次必须仍能从剩余空闲机器得到一套满足
  整个剩余课表（含未来课次日历、检修、已开跑固定机位）的安排；
  否则 `409 manual_start_blocks_lesson`，不创建运行。
- 未来才开课的课次不被强制使用“当前空闲机器”：它们仍按公布日历与原始
  名单安排，到场开跑时再按实际退机情况选配。

## curl 调用示例（课表全流程）

```bash
BASE=localhost:8000

# 0. 启动服务后，登记机器与实验（实验接口同原 README）
curl -s -X POST $BASE/machines -H 'Content-Type: application/json' \
  -d '{"request_id":"m1","name":"PC-01"}'   # PC-02..PC-04 同理
EXP=$(curl -s -X POST $BASE/experiments -H 'Content-Type: application/json' -d '{
  "request_id":"e1","name":"路网仿真实训",
  "partitions":[{"name":"A","initial_state":"init-A"},
                {"name":"B","initial_state":"init-B"}]}' \
  | python3 -c 'import sys,json;print(json.load(sys.stdin)["experiment_id"])')

# 1. 发布一个班两次顺序课次（候选时刻 + 各分区机器名单）
curl -s -X POST $BASE/schedules -H 'Content-Type: application/json' -d "{
  \"request_id\":\"pub1\",\"class_id\":\"CLASS-2026-01\",
  \"sessions\":[
    {\"experiment_id\":\"$EXP\",
     \"candidate_times\":[{\"start\":10,\"end\":50},{\"start\":120,\"end\":160}],
     \"machines\":{\"A\":[\"PC-01\",\"PC-02\"],\"B\":[\"PC-03\",\"PC-04\"]}},
    {\"experiment_id\":\"$EXP\",
     \"candidate_times\":[{\"start\":60,\"end\":100},{\"start\":170,\"end\":210}],
     \"machines\":{\"A\":[\"PC-01\",\"PC-02\"],\"B\":[\"PC-03\",\"PC-04\"]}}
  ]}"

# 2. 值班员把时钟推进到第一课次开始（分钟 10）
curl -s -X POST $BASE/clock/advance -H 'Content-Type: application/json' \
  -d '{"request_id":"clk1","minutes":10}'

# 3. 老师查询课表，取第一课次 lesson_id
curl -s $BASE/schedules
LID=$(curl -s $BASE/schedules | python3 -c '
  import sys,json; d=json.load(sys.stdin)
  print(d["schedules"][0]["lessons"][0]["lesson_id"])')

# 4. 到场开跑，取回每分区 process_token 与运行编号
curl -s -X POST $BASE/lessons/$LID/start -H 'Content-Type: application/json' \
  -d '{"request_id":"start1"}'

# 5. 老师查询状态 / 运行编号 / 机器
curl -s $BASE/lessons/$LID
curl -s "$BASE/lessons?class_id=CLASS-2026-01&status=running"

# 6. 检修登记（会冲掉已发布课表时返回 409，不写入）
curl -s -X POST $BASE/maintenance -H 'Content-Type: application/json' \
  -d '{"request_id":"mt1","machine":"PC-04","start":60,"end":90,"note":"保养"}'

# 7. 取消尚未开跑的课次（已开跑的会被拒绝）
curl -s -X POST $BASE/lessons/$LID/cancel -H 'Content-Type: application/json' \
  -d '{"request_id":"cancel1"}'
```

---

# 原有运行 / 暂停 / 接跑接口（保持不变）

所有写操作（POST）请求体必须带字符串字段 `request_id`。
进程接口需带请求头 `X-Process-Token: <授予时返回的 token>`。

### 老师接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/machines` | 登记机器 `{name}` |
| GET | `/machines` | 机器名单及状态：`idle` / `occupied` / `pending_exit` |
| POST | `/experiments` | 登记实验：`name`、`partitions:[{name, initial_state}]`、`channels:[{sender,receiver}]` |
| GET | `/experiments` / `/experiments/{id}` | 实验列表 / 详情（含分区、通道） |
| POST | `/experiments/{id}/runs` | 启动或接跑：`assignments:{分区名: 机器名}`；返回 mode=`start`/`resume`、各分区 token 与恢复状态；现附带课表余量保护 |
| GET | `/experiments/{id}/runs` / `.../runs/{rid}` | 运行列表 / 运行详情（含授予与退出情况、`source`、`lesson_id`） |
| POST | `/experiments/{id}/runs/{rid}/pause` | 申请暂停，返回各分区恢复点与全部消息处置 |
| GET | `/experiments/{id}/runs/{rid}/pause` | 查询暂停结果 |

### 进程接口（凭 token）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/process/shutdown` | 查询自己是否被要求停机 |
| POST | `/process/shutdown/ack` | 确认退出，归还自己原先占用的机器（幂等） |
| POST | `/process/messages` | 以所属分区身份在通道上登记发送 `{channel_id, content}`，返回唯一消息编号 |
| GET | `/process/inbox` | 领取待投递消息（按通道+发送顺序）；领取不等于应用 |
| POST | `/process/apply` | 确认应用 `{message_id}`；重复确认只算一次，乱序拒绝 |
| POST | `/process/checkpoints` | 为已有进度补登记检查点 `{progress_seq, state_label}` |

## 暂停算法说明

每个分区的进度是一条按受理顺序编号的事件序列（`send`/`apply` 混排），
检查点只能落在某个进度序号上（含 0）。暂停时：

1. 各分区先取自己最靠后的检查点作为候选切点；
2. 汇总所有切点内保留的应用与发送，若存在“应用被保留、同消息发送未保留”
   的违例，则把含违例应用的分区降到下一个不含该违例的检查点；
3. 重复直到无违例。每次收缩只降不升，终止时的组合合法，
   且任一其他合法组合在每个分区上都不会比它晚（切点沿检查点格点单调最优）；
4. 对暂停瞬间运行可见的每条消息分类：
   - `included`：应用已包含在恢复状态中，不再投递；
   - `redeliver`：发送保留而应用舍弃（含继承自上次暂停的待补投），接跑后补投；
   - `discarded`：发送舍弃，永远不再交给任何进程。

## 并发、办理顺序与重启

- 课表发布的“求解 + 落库”、课次开跑的“选配 + 建运行 + 回写课次”、
  检修登记的“重解 + 写入”都在同一个 `BEGIN IMMEDIATE` 写事务内完成；
  SQLite 单写者 + `busy_timeout` 保证交错请求对应某个完整办理顺序。
- 幂等表记录 `request_id` 的 method+path+body 指纹与原回执：成功请求重送
  返回原回执；失败请求不写幂等行，修正后可用同号或新号重试。
- 时钟、课表、课次、分区机位、检修、运行 / 授予 / 幂等全部落 SQLite
  （WAL + 外键），重启后 `python3 -I app/server.py --db <同一文件>`
  即可继续办理；课次上的 `run_id` 与 grant token 持久化，进程重启后仍可回报。

## 目录结构

```
traffic-sim-lab/
├── app/
│   ├── server.py          # HTTP 后端（标准库；建表、暂停算法、课表/时钟/检修/放行）
│   └── scheduling.py     # 课表 CSP 求解器（候选时刻 + 机器名单 + 检修 + 固定机位）
├── scripts/
│   └── demo_schedule.py  # 课表全流程可复跑演示（进程内真实 HTTP + 自检）
├── tests/
│   ├── __init__.py
│   ├── test_server.py       # 原有 12 个端到端用例
│   ├── test_scheduling.py   # 求解器 13 个单元用例
│   └── test_schedule.py     # 课表子系统 31 个端到端用例
└── README.md
```
