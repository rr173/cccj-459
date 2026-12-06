# 多机交通仿真实验——暂停 / 接跑 + 实训课表发布 / 到场放行 + 自习机时授权核销管理后端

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
- **步结算仿真模式（step mode）**：与排课时钟无关的零基逻辑步、每条单向
  通道的正整数最短通行步数、老师按步登记 / 替换 / 撤销分区指令（版本号 +
  完成后锁定）、进程凭原授予身份读取规范依据并带回依据提交新状态与出消息、
  暂定结果与暂定消息参与依据、依据变化导致的失效与级联重算、按
  `max(0, t-d)` 完成度公式自动正式完成、老师只看正式进度与实际指令、
  步模式暂停 / 换机器接跑 / 重启续报 / 请求号幂等 / 并发完整办理；
- **自习机时授权与核销**：按小组名单 + 机房时钟有效区间 + 总额登记拨款；
  自习开跑 / 接跑时对本次运行与全部在途自习运行做逐分钟全额覆盖校验（机时
  可分摊多笔拨款），通过机位检查且存在覆盖方案才放行；时钟推进时按实际发生
  分钟核销、到截止分钟自动暂停并保存接跑进度，提前暂停释放未用预留；
  调整拨款总额须保住全部承诺；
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
python3 -I -m unittest discover -s tests -v   # 111 个用例，全部走真实 HTTP 栈
python3 -I scripts/demo_schedule.py          # 课表全流程可复跑演示（自带校验）
python3 -I scripts/demo_step_mode.py         # 步结算模式全流程演示（自带校验）
python3 -I scripts/demo_quotas.py            # 自习机时授权 / 核销全流程演示（自带校验）
```

测试分四个文件：

| 文件 | 用例数 | 覆盖 |
| --- | --- | --- |
| `tests/test_server.py` | 12 | 原有暂停截断 / 补投 / 幂等 / 并发抢机 / 重启 / 鉴权 |
| `tests/test_scheduling.py` | 13 | 排程求解器纯算法：顺序、班级 / 实验冲突、机器互斥、检修、固定机位、回溯 |
| `tests/test_schedule.py` | 31 | 课表发布、时钟、检修保护、边界开跑、无机位重试、剩余课表保证、取消 / 调机、手工余量保护、并发开跑、重启重放 |
| `tests/test_step_mode.py` | 20 | 步模式启用校验、指令生命周期 / 唯一 / 锁定、依据指纹与提交校验、到达下界、按步计入、`max(0,t-d)` 自动正式化、指令 / 前一步 / 消息增减失效级联与重算、暂停快照 / 换机接跑 / 重启续报 / 请求号重放、旧接口隔离、课表凭据集成、并发 |
| `tests/test_quotas.py` | 35 | 拨款登记校验、覆盖不足 / 名单 / 区间边界（左闭右开）/ 多笔分摊、并行运行共享额度池、跨小组完整覆盖（最大流反例）、未用预留重排且已核销不可改挂、机位与检修条件复用、时钟逐分钟核销、截止自动暂停（含步模式）、跨多截止分钟一次推进、提前暂停释放余额、等待退机不计机时、调整总额保护、请求号重放、重启续核销、并发抢额度与并发推进 |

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

# 步结算仿真模式（step mode）

老师在仿真进行中临时封闭一段道路，要求受影响分区**从同一个逻辑时刻**起
执行新指令；各分区进程速度不同，快进程可以先交结果，但老师看到的正式
进度必须经得起后到消息与指令变更。本模式是在原 HTTP 服务上新增的一套
**按逻辑步结算**的子系统，仍然只用客户端短字符串（状态标识、消息内容）
模拟计算，服务端不运行仿真；原实验、机位、课表接口与原有运行 / 暂停 /
课表流程全部继续可用。

## 步号与时间模型

- 逻辑步是与机房排课时钟（`/clock` 分钟）完全无关的整数步号。
- **第 0 步是各分区的起始状态**：实验登记的 `initial_state`，视同已正式
  确立，不需要进程回报。
- 进程提交的第一个计算步是**第 1 步**，其依据引用“前一步（第 0 步）的
  起始状态”；第 `t` 步（`t>=1`）的依据引用第 `t-1` 步的结果状态及其身份。
- 启用模式时必须为实验的**每条单向通道**登记一个正整数最短通行步数 `d`
  （通道在实验登记时确定，启用后不可变）。
- 一条出消息在发送步 `s` 的提交中产生，指定到达步 `a`，服务端强制
  `a >= s + d`。消息**只在 `a` 这一步计入接收方依据**；发送先后不限制
  到达步先后。

## 结果状态机与结算规则

每个 `(实验, 分区, 步)` 只有一个当前结果槽，状态为：

- `tentative`（暂定）：提交依据与服务端当前规范依据的指纹一致，但正式
  条件尚未满足；暂定结果及其出消息同样可以作为后续步的依据。
- `formal`（正式完成）：在同一写事务内由服务端自动完成，无需老师发布、
  也不等待无关分区。条件全部满足：
  1. 带回的依据仍与当前规范依据一致（未失效）；
  2. 使用的紧前一步已正式完成（第 1 步的第 0 步起始状态恒为正式）；
  3. 该分区所有入通道都已确定本步不会再新增来件。
- `invalid`（失效）：依据指纹已变化。来源包括指令登记 / 替换（版本）/
  撤销、紧前一步结果被修订或失效、本步应收消息集合因加入或撤掉而变化；
  失效沿步序级联使受影响的后续暂定结果失效。进程必须重新读取依据并重算
  该步；迟到的旧依据提交一律 `409 basis_stale`，不能覆盖当前结果。

**来件确定公式**：通道最短通行步数为 `d` 时，接收方第 `t` 步的全部来件
只可能来自发送方第 `s <= max(0, t-d)` 步；因此发送方至少须正式完成到
第 `max(0, t-d)` 步，接收方第 `t` 步才能正式完成。例如 `d=2`：第 2 步
只要求发送方完成到第 0 步（起始状态），第 3 步要求发送方正式完成第 1 步，
第 4 步要求第 2 步，依此类推。

正式结果不可覆盖；一旦某条指令的任一目标分区正式完成其指定步，该指令
即被锁定：不能再登记会追溯影响该步的新指令，也不能替换内容或撤销。
一个分区在同一步最多受一条**有效**指令影响（撤销后允许重新登记）。

消息编号在首次提交时分配（`sm_...`），暂定转正式沿用原编号；结果被
修订或失效时其旧出消息置 `stale`，不再计入任何依据。

## 接口一览（步模式）

所有写操作仍是 POST 且必须带字符串 `request_id`（同号同体重放返回原
回执，同号异体 `409 request_id_conflict`）。进程接口继续用
`X-Process-Token`（原运行 / 课表开跑发放的授予身份；暂停接跑后使用新
运行的新 token）。

### 老师接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/experiments/{exp}/step-mode` | 启用步模式并登记每条通道的最短步数 |
| GET | `/experiments/{exp}/step-mode` | 模式状态与各通道 `min_steps`（未启用返回 `enabled:false`） |
| POST | `/experiments/{exp}/step-instructions` | 登记指令 `{step, targets:[分区名...], content}` |
| GET | `/experiments/{exp}/step-instructions?step=&partition=` | 指令列表（含 `version/status/locked/targets`） |
| POST | `/experiments/{exp}/step-instructions/{iid}/replace` | 替换内容 `{content}`，`version` 加一；锁定后 `409 instruction_locked` |
| POST | `/experiments/{exp}/step-instructions/{iid}/revoke` | 撤销指令；锁定后 `409 instruction_locked`；重复撤销幂等 |
| GET | `/experiments/{exp}/step-progress?partition=名` | 按分区查**已正式完成**的步、状态与实际使用指令；暂定 / 失效单列 |
| GET | `/experiments/{exp}/step-overview` | 模式 + 全部指令 + 进度一次取回（别名 `/experiments/{exp}/step`） |

指令操作另有全局别名 `POST /step-instructions/{iid}/replace|revoke`；
登记指令也接受别名路径 `POST /experiments/{exp}/step/instructions`。

启用请求体三种写法等价（必须恰好覆盖实验的全部通道）：

```json
{
  "request_id": "step-enable-1",
  "channels": [
    {"channel_id": "ch_aaa", "min_steps": 2},
    {"sender": "B", "receiver": "A", "min_steps": 1}
  ]
}
```

```json
{"request_id": "step-enable-1", "durations": {"ch_aaa": 2, "ch_bbb": 1}}
```

失败码：`400 bad_request / channel_durations_mismatch / arrive_before_minimum
/ basis_required`，`404 channel_not_found / partition_not_found /
instruction_not_found`，`409 step_mode_exists`（重复启用）、
`instruction_conflict`（同分区同步已有有效指令）、
`step_already_completed`（补登记追溯已完成步）、
`instruction_locked`（改 / 撤已被正式步锁定的指令）、
`instruction_revoked`。

### 进程接口（凭 `X-Process-Token`）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/process/step-basis?step=T` | 当前规范依据（紧前状态身份、本步入消息及编号、指令及版本、指纹）+ 本步当前结果状态 + 来件确定情况 |
| GET | `/process/step-results` | 本分区全部步结果槽及 `basis_matches_current` |
| POST | `/process/step-submit` | 提交某步结果：`{step, new_state_id, basis:<原样带回>, out_messages:[...]}` |

`GET /process/step-basis` 返回的 `basis` 即进程计算所依据的完整对象，
其中 `basis_fingerprint` 是服务端对规范依据的哈希；提交时必须把整个
`basis` 原样带回（服务端重算指纹比对）。提交体示例：

```json
{
  "request_id": "step-submit-a-4",
  "step": 4,
  "new_state_id": "A@4-封路绕行状态",
  "basis": { "step": 4, "predecessor": {"kind": "result", "step": 3,
      "state_id": "A@3", "identity": "sr_...", "revision": 1},
    "incoming_messages": [
      {"message_id": "sm_...", "channel_id": "ch_bbb", "channel_seq": 2,
       "sender": "B", "content": "B2 后到车流@步4",
       "send_step": 2, "arrive_step": 4}],
    "instruction": {"instruction_id": "ins_...", "step": 4,
      "version": 2, "content": "改走城北立交"},
    "basis_fingerprint": "sha256:..." },
  "out_messages": [
    {"channel_id": "ch_aaa", "arrive_step": 6, "content": "A4 绕行出消息"}
  ]
}
```

- `out_messages` 每条必须指定所属通道（只能是本分区作为发送方的通道）、
  `arrive_step`（`>= step + min_steps`）与字符串 `content`；可为空数组。
- 提交成功 `201`，回执含本槽最新 `status`、本步现行消息（编号）以及
  本次事务内连带发生的 `settlement.invalidated` / `formalized` 清单。
- 常见拒绝：`400 basis_required / arrive_before_minimum`、
  `403 forbidden`（冒用其他分区通道）、`409 basis_stale`（依据过期）、
  `predecessor_missing`（紧前步尚无结果）、
  `predecessor_invalidated`（紧前步已失效，需先重算）、
  `step_already_formal`（正式步不可覆盖）、`run_not_active`
  （运行已暂停 / 旧凭据）。

### 暂停、换机器接跑与重启

步模式**复用**既有运行与暂停接口，服务端按实验是否启用步模式自动分流：

- `POST /experiments/{exp}/runs/{rid}/pause`：步模式下保存
  - 每分区正式前沿步、状态标识与结果编号；
  - 全部指令（含版本、目标、锁定状态）；
  - **已正式发送且接收方到达步尚未正式完成**的消息（原编号）；
  - 并写兼容的 `pause_results`（恢复状态 = 正式前沿状态）。
  暂定 / 失效结果不进正式快照，留待接跑后重算；暂停前先结算到稳定态。
- `GET /experiments/{exp}/runs/{rid}/pause` 返回同一份步模式快照。
- 旧进程 `POST /process/shutdown/ack` 确认退出、释放机器后，用原
  `POST /experiments/{exp}/runs`（`assignments` 可换机器）接跑：
  返回 `mode=resume` 与每分区新 `process_token`，授予的 `state_label`
  为暂停时正式状态。逻辑步号、各步结果、指令与待处理消息全部保存在
  实验级表中，接跑后原样延续、消息编号不变；**旧 token 所在运行已
  paused，不能再改动计算**。
- 所有步模式数据（含幂等表）都在同一个 SQLite 库；`python3 -I
  app/server.py --db <同一文件>` 重开后即可继续报步，写请求仍走请求号
  规则。
- 步模式启用后，该实验运行的旧逐条接口
  `/process/messages`、`/process/inbox`、`/process/apply`、
  `/process/checkpoints` 一律 `409 step_mode_active`，不能绕过步结算；
  `/process/shutdown` 与退出确认链路保持可用。课表开跑
  （`/lessons/{id}/start`）发放的凭据同样直接用于步接口。

## 并发与查询一致性

启用、指令写入、步提交、暂停都在 HTTP 写事务（`BEGIN IMMEDIATE`）内
完成“校验 + 写入 + 失效 / 正式化收敛 + 幂等回执”，SQLite 单写者 +
`busy_timeout` 把交错请求排成某个完整办理顺序；只读的依据 / 进度查询在
同一读快照内取多张表。并发改指令、收步、暂停时，每次查询都反映一次
完整办理后的状态（`tests/test_step_mode.py` 末尾有 8 线程抢登记、
6 线程抢同一步正式化、暂停与提交竞速的并发用例）。

## curl 调用示例（步模式全流程）

```bash
BASE=localhost:8000

# 0. 启动服务（见 README 顶部运行命令）；登记机器与实验（两条单向通道）
curl -s -X POST $BASE/machines -H 'Content-Type: application/json' \
  -d '{"request_id":"m1","name":"PC-01"}'
curl -s -X POST $BASE/machines -H 'Content-Type: application/json' \
  -d '{"request_id":"m2","name":"PC-02"}'
EXP=$(curl -s -X POST $BASE/experiments -H 'Content-Type: application/json' -d '{
  "request_id":"e1","name":"临时封路仿真",
  "partitions":[{"name":"A","initial_state":"init-A"},
                {"name":"B","initial_state":"init-B"}],
  "channels":[{"sender":"A","receiver":"B"},
              {"sender":"B","receiver":"A"}]}')
EID=$(echo "$EXP" | python3 -c 'import sys,json;print(json.load(sys.stdin)["experiment_id"])')
CAB=$(echo "$EXP" | python3 -c 'import sys,json;print([c["channel_id"] for c in json.load(sys.stdin)["channels"] if c["sender"]=="A"][0])')
CBA=$(echo "$EXP" | python3 -c 'import sys,json;print([c["channel_id"] for c in json.load(sys.stdin)["channels"] if c["sender"]=="B"][0])')

# 1. 开跑，取两个分区的进程凭据
RUN=$(curl -s -X POST $BASE/experiments/$EID/runs -H 'Content-Type: application/json' \
  -d '{"request_id":"r1","assignments":{"A":"PC-01","B":"PC-02"}}')
TA=$(echo "$RUN" | python3 -c 'import sys,json;print([g["process_token"] for g in json.load(sys.stdin)["grants"] if g["partition"]=="A"][0])')
TB=$(echo "$RUN" | python3 -c 'import sys,json;print([g["process_token"] for g in json.load(sys.stdin)["grants"] if g["partition"]=="B"][0])')

# 2. 启用步模式：两条通道最短通行步数均为 2
curl -s -X POST $BASE/experiments/$EID/step-mode -H 'Content-Type: application/json' \
  -d "{\"request_id\":\"sm1\",\"channels\":[{\"channel_id\":\"$CAB\",\"min_steps\":2},{\"channel_id\":\"$CBA\",\"min_steps\":2}]}"

# 3. 老师为第 4 步登记封路指令（目标 A），随后可替换内容（版本变 v2）
curl -s -X POST $BASE/experiments/$EID/step-instructions -H 'Content-Type: application/json' \
  -d '{"request_id":"ins1","step":4,"targets":["A"],"content":"第4步起封闭中山路"}'
IID=$(curl -s "$BASE/experiments/$EID/step-instructions?step=4" \
  | python3 -c 'import sys,json;print(json.load(sys.stdin)["instructions"][0]["instruction_id"])')
curl -s -X POST $BASE/experiments/$EID/step-instructions/$IID/replace \
  -H 'Content-Type: application/json' \
  -d '{"request_id":"ins2","content":"改走城北立交（v2）"}'

# 4. 进程读取当前依据（把返回的 basis 原样作为提交依据；下面用 python 串起
#    “读依据 -> 组装提交 -> 提交”，真实客户端同样是先 GET 再计算再 POST）
python3 - "$BASE" "$TA" "$CAB" <<'PY'
import json, sys, urllib.error, urllib.request
base, token, ch_ab = sys.argv[1], sys.argv[2], sys.argv[3]

def get(path):
    req = urllib.request.Request(base + path, headers={"X-Process-Token": token})
    return json.load(urllib.request.urlopen(req))

def post(path, body):
    data = json.dumps(body).encode()
    req = urllib.request.Request(base + path, data=data, method="POST",
        headers={"Content-Type": "application/json", "X-Process-Token": token})
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        return e.code, json.load(e)

b = get("/process/step-basis?step=1")["basis"]
print(post("/process/step-submit", {
    "request_id": "a-step1", "step": 1, "new_state_id": "A@1",
    "basis": b,
    "out_messages": [{"channel_id": ch_ab, "arrive_step": 3, "content": "A1@3"}]}))
PY

# 5. 老师查正式进度（暂定 / 失效不计入）与指令锁定状态
curl -s "$BASE/experiments/$EID/step-progress" | python3 -m json.tool
curl -s "$BASE/experiments/$EID/step-instructions" | python3 -m json.tool

# 6. 暂停 -> 旧进程退出 -> 换机器接跑（复用原暂停 / 开跑接口）
RID=$(echo "$RUN" | python3 -c 'import sys,json;print(json.load(sys.stdin)["run_id"])')
curl -s -X POST $BASE/experiments/$EID/runs/$RID/pause -H 'Content-Type: application/json' \
  -d '{"request_id":"pause1"}' | python3 -m json.tool
curl -s -X POST $BASE/process/shutdown/ack -H "X-Process-Token: $TA" \
  -H 'Content-Type: application/json' -d '{"request_id":"ackA"}'
curl -s -X POST $BASE/process/shutdown/ack -H "X-Process-Token: $TB" \
  -H 'Content-Type: application/json' -d '{"request_id":"ackB"}'
curl -s -X POST $BASE/experiments/$EID/runs -H 'Content-Type: application/json' \
  -d '{"request_id":"resume1","assignments":{"A":"PC-01","B":"PC-02"}}'
```

完整的、带逐句校验的可复跑本地示例：

```bash
python3 -I scripts/demo_step_mode.py
```

---

# 自习机时授权与核销子系统

值班员把机房课外自习的机时分笔拨给实训小组，用这些额度放行交通仿真，并在
事后核对每次运行实际用了哪笔机时。本子系统在原服务上新增拨款、授权与核销
能力；**普通课表与原有不计费的手工开跑仍走原流程，完全不受影响**。

## 额度与计费模型

- **拨款**（quota allocation）：可使用的**小组名单**、按机房时钟计算的有效
  区间 `[start_minute, end_minute)`（左闭右开）与**非负整数机时总额**。
  一笔拨款可服务多个小组；一笔运行的机时可以分摊给多笔拨款。
- **计费单位**：按机房时钟每运行一分钟，**每台已授予的机器用掉 1 个单位**
  （N 台机器运行 M 分钟即 N×M 机器分钟）。
- 自习运行登记**小组、起始分钟与截止分钟（最晚运行到的机房分钟）**；截止
  分钟必须晚于当前分钟。
- 已核销的用量只增不改：**已用额度不能撤回，也不能事后改从另一笔扣**。
- 尚未用到的预留允许在合法来源之间重新安排：每次授权 / 调整都从“已核销
  用量 + 全部剩余需求”整体重新求解，并用新方案**整体替换未用预留**
  （`quota_usage` 已核销行不动）；多种合法扣法任选一种。求解是带容量的
  二分运输问题（左侧“运行×分钟”需求格、右侧拨款、拨款剩余总额为容量），
  用 Dinic 最大流**完整判定**可行性并给出整数分笔方案，边按“最早到期
  拨款优先”的顺序插入，输出确定可复跑。

## 放行规则（开跑 / 接跑）

`POST /experiments/{exp}/study-runs` 在**同一个写事务**内依次完成：

1. 机位按**原手工开跑的条件**放行：机器已登记、未被未退出授予占用
   （含等待退机的 `pending_exit`）、当前不在检修中，并通过手工开跑的
   课表余量保护；任一机器不可用则整体不开始、不写任何额度记录。
2. 对“本次运行 + 所有尚在自习的运行”做逐分钟全额覆盖校验：从当前分钟到
   本次截止分钟，每分钟每台机器 1 单位，且某分钟只能由**名单含该小组、
   区间覆盖该分钟**的拨款承担，各拨款累计承担不超过其总额。
3. 存在覆盖方案才发放现有运行与进程凭据（复用 runs/grants，
   `source='study'`），并把方案落为**预留** `quota_reservations`；无解返回
   `409 quota_insufficient_coverage`，机位与额度原样保留，可稍后重试。

## 时钟推进：核销与自动暂停

`POST /clock/advance` 推进后在同一事务内：

- 把每个在途自习运行在跨越区间内**实际发生**的分钟按预留写入
  `quota_usage`（核销），并删除对应预留；
- **登记后仍须为已经获准、尚未用到的机时留足额度**（预留与已用合计不超过
  各笔总额，由授权与调整时的可行性校验保证）；
- 到达截止分钟即按既有规则**自动暂停**对应运行（普通模式的检查点组合或
  步模式快照，均保存接跑所需进度）；即使时钟一次越过多个截止分钟，
  **各运行也只用到自己的截止分钟**；
- 提前手动暂停时从暂停分钟起停止用量，删除其后预留，**余下额度可用于
  其他运行**；
- 旧进程停机确认前仍占原机位（`pending_exit`），**等待退机不计机时**，
  原凭据也不能再推进仿真（写接口返回 `409 run_not_active`）。

## 拨款调整的承诺保护

`POST /quota-allocations/{id}/adjust` 修改总额前先做可行性校验：

- 新总额低于该拨款**已核销用量** -> `409 quota_total_below_used`；
- 新总额使任何在途自习运行的剩余预留无法继续兑现 ->
  `409 quota_adjust_conflict`；
- 任一校验失败都不写入；成功才更新总额。

## 接口一览（自习机时部分）

写操作（POST）仍必须带字符串 `request_id`：同号同体重送返回原回执（不重复
扣款、不重复发放机位），同号异体 `409 request_id_conflict`。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/quota-allocations` | 登记拨款 `{groups:[小组...], start, end, total_minutes, name?, note?}`（`groups` 也可传单个 `group_id`；`start/end` 接受 `start_minute/end_minute` 别名） |
| GET | `/quota-allocations`（别名 `/quotas`） | 全部拨款的总额 / 已用 / 预留 / 可用，可加 `?group_id=` 过滤 |
| GET | `/quota-allocations/{id}` | 单笔拨款详情：总额、已用量、预留量及按运行的分笔扣款 / 预留 |
| POST | `/quota-allocations/{id}/adjust`（或 `/quota-allocations/{id}`） | 调整总额 `{total_minutes}`，带全部承诺的可行性保护 |
| POST | `/experiments/{exp}/study-runs`（别名 `.../study/start`） | 自习开跑 / 接跑 `{group_id, deadline_minute, assignments:{分区:机器}}` |
| GET | `/study-runs`（别名 `/study_runs`） | 全部自习运行，可加 `?group_id=&status=active|paused|closed` |
| GET | `/study-runs/{run_id}` | 单个自习运行：授权区间、实际用量、分笔扣款、剩余预留方案、授予机位 |
| GET | `/experiments/{exp}/runs/{rid}` | 原运行详情对自习运行额外附 `quota` 小节 |
| POST | `/clock/advance` | 原时钟接口，回执新增 `settlement`（核销明细 `settled` 与自动暂停 `auto_paused`） |
| POST | `/experiments/{exp}/runs/{rid}/pause` | 原暂停接口，对自习运行回执附 `study_billing`（计费终点与用量小结） |

### 登记与开跑请求 / 响应示例

```jsonc
// POST /quota-allocations
{
  "request_id": "qa-1",
  "name": "实训处晚自习机时",
  "groups": ["G1", "G2"],
  "start": 0,
  "end": 100,
  "total_minutes": 40
}
// 201 -> allocation: { allocation_id, groups, interval:[0,100],
//   total_minutes:40, used_minutes:0, reserved_minutes:0, available_minutes:40 }
```

```jsonc
// POST /experiments/exp_xxx/study-runs（2 台机器、截止分钟 10，需 20 单位）
{
  "request_id": "study-1",
  "group_id": "G1",
  "deadline_minute": 10,
  "assignments": {"A": "PC-01", "B": "PC-02"}
}
// 201 -> { run_id, mode:"start"|"resume", grants:[...], group_id,
//   clock_minute, authorization_interval:[0,10], deadline_minute,
//   coverage_plan:[ {allocation_id, units, minute_ranges:[[起,止)...]} ] }
```

- `coverage_plan` / 查询结果中的 `minute_ranges` 是连续分钟压缩后的
  `[起, 止)` 区间列表；`deductions` 是**已实际核销**的分笔扣款，
  `remaining_plan` 是尚未发生的预留方案。
- 失败码：`400 bad_request`（区间 / 总额 / 名单 / 请求体不合法）、
  `404 quota_not_found / study_run_not_found`、
  `409 deadline_in_past / quota_insufficient_coverage /
  quota_total_below_used / quota_adjust_conflict`，以及原机位相关的
  `machine_unavailable / machine_under_maintenance / machine_reused` 等。
- 同小组的并行自习运行落在**不同实验**上（同一实验仍保持“至多一个 active
  运行”的既有约束）；额度池按小组在全部实验间共享。

## 并发、重启与数据落地

授权、核销、暂停、拨款调整都在 HTTP 写事务（`BEGIN IMMEDIATE`）内完成
“校验 + 写入 + 幂等回执”，SQLite 单写者 + `busy_timeout` 把并发请求排成
某个完整办理顺序：并发开跑按串行顺序占用额度（超额者 `409`），并发推进
时钟各自推进且每笔机时只核销一次。拨款、预留、核销、自习运行与幂等表全部
落 SQLite（WAL + 外键），重启后时钟、已用量与剩余预留完整恢复并可继续
核销。旧版数据库启动时自动迁移（含 `runs` 表来源取值扩展到 `study`）。

完整的、带逐句校验的可复跑本地示例：

```bash
python3 -I scripts/demo_quotas.py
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
│   ├── server.py          # HTTP 后端（标准库；建表、暂停算法、课表/时钟/检修/放行、步模式与机时路由）
│   ├── scheduling.py      # 课表 CSP 求解器（候选时刻 + 机器名单 + 检修 + 固定机位）
│   ├── stepmode.py        # 步结算模式：步依据指纹、指令版本、失效级联、自动正式化、暂停快照
│   └── quotas.py          # 自习机时：拨款 / 覆盖方案贪心 / 预留与核销 / 截止自动暂停 / 调整保护
├── scripts/
│   ├── demo_schedule.py     # 课表全流程可复跑演示（进程内真实 HTTP + 自检）
│   ├── demo_step_mode.py    # 步结算模式全流程可复跑演示（封路指令 / 失效重算 / 暂停接跑）
│   └── demo_quotas.py       # 自习机时授权 / 核销全流程可复跑演示（分摊 / 核销 / 自动暂停 / 幂等）
├── tests/
│   ├── __init__.py
│   ├── test_server.py       # 原有 12 个端到端用例
│   ├── test_scheduling.py   # 求解器 13 个单元用例
│   ├── test_schedule.py     # 课表子系统 31 个端到端用例
│   ├── test_step_mode.py    # 步结算模式 20 个端到端用例
│   └── test_quotas.py       # 自习机时授权 / 核销 28 个端到端用例
└── README.md
```
