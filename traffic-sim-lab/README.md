# 多机交通仿真实验——暂停 / 接跑管理后端

职校实训机房多机交通仿真的机位与实验进度管理服务。工作进程与检查点文件均由
客户端用短字符串（`process_token`、`state_label`、消息 `content`）模拟，
服务端**不运行任何仿真程序**，只负责：

- 实验、分区、单向通道与共用机器名单的登记；
- 每次运行的整组机位原子授予（任一机器不可用则整体不开始）；
- 分区进度（已受理发送 + 已应用，按受理顺序统一编号）与检查点管理；
- 暂停时冻结进度，计算**逐分区尽可能靠后的合法检查点组合**，
  判定消息的保留 / 补投 / 舍弃；
- 旧进程停机确认与机器释放、换批机器接跑、再次暂停；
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

## 测试

```bash
cd traffic-sim-lab
python3 -I -m unittest discover -s tests -v
```

12 个端到端用例在进程内启动真实 HTTP 服务并走完整网络栈，覆盖：
暂停截断与消息舍弃、补投（含曾应用过的消息）、二次暂停区分重投与已入状态、
请求号幂等与改内容拒绝、并发抢机只有一个赢家、服务重启状态保持、
各类鉴权与参数校验。

## 核心规则与实现对应

| 需求 | 实现 |
| --- | --- |
| 一场同时只有一次运行推进 | `runs.status` 为 active 时拒绝再建运行；暂停后才可接跑 |
| 整组机位一起授予，任一不可用不开始 | 建运行在单事务内先校验全部分配机器均 `exited=0`，再统一插入授予 |
| 每分区一台不同空闲机器 | 校验分配集合与分区集合相等、机器名不重复、机器存在且未占用 |
| 进程凭授予身份回报所属分区 | 每分区授予生成唯一 `process_token`，请求头 `X-Process-Token` 鉴权 |
| 发送登记分配唯一消息编号 | `messages` 全库唯一 id；同通道 `channel_seq` 单调递增即发送顺序 |
| 按通道发送顺序确认应用；仅领取不算应用 | `/process/apply` 校验前序消息已应用或已含在恢复状态；`/process/inbox` 只写领取记录 |
| 重复确认只算一次 | 同运行+分区+消息的 apply 事件唯一，重复请求返回 `already_applied` 与原序号 |
| 进度按受理顺序组成、检查点补登记在已有进度上、同一进度只接受一个状态标识 | `progress_events` 每分区连续 seq；`checkpoints` 对 `(run,partition,seq)` 唯一，重复同标签幂等、异标签 409 |
| 启动/接跑状态即进度为零的检查点 | 建运行时写入 seq=0 的检查点（启动用 `initial_state`，接跑用暂停恢复标签） |
| 暂停冻结，后续回报不得改变结果 | 暂停置 `paused`；所有进程写接口对非 active 运行返回 409；快照落 `pause_results/pause_messages` |
| 应用保留 ⇒ 同消息发送保留；逐分区尽可能靠后 | 从各分区最靠后检查点出发迭代收缩，直到无“应用在、发送不在”的违例；该不动点在每个分区上都不劣于任何合法组合 |
| 保留发送未保留应用仍须投递（哪怕曾应用过） | 消息分类 `redeliver`，接跑时进入新运行 inbox，可被重新应用 |
| 舍弃的发送永不再交给进程 | 分类 `discarded`，不写入接跑运行的 `run_message_view`，inbox/顺序检查均不可见 |
| 旧进程查停机要求，确认退出才还原机位 | `/process/shutdown` + `/process/shutdown/ack`；机器状态 `pending_exit`→确认后 `idle` |
| 未确认机器继续占用，但可用其他空闲机接跑 | 占用判定只看 `exited=0`；接跑校验的是新机器空闲，不要求旧机器已释放 |
| 补投保留原编号与通道顺序，新发送接在其后 | 接跑继承消息视图；`channel_seq` 全通道全局递增，新消息编号自然续接 |
| 再次暂停区分重投与已入状态 | 接跑运行的继承视图带 `included/redeliver`，二次暂停按新检查点重新分类 |
| 迟到退出只处理原机位、迟到进度不污染接跑 | token 绑定具体 grant/run；退出只更新自己的 grant；旧 run 非 active，进度回报一律 409 |
| 重送成功操作取回原回执；复用请求号改内容拒绝 | 所有 POST 必须带 `request_id`；`idempotency` 记录 method+path+body 指纹，同号同体回放原响应，同号异体 409 |
| 并发与重启一致 | 单库单写事务（`BEGIN IMMEDIATE` + busy_timeout）、WAL、外键开启；无任何内存态业务数据 |

## 接口一览

所有写操作（POST）请求体必须带字符串字段 `request_id`。
进程接口需带请求头 `X-Process-Token: <授予时返回的 token>`。

### 老师接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/machines` | 登记机器 `{name}` |
| GET | `/machines` | 机器名单及状态：`idle` / `occupied` / `pending_exit` |
| POST | `/experiments` | 登记实验：`name`、`partitions:[{name, initial_state}]`、`channels:[{sender,receiver}]` |
| GET | `/experiments` / `/experiments/{id}` | 实验列表 / 详情（含分区、通道） |
| POST | `/experiments/{id}/runs` | 启动或接跑：`assignments:{分区名: 机器名}`；返回 mode=`start`/`resume`、各分区 token 与恢复状态 |
| GET | `/experiments/{id}/runs` / `.../runs/{rid}` | 运行列表 / 运行详情（含授予与退出情况） |
| POST | `/experiments/{id}/runs/{rid}/pause` | 申请暂停，返回各分区恢复点与全部消息处置 |
| GET | `/experiments/{id}/runs/{rid}/pause` | 查询暂停结果：各分区恢复到哪里、哪些消息补投 |

### 进程接口（凭 token）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/process/shutdown` | 查询自己是否被要求停机 |
| POST | `/process/shutdown/ack` | 确认退出，归还自己原先占用的机器（幂等） |
| POST | `/process/messages` | 以所属分区身份在通道上登记发送 `{channel_id, content}`，返回唯一消息编号 |
| GET | `/process/inbox` | 领取待投递消息（按通道+发送顺序）；领取不等于应用 |
| POST | `/process/apply` | 确认应用 `{message_id}`；重复确认只算一次，乱序拒绝 |
| POST | `/process/checkpoints` | 为已有进度补登记检查点 `{progress_seq, state_label}` |

## 本地调用示例（curl）

```bash
# 1. 登记机器与实验
curl -s -X POST localhost:8000/machines -H 'Content-Type: application/json' \
  -d '{"request_id":"m1","name":"PC-01"}'
curl -s -X POST localhost:8000/experiments -H 'Content-Type: application/json' -d '{
  "request_id":"e1", "name":"路网仿真实训",
  "partitions":[{"name":"A","initial_state":"initA"},
                {"name":"B","initial_state":"initB"}],
  "channels":[{"sender":"A","receiver":"B"}]}'

# 2. 启动运行（返回每个分区的 process_token）
curl -s -X POST localhost:8000/experiments/EXP_ID/runs \
  -H 'Content-Type: application/json' \
  -d '{"request_id":"r1","assignments":{"A":"PC-01","B":"PC-02"}}'

# 3. 进程 A 发送、进程 B 领取并应用
curl -s -X POST localhost:8000/process/messages \
  -H 'Content-Type: application/json' -H "X-Process-Token: $TOKEN_A" \
  -d '{"request_id":"s1","channel_id":"CHAN_ID","content":"限速40"}'
curl -s localhost:8000/process/inbox -H "X-Process-Token: $TOKEN_B"
curl -s -X POST localhost:8000/process/apply \
  -H 'Content-Type: application/json' -H "X-Process-Token: $TOKEN_B" \
  -d '{"request_id":"a1","message_id":"MSG_ID"}'

# 4. 暂停、查恢复点、旧进程确认退出
curl -s -X POST localhost:8000/experiments/EXP_ID/runs/RUN_ID/pause \
  -H 'Content-Type: application/json' -d '{"request_id":"p1"}'
curl -s localhost:8000/process/shutdown -H "X-Process-Token: $TOKEN_A"
curl -s -X POST localhost:8000/process/shutdown/ack \
  -H 'Content-Type: application/json' -H "X-Process-Token: $TOKEN_A" \
  -d '{"request_id":"x1"}'

# 5. 换一批空闲机器接跑（grants 中的 state_label 即各分区恢复状态）
curl -s -X POST localhost:8000/experiments/EXP_ID/runs \
  -H 'Content-Type: application/json' \
  -d '{"request_id":"r2","assignments":{"A":"PC-03","B":"PC-04"}}'
```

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

## 目录结构

```
traffic-sim-lab/
├── app/
│   └── server.py          # HTTP 后端（标准库实现，含建表与暂停算法）
├── tests/
│   ├── __init__.py
│   └── test_server.py     # 12 个端到端可复跑测试
└── README.md
```
