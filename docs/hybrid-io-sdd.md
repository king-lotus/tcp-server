# SDD-IO-01｜混合数据面与异步连接状态机

**状态：Draft 0.1，待评审；无实现、无通过声明。** 基线 `3024667`。结论：先把现有 epoll 行为变成可重放契约，后引入单次操作；按实例回滚，不在活连接上换后端。内核版本、依赖、选型及容量推导见 [技术调研](hybrid-io-research.md)。

本文的 SDD 指 Spec-Driven Development。**必须**是候选硬约束；**建议**是可替换设计或待批准阈值。E=原 epoll，F=脚本化完成源，T=同步 RX+异步 TX 试验，H=epoll 冷就绪+单次异步 RX/TX。T 只是分阶段验证，不作为第四种长期配置。

## 1. Spec｜要保持什么

**目标**：不改线协议、业务回调和每连接 owner，将“决定做什么”与“结果何时到达”分开；在 100k–1M 空闲连接加有限热流时验证尾延迟、单位系统调用和内存；未知环境能用 E 部署。

**非目标**：不改 C++17，不引入协程框架，不承诺 TCP 对端已收到，不保证内核接收队列全被应答；不同时重写 accept、deadline、分配器或公共 API；不做全 ring、SQPOLL、multishot、固定注册、provided ring、零拷贝或活 fd 迁移。

**约束**：默认单头文件、无新链接依赖；增强构建可显式引入 liburing。保留 `TCP_SERVER_IO_BACKEND`、`TCP_SERVER_SYSCALL_POLICY`、现有故障开关和生成检查。新增能力在所有翻译单元配置一致；不改变只用旧 policy 的编译要求。所有新增配置名、统计名、文件名均为提议。

### 1.1 可观察契约

| ID | 前提 / 刺激 | 必须观察到的行为 | 验证 |
|---|---|---|---|
| S01 | 默认构建、强制 E 或策略未知 | 默认不探测，原构建不链接 liburing。获准的 auto 在服务前全体成功才用 H；失败可诊断回退。严格模式失败不接客 | V01、V09 |
| S02 | 多连接、跨线程 `send_to`、处理器重入 | 仅 owner 修改连接机、ring、缓冲游标；跨线程仍走既有预留和队列。每连接完整帧按原顺序派发，无重复、无跨连接串包；返回 ok 不是送达保证 | V02、V03 |
| S03 | 拆帧、黏帧、跨环尾、读暂停、PING | 只解析已提交字节；高水位在帧边界暂停，不发新普通读；低水位或 sweep 恢复先处理 rbuf。保留关闭服务轮例外及 PONG 预留失败规则 | V03、V04 |
| S04 | 产生应答、部分写、发送阻塞 | 同一服务窗口内能发则推进首次发送，不因等待下一次可写事件而无故推迟。无额度时排有界续作。仅按正完成字节减 pending；帧末字节被内核接受才计帧；不得按入队、提交或 ACK 计 | V03、V05、V10 |
| S05 | `close_connection` / `stop_gracefully`、对端 FIN、重复 close | 主动关闭只取一次输入预算，服务已有完整帧，保留原回复入队机会和 peer 轮；正常 FIN 不越过应排空的输出。对端 EOF 只消费一次；不把 HUP+可读直接判 abort | V04–V06 |
| S06 | idle、半帧超时、linger、`stop()`、worker 故障 | 保留 idle 走 graceful、半帧超时与 linger 到期走 abort 的优先级。stop 立即停止业务，不做优雅等待；内部回收仍必须安全。单 worker 可隔离、最后一个失败按原逻辑停服 | V06–V08 |
| S07 | 在途操作、取消、fd 重用、关停重启 | 无过早覆盖、detach、归池或重复记账。关闭回调不在 handler 栈内；正常恰一次，沿用原回调分配失败的可计数例外；迟到完成不复活连接 | V02、V05、V07、V08 |
| S08 | 持续热流、冷热混合、批量断连 | 空闲且无任务的连接不持有数据操作；每环有界，队列、关闭与 sweep 不饥饿。通过 §5 数值门槛才允许扩大灰度 | V08、V10、V11 |

**基准语义边界**：[`on_request` 与 `on_input_drained`](../tools/conn_fsm_spec.h) 按首次可见 rbuf 取预算，不按 socket 中尚未读出的总量。回复队列有界，过载或断连允许按既有规则拒绝/丢弃；关闭和外部新提交存在竞态。不得加强为所有 `ok` 都交付，也不得削弱为只要 wbuf 暂空就发 FIN。对任意时序的等价是**同一因果约束下允许的结果集**，不是所有系统调用、时间戳或跨连接回调先后完全相同。

### 1.2 不变量（每次纯转移后检查，静止时再对账）

| ID | 断言 |
|---|---|
| I1 唯一性 | 每连接每方向最多一个非空数据槽，含已预留、待提交、在途和取消中；RX/TX 可并行。相同方向不能同时由同步调用和异步请求推进 |
| I2 身份 | `user_data` 指向唯一操作代号，而非裸 fd 或裸连接指针。匹配 ring 实例、槽代次、完整 conn_id、方向和序列才可推进；取消请求另有代号；代号重用前排除所有旧引用 |
| I3 内存 | RX 预留区不属于可读区；TX 租约前缀仍在可读区。所有区间在容量内且不被覆盖；`0 < offered`，成功量不超过 offered。内核仍可能访问时，槽、描述符参数、连接、owner、池和预算均存活 |
| I4 计账 | 活连接稳定点：`0 ≤ tx_leased ≤ wbuf.readable ≤ pending_bytes ≤ effective_max_pending ≤ wbuf_capacity`。在途 TX 是 wbuf 子集，不能加第二次。每一字节最终只归入发送、丢弃或仍待处理之一 |
| I5 协议 | EOF 后不再申请 RX；普通 pause 后不重挂，既有 RX 最多再提交一段可见数据而不越过暂停派发。`fin_sent ⇒ wbuf 空且无 TX 租约且不可再送`。shutdown 仅成功一次；closed 不再运行用户数据动作 |
| I6 终结 | 记账区分本地撤回、已发布、目标终结、取消终结。单次已接受请求恰好结算一次；取消 CQE 不是目标终结。只有无未决指令、无内核访问、无回调借用时才可重用存储 |
| I7 有界推进 | 每个停滞点有明确唤醒者：等待 LT、CQ、队列、额度释放或 deadline 之一；可运行积压不得阻塞睡眠；无限负载下设各类预算，禁止在单连接内无限重试 |
| I8 关闭预算 | 首次测量后预算非负、单调不增；重复 close、短读、取消、恢复均不得重测。`in_round` 只包围同步执行的服务片段，不能跨 wait/CQE 悬挂 |

I4 的**内部账**与公共统计分开：基线 `cleanup()` 会清掉未执行的 send task，不全记入 `bytes_dropped`；测试维护 `shutdown_unrun` 影子项及预留回滚项，不能拿公共计数拼出伪守恒式。正常路径以成功获准且进入 wbuf 的字节为核对域：`累计入 wbuf = 累计成功发送 + 从 wbuf 显式丢弃 + 当前 wbuf.readable`。不要把尚在队列的预留算作 wbuf。

## 2. Design｜最小可验证设计

### 2.1 三层职责与接缝

1. **协议机**：保留 `conn_machine` 与 [五轴 oracle](../tools/conn_fsm_spec.h)。`phase` 仍是 `open/draining/closing/fin_sent/closed`，read 为 active/paused/eof；不要给每个 CQE 新增一整个连接 phase。`write_armed` 表示协议写意图，不是内核已注册或仍在发送。保留 E 的 `interest()` 语义。
2. **纯操作机**：分别描述 RX、TX 的提交与终结，另有控制请求账。输入为 intent、预留结果、发布状态、目标/取消结果、deadline 与 retire；输出为 `reserve/submit/rearm/commit/consume/cancel/finalize` 等动作。指针、时钟、系统调用和内存分配留在执行器。仅将 `tx_busy`、`rx_barrier`、`retiring` 等必要谓词投影到组合守卫；守卫拒绝发 FIN 时必须保留待决意图，并指定重判事件。
3. **执行器**：保留 readiness/wake policy，新增窄的完成接口（准备、批提交、收割、请求取消、能力与排空）。E 的同步结果直接进入共享结果处理函数，无须真的建 SQ/CQ 或分配记录。F 通过同一接口按脚本驱动；H 由 owner 独占 ring。协议意图经 `实际 LT 兴趣 = 协议意图 ∩ 当前可由就绪推进的方向` 投影；读写 mask 与是否有待决 op 分开断言。

**生成策略**：建议 `tools/io_op_spec.h` 作可执行参考，生产转移由独立表或小型可审计函数表达；若生成，扩展现有 `--check` 同步校验头文件区、测试向量和图表。`tools/conn_fsm_model.h` 保留协议穷举；额外遍历可达的组合边界，不把 `conn_id`、字节数或时间戳变成状态枚举。任何修改协议守卫的 PR 先改 oracle 和预期反例，禁止手改 [生成文档](conn-fsm.md)。

### 2.2 操作记录与最小转移表

操作表按 reactor 有界预分配，冷连接只留必要槽索引。建议 `user_data` 编码操作表索引及 generation；表项另存 ring epoch、完整 conn_id、方向、序号、owner 强保活关系、连接引用、fd 快照、借用区、offered、读写预算、提交与取消状态。不要把已有 64 位 conn_id 截短后拼标志。generation 将回卷时停用该槽，排空后重建 epoch；不凭概率复用。

| 事件与前置 | 后继 / 动作 | 禁止事项 |
|---|---|---|
| `Idle` + 合法 intent、有额度 | `Prepared`：先拿稳定记录和租约，再准备请求 | 不 commit/consume，不改成功计数 |
| 额度或 SQ 不足 | 未预留者去重排队；有本地预留者保持独占或在未发布前撤回。先回收/提交已有批次 | 不丢工作，不对同一段同步兜底 |
| SQ 尾已发布，消费尚未证实 | `Published`：记录发布次序；按 SQ head 与提交结果核对已消费前缀，剩余仍属原批次 | 短提交或 `enter` 被打断不代表整批失败；不复制重发、不释放 fd |
| 已接受 / 直接观察到该操作 CQE | `InFlight` 或直接按目标结果结算，允许立即完成。取消只指向已进入内核的请求 | 已发布未消费也不能当本地任务随意删除 |
| `RX res>0` | 验证租约，提交 n，更新接收进展，解已有完整帧；短读回到 LT，满读按预算续作 | 在暂停时不派发；不越界；不能把短读当 FIN |
| `RX res=0` 且非零请求 | 记录一次 EOF、撤读；先处理已有应服务完整帧，再判 peer close | 不再发读，不以 HUP 代替有序 EOF |
| `TX res>0` | 先沿 `send_frame_remain` 按帧末结算，再 `consume(n)`、减 pending、记发送进展、判低水位；短写仅对余量重发 | 不重复前缀，不提前释放整帧。若已 abort，结算正结果后只丢余量 |
| 非空 `TX res=0`；`-EPIPE`；其他致命错误 | 零写按原 error；EPIPE 记 `epipe_writes` 和 dead；按方向转 error/abort，保留原原因类别 | 不无限重试；不把错误伪装成优雅 FIN |
| `-EAGAIN/-EWOULDBLOCK` | 本次终结、释放该次独占但不动字节；恢复对应 LT、确认注册成功。关闭读轮按无本次新增数据处理 | 不忙重投；无恢复来源时不得悬挂 |
| `-EINTR` | 仍允许时在预算内重新申请新 token；取消/退役中先按终结处理 | 不将 CQE 负值误读为线程 `errno` |
| abort 或取消意图 | 未发布可撤回；已发布先判消费，必要时继续推进；已接受则 `CancelPending`，另发按原 token 的取消 | 不依靠 `close(fd)` 取消；不按 fd 批量误伤 |
| 取消 CQE：`0/-ENOENT/-EALREADY` | 仅结清控制账，分别表示命中、未找到、已在完成；若目标未终结则继续等。其他失败记录并升级 | 不合成目标结果；不假定两 CQE 顺序 |
| 目标 `-ECANCELED` 或取消竞态中的正常结果 | 有取消意图则不重试已退役业务；正常正数仍按真实字节清算。意外取消作为故障上报，禁止静默吞掉 | 不能看到取消标志就丢正完成 |
| 已退役 token / 未知或重复 token | 有旧账先按旧账清算且不回调新连接；无匹配记录则拒绝修改、记异常、隔离核查 | 不解引用失效对象，不静默释放不明租约 |

依据：[TCP 同方向在途限制](https://man7.org/linux/man-pages/man7/io_uring.7.html) · [submit 返回语义](https://man7.org/linux/man-pages/man3/io_uring_submit.3.html) · [取消顺序](https://man7.org/linux/man-pages/man7/io_uring_cancelation.7.html) · [按 user_data 取消](https://man7.org/linux/man-pages/man3/io_uring_prep_cancel.3.html)。单次数据请求不使用跳过成功 CQE 的选项。控制操作有独立记录；目标先到时可解目标租约，但旧 token 在关联取消结清前不得重新分配。

### 2.3 关闭、超时和回收的线性化点

**C1 主动关闭。** 以 owner 开始处理首次 close 意图时的已提交 rbuf 为预算快照。先收已进入处理顺序的 CQE；已发但未收的 RX 不在快照里。冻结普通 RX 调度，将这一个既有请求并入有界关闭读轮；若没有，允许按旧路径做本轮非阻塞读，不能为等未来输入而无限挂起。对每轮持久化 `queued_before/read_this_round/served/remaining_budget`。挂起时退出 `in_round`，恢复时重新建立局部服务上下文，等待期间不得让其他续作抢走该连接输入或重置预算。

- 每轮完成后沿用 `dealt = queued_before + 本轮实际提交到 rbuf 的字节 − queued_after`，仅在 `served>0` 时扣减并饱和于 0。新到字节可在本轮服务，但不产生新额度。无进展的半帧不能续命。读满或帧预算耗尽交回公平调度；重复 close 合并。
- 必须保留 `defer_drain_input / defer_park / defer_peer_closed` 的所有权和入队失败分支。关闭读轮不得跨挂起维持背压豁免。新增风险：`close_linger_ms` 是 park 起算，不能约束 park 前卡住的 RX。建议设独立的操作进展上限，超时走取消和带原因的 abort；具体值与公开时间语义待批准，未确定不得上线。

**C2 本地 FIN。** `phase=closing ∧ 该等的 FIFO 轮已结清 ∧ 无待结算的关闭读轮 ∧ wbuf.empty ∧ TX 槽空 ∧ fd 有效` 才允许 `shutdown(SHUT_WR)`；EINTR 重试，成功才进 `fin_sent`，其他错误 abort。不要等所有可能并发的 `pending_bytes` 永远归零。正常等待对端 FIN 的 RX 不应阻挡本地半关闭。park 后继续读、解析及按原 closing 规则拒绝新回复；不能再发 TX。对端 FIN 已到则立即重判，无需再等事件。

**C3 对端先 FIN。** 禁止新 RX，只让既有 TX 排空；wbuf 空但存在已预留回复时按原机条件最多延后一轮。只允许一个拥有者推进 peer 轮，防止 TX 完成和延后任务各执行一次。原 `on_peer_fin` 在非本地主动关闭时可直接 graceful teardown，不强制额外 `shutdown`。`ERR` 保持故障优先，HUP 与在途 RX 并存时等数据/EOF 判定，不能因临时屏蔽 IN 而把正常关闭算作故障。

**C4 abort、停机与失效。** 引入内部 `Retiring`，先阻止新任务与旧事件派发、撤下兴趣、保存唯一关闭原因；保留独立退役表，不让其参与普通 sweep。未发布请求撤回，已发布请求必须解决消费归属；普通 fd 在可能被待消费 SQE 引用时绝不能释放。发取消、继续收割，正 TX 先清算，RX 正数只记接收事实而不再调用业务。目标结清后才丢剩余 wbuf、按原 abort 路径处理 `SO_LINGER`、关 fd 一次、发布最终计账、释放准入票、安排栈外回调。控制账、强引用和借用清零后才可销毁池。原 `cleanup()` 不能在有异步请求时按原样退出或等待一个不再缩小的连接表。

- `stop()` 意味立即终止业务、拒绝新提交，不表示可立即释放内核仍访问的内存。`stop_gracefully(ms)` 业务等待到期转 abort；记录内部退役附加时长，不擅自扩大公开超时承诺。异常与正常退出都必须由可运行的 owner 完成收割。
- 每环按实际 CQ 容量为数据、取消和探测结果预留信用；单次方案最坏未收割条数不得超过分配额度。CQ 压力先停数据、推进内核并排空；`NODROP` 不是无限容量。发生已证实丢失、不可恢复的提交状态或超时无法证明安全时，隔离并请求进程替换，不强行清账、不在同一对象上 restart。此故障策略需纳入部署评审。

### 2.4 三条优先转成测试的反例

| Given / When | Then |
|---|---|
| 两帧线长 12、9 B，TX 申请 21 B；依次完成 5、`-EAGAIN`、7、9；第一个完成后请求 close | 每步 `pending=16/16/9/0`（无新提交），累计完整帧 `0/0/1/2`；首个 FIN 只能在最后一次结算且关闭守卫满足后 |
| RX 在途时 pause，首次 close 快照含 16 B；随后本轮 RX 新增 8 B，服务后余 8 B，再来一次 close | 仅服务轮可越过 pause；`dealt=16`，剩余额度为 0，重复 close 不重测；不会将 8 B 当新额度 |
| TX 申请 20 B，abort 后取消返回 `-EALREADY`，目标迟到 `+6`；反向到达再跑一次 | 发送 6 B、丢弃 14 B，pending 对该段净减 20，回调一次，无新 TX。随后让新连接复用整数 fd，注入旧 token 验证不可触及新连接 |

## 3. SDD 工作流与 ADR 提案

参考 [GitHub Spec Kit](https://github.com/github/spec-kit) 的原则→规格→计划→任务→实现→验证流程，不要求安装框架。这里的粒度是**一条时序契约、一个失败出口、一条可重放证据**，不是按类名拆大任务。每个 gate 通过才开始下一个依赖项，出现语义分歧先改 spec/ADR，再改实现。

| 工件 | 最小模板 | 在本项目中的位置（评审后建议拆分，本轮不创建这些文件） |
|---|---|---|
| spec | ID、目标/非目标、Given/When/Then、失败、反例、兼容性 | `docs/specs/hybrid-io/spec.md`；本稿 §1 |
| design | 状态×事件×守卫→动作，所有权、线性化点、资源上限及拒绝策略 | `docs/specs/hybrid-io/design.md`；本稿 §2；跨模块决策进 `docs/adr/` |
| tasks | 关联 S/I/V、前置、最小改动、反例、验收命令、回退点 | `docs/specs/hybrid-io/tasks.md`；本稿 §4 |
| acceptance | 基线提交、镜像、参数、实际后端、样本量、原始证据、阈值、结论 | `docs/specs/hybrid-io/acceptance.md`；本稿 §5，原始结果存 CI/专机工件 |

**防漂移**：协议规则以 `tools/conn_fsm_spec.h` 为可执行事实源，操作机独立维护；生成器 `--check` 失败阻断。CI 校验每个 S、I 有 V，每个 V 有测试入口和失败证据；先用负对照证明注入确实触发。随机差分保留 seed、虚拟时间和最短轨迹。公共行为变更同步审 [API 文档](api-reference.md)、[关闭语义](close-fsm.md)、[背压](read-backpressure.md)、[deadline](deadline-sweep.md)。严禁用生产函数自我对比，或通过改旧 oracle 吞掉新差异。

**常见失效**：把“更快”当 spec → 固定负载与判负线；把 flags 支持等同版本 → 实际 smoke；F 只模拟顺序成功 → 独立调度目标与取消；回退使 H 套件假绿 → 断言实际后端；以 `sleep` 定义竞态 → 屏障和虚拟时钟；性能测量随接缝消失 → 两后端外部统一计数。

| ADR（编号暂拟） | 决策与备选 | 代价 / 重开条件 |
|---|---|---|
| 0002 等待权与冷连接 | H1 单 epoll 等待点、独立 CQ 通知；不选 H2 常驻读或 U | 多 MOD/通知；若跟踪证明桥接主导且热度足够，重开 |
| 0003 协议机和操作机 | 保持五轴表，另建 RX/TX 正交机与组合断言；不做全笛卡尔积 | 需组合可达性验证；若跨机隐式状态增加则重审投影 |
| 0004 退役屏障与缓冲 | 目标结果结算、保留准入、延后归池；不注册动态 chunk | 退役峰值和故障排空成本；资源上限、关闭时限不达标则停止扩量 |
| 0005 依赖与回滚 | 默认 E 零依赖，增强构建选 liburing，服务前统一选型 | 两套构建；若依赖不可接受，先保持 E，另评估原生 UAPI |

## 4. Tasks｜按可验证关卡拆分

全部为**未执行**。G0–G2 不引入真实 ring；每一行均可单独评审和回退。

| Gate | 最小工作与边界 | 通过证据 / 未通过时处理 |
|---|---|---|
| G0 冻结 E | 确认 S01–S08、§2.4 轨迹和指标；记录基线构建、线序、基准原始样本与配置 | E 全套、生成检查、外部 syscall 与 RTT 采样可复现；失败先修基线或说明差异 |
| G1 纯模型 | 写 F、独立操作机 oracle、组合守卫、可控时钟与状态断言；不改生产后端 | V02–V07 脚本与负对照可稳定重放，所有组合守卫有正反例；失败仅修改模型 |
| G2 共享结算 | 从同步代码剥离 RX 结果、TX 帧计账、关闭续作；E 直接调用，不为 E 引入异步分配 | V01–V08 的 E/F 适用项通过，与 G0 等价；有回归则回退该重构 |
| G3 能力与生命周期 | 仅增强构建接 ring、CQ 通知、启动屏障和空载退出；无业务 SQE | V01、V07–V09，含修正 fd 预算、EMFILE、第 N 个 ring 失败与服务前完整清理；失败禁用增强构建 |
| G4 T：仅 TX | 接入双段 `SENDMSG`、部分完成、取消、退役；RX 仍走旧路径 | V03–V10 适用项；EPIPE、停机、计账、首写窗口全部通过才允许 RX；失败退回 E |
| G5 H：单次 RX | 冷 LT→预留→RECV→CQ；接暂停、关闭读轮、EOF、滞后与公平性 | V01–V10 全通过，真实环不可用不得算通过；失败仅保留 T 实验或 E |
| G6 专机和灰度 | 运行 V10–V11；按实例小流量验证回退、容量与恢复时间 | 数值门、回退演练和安全评审皆通过才可扩量；不达标保留 E，不自动启用高级特性 |

## 5. Acceptance｜验证矩阵与判定

### 5.1 正确性与故障注入

以 [verify/run.sh](../verify/run.sh) 为当前 gate。Linux 基线命令：`ENABLE_ASAN=1 ENABLE_TSAN=1 bash verify/run.sh`，分别构建 plain、ASan+UBSan、TSan，并保留 cpplint 与 `gen_conn_fsm --check`。H 的 CI 单独断言 `effective=H` 且发生正数业务 CQE；受限宿主只算 E/降级覆盖。下表新增注入和门槛均待实现，未假定现有脚本接受新参数。

| ID / 不变量 | 现有锚点（位于 verify/） | 扩展刺激与判据 |
|---|---|---|
| V01 / I1,I7 | `suites/io_backend{,_policy}.cpp`、`syscall_seam.cpp` | E 无 liburing 环境编译；多 TU 一致；旧 policy 不增必选方法。默认与强制 E 的 ring 调用均为 0 |
| V02 / I1,I2,I6 | `suites/tcp_server_fsm_test.cpp`、`support/tcp-server-mt.prev.h` | 保留逐格、oracle、旧版随机对走。新机穷举有界状态，交错 RX/TX、跨连接、迟到/重复 token、fd 复用；注入非法重复只作防御测试，不声称内核正常产生 |
| V03 / I3–I5 | `frame_codec`、`ping_pong`、`write_through`、`send_results` | 单字节跨尾、短读、部分帧、多帧短写、0 写、EINTR、EAGAIN、EPIPE。以客户端收到的字节和帧边界核对，计数无重复 |
| V04 / I3,I5,I8 | `backpressure`、`watermark`、`evidence/probe_close_while_paused.cpp` | 在 RX 待决后 pause、回滚预留、低水恢复、PONG 无额度；普通暂停新增读 0，关闭轮不重置预算 |
| V05 / I4–I6,I8 | `close_semantics`、`write_through` 的 F/S/P/B、`probe_close_budget`、`probe_close_vs_fin`、`probe_frames_sent` | peer-first、local-first、同批 HUP+IN、EOF+慢写、跨队列应答、shutdown 失败和 §2.4 轨迹；无提前 FIN、意外 RST 或二次 EOF |
| V06 / I5,I7,I8 | `idle_semantics`、`sweep_cursor`、`sweep_slices`、`bench/busy_sweep.cpp` | 虚拟时钟把进展放在 deadline 前后，模拟 CQ 长批、停读半帧、park 前后卡住；每个到期动作类型正确，无无限跳过 |
| V07 / I2–I6 | `fault_injection`、`support/syscall_seam_policy.h`、`probe_teardown_alloc` | 目标成功/失败与 cancel 的 0、ENOENT、EALREADY 按合法因果排列；SQ 满、短提交、注册失败、CQ 溢出、回调分配失败；无提前复用、无双扣 |
| V08 / I2,I3,I6,I7 | `fault_injection`、`review_stress`、`config_budget`、`bench/churn.cpp` | 未决双向操作时 stop、回调 stop、单 worker 隔离、最后 worker 失败、正常重启；强制延迟目标直至池拟回收。每次正常排空后操作、租约、退役字节和 fd 净增均为 0 |
| V09 / I1,I6,I7 | 新增启动矩阵，联动 `io_backend_policy` | 无库 E、目标补丁内核、缺 opcode/feature、策略拒绝、仅 register/enter 失败、第 N 环失败、资源耗尽；auto 逐例落 E，严格模式拒启，未获准环境不探测 |
| V10 / I4,I7 | `bench/matrix.sh`、`latency.cpp`、`rx.cpp`、`send.cpp` | 同机 E/T/H，观测 CPU、吞吐、syscall、RTT、服务窗口、队列与 sweep；阈值见下 |
| V11 / I3,I6,I7 | `bench/rss.cpp`、`run_1m.sh`、`churn.cpp` | 100k→1M→重复 1M；补充长稳、抽样激活、退役峰值、回落与滚动回退。分开冷页与已触页 |

**F 的最小脚本结构**：`虚拟时刻、owner、conn_id、token、事件、res、flags、数据、预期动作/账本`。允许脚本控制“SQ 已发布但未消费”“内核已写但 CQ 未收割”“取消先/后到”和通知合并。每步比较独立模型；将准备、提交、通知等内部步骤隐藏后，比较同连接输出字节、处理器顺序、send 结果、关闭类型和静止统计。对于真实并发，按 FIFO 屏障定义允许前缀；不以巧合的睡眠顺序作 oracle。至少注入一次故意早退租和重复扣账，测试必须能报错。Sanitizer 不能证明内核不再写内存，必须保留租约断言与延迟写入模型。

### 5.2 性能与稳定性门槛

**以下全部是拟议合并/扩量标准，不是实测值或收益预测。** E 为同机同配置对照；先用 E/E 校准噪声，业务绝对 SLO 待确认，若另有 SLO 则同时满足。性能门在专机而非共享 CI 上判定。

- 环境：记录 commit、编译器/选项、实际后端、库/内核构建、CPU/NUMA/亲和性、网卡或 loopback、负载端位置、帧分布、TCP 选项、连接数、活跃比、队列深度和预算。每格预热 30 s、测量至少 120 s；至少 5 组交替配对，报告每轮原始结果、配对比中位数和 95% 区间。p99.9 每格每轮至少 10⁶ 个有效样本，不足延长；区间跨门槛或 E/E 噪声已超预算则标“未决”，不判通过。
- 负载：保留 `matrix.sh` 的 wbuf、同进程/子进程、1/2/4 reactor；增加 1、8、64、256 并发突发，单连接回声、固定到达率、慢读、冷热混合、跨线程发送、批量关闭。建议 56 B、1 KiB、接近协议上限三档 payload。按 E 的稳定能力选 30%/70%/90% 同一到达率；记录超时、丢弃和漏发，不能只看成功请求。正式 RTT 用隔离负载端、固定发送计划补充闭环，避免停顿时自然降低发压。
- `latency.cpp` 已报告 p99.9，但测量点依赖同步 `recv/sendmsg` 且计数只涵盖部分调用。保留旧口径作 E 诊断；两后端统一记录“请求完整可交付→首次 TX 实际提交”“→首次正发送结果被观察”，另报入队和 CQ 等待。TX 正完成可覆盖多帧，按字节区间关联请求，不能把 SQE 准备时间称为已发送。**客户端 RTT 是主门**，服务端两段是定位工具。

| 指标 | 定义和拟议通过线 |
|---|---|
| 正确性 / 回退 | 既有适用套件和新增确定性轨迹 100% 通过；0 个 sanitizer 报告、账差、错误连接命中、提前 FIN、重复回调、真实丢失 CQE。E 与 auto→E 的确定性对照差异为 0；无法执行的 H 用例记未验证 |
| syscall/frame | 稳态服务端线程的 `epoll_wait/pwait*、epoll_ctl、recv*/send*、eventfd 读写、io_uring_enter/register/setup` 实际调用总数除以成功应答的请求帧数；另列全部 syscall、SQE/frame、CQE/frame 和失败率。纯 ingest 分母用完整接收帧，分开报告。跟踪按服务端线程及 fd 类型过滤，独立跑计数，不拿跟踪轮判 RTT |
| 值得引入的最低收益 | 预先指定主负载（建议 64 并发突发、56 B 回声）上 H/E 的 syscall/frame ≤0.90，**或**每成功帧服务端 CPU 时间 ≤0.90；另一项 ≤1.05，稳态吞吐 ≥0.97，错误和超时不增加。若只在特定负载成立，仅该档可灰度 |
| p50 / p99 / p999 | 每个关键低延迟格的客户端 RTT 对 E 比值分别 ≤1.05 / 1.05 / 1.10。p999 指 p99.9。首次可发送且有额度却被无理由推迟至下一次阻塞等待的轨迹数为 0 |
| RSS/连接 | `B=(稳态服务端 RSS−建环后空载 RSS)/实际活连接数`，同档 H−E ≤128 B/连接；另报空载固定成本和总量，1M 总 RSS ≤同档 E 的 1.05 倍且不越部署预算。检查内核 socket、cgroup、页表、池和退役字节，不把 RSS 当整机承诺 |
| 1M 稳定性 | 指定帧档和资源配额下，100k 预热后 1M 实际存活，重复两轮各 60 min；每分钟轮换抽样 0.1% 做回声，另做纯静默对照。0 非预期断连、拒绝、错帧、OOM、丢 CQE、worker 隔离。每轮最后 10 min RSS 中位数较稳定后首 10 min 增幅 ≤2%；退出后租约归零，允许池按 keep 留存 |
| 公平与退出 | 同负载 sweep 切片迟到 p99.9 不超过 E + 1 个配置 tick；0 个永久饥饿连接。正常停机和回退演练至少 10 轮，无 fd/配额净泄漏，分别记录停接、排空、进程可退出耗时；硬时限待确认 |

**基准陷阱**：[run_1m.sh](../verify/bench/run_1m.sh) 会以 root 修改宿主 sysctl，客户端与服务器同进程，脚本做的是两次 1M 快照，不是长稳。仅在授权隔离环境有恢复方案时执行。`rss.cpp` 的 idle timeout 为 600,000 ms，60 min 静默测试必须显式延长至覆盖建连及测量，超时正确性另测。正式 RSS 需拆分客户端或单独校正；不要把 4,088 B payload 测试结果标成默认 64 KiB 协议。默认档硬件不足时明确标为未验证。

## 6. 决策请求

**第一步**：评审并冻结 S03–S07、§2.4 三条反例和 G0 的 E 端测量口径。**明确不做**：本轮不写实现，不改已有状态表；后续不先接 ring、不在活 fd 上热切、不默认启用高级选项。

1. 生产内核构建、容器/云策略、CPU 与内存预算是什么？哪些镜像获准探测？
2. 1M 的协议档是默认 64 KiB payload、4,088 B 还是其他？实际同时活跃比例与典型帧分布如何？
3. 是否接受只在增强构建链接固定版本 liburing，并始终发布独立的零依赖 E 产物？
4. 哪个负载决定上线？p99/p99.9 绝对 SLO、可接受的 CPU、syscall 和内存增量是多少？
5. 是否认可关闭预算快照、在途 RX 并入有界轮以及不可证明安全时替换进程？park 前进展与停机退役各允许多长时间？
