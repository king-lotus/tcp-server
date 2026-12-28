# epoll + io_uring 混合后端与异步连接状态机｜技术调研

**结论：保留 epoll 为默认和回滚路径；只批准有边界的混合实验，不批准替换默认后端。** 第一笔投入应是冻结关闭、计账、缓冲寿命的可执行契约，并校准两边通用的延迟与 syscall 指标。随后先试异步 TX，再试按就绪触发的异步 RX。若小包尾延迟或单位成本不过关，停在 epoll 是有效结论。

- **不要把一百万空闲连接变成一百万个在途读。** 首版仍让 LT epoll 发现冷连接可读，只给活跃连接分配有上限的操作记录。`io_uring` 负责实际收发，而不是另起一个阻塞循环。
- **最难的不是生成 SQE，而是证明最后一个可以复用内存的时刻。** 提交成功、收到取消结果、关闭 fd、从连接表摘除，均不能单独证明这一点。
- **先保护当前优势。** 当前短读可跳过一次探测，常见立即应答可避免两次 `epoll_ctl`。混合增加通知、收割和可能的兴趣变更；不能预设更快。
- **尺度不同。** 默认双缓冲在 1M 连接的逻辑容量为 122.09 GiB，仓库 1M 脚本对应 7.63 GiB；两者都不是实测 RSS。

基线：`3024667`，2026-12-17。依据为本工作树静态审阅、Linux UAPI、Linux 与 liburing 手册。当前工作站为 Windows；未在目标 Linux 上编译、执行测试、探测策略或跑压测。下文的“建议”不是已实现 API；所有机器相关结果均**待核实**。配套：[SDD 规格、ADR、任务与验收矩阵](hybrid-io-sdd.md)。

## 1. 代码证据与改动范围

下表行号以 [include/tcp-server-mt.h](../include/tcp-server-mt.h) 的基线版本为准。建议以符号定位，生成区重排会改变行号。

| 入口 | 实际行为 | 改造判断 |
|---|---|---|
| `epoll_io_backend` L106–204；accept L8333、8374 | `io_event` 是就绪位和 64 位 tag，`wait` 直调 epoll；accept 另有后端并走 `accept4`；reactor 唤醒 tag 为 0 | **低风险：保持** accept、控制队列。`TCP_SERVER_IO_BACKEND` 不是完成接口，不能把 CQE 翻译成“再 recv 一次” |
| `sub_reactor::loop` L6965–7153；`sweep_action` 决策 L3731–3769 | 每轮最多 64 个读续作；按下一 sweep 切片算 wait；事件之后回调、`process_pending`、再 sweep。`io_error` 优先；可读优先于单纯 HUP | **高风险：扩充调度**，不是新增 timerfd；不得让 CQ 洪峰挤走队列、deadline 和故障隔离 |
| `handle_read` L5798–5924；`parse_frames` L6160 起 | 先解已有帧，单次最多 64 KiB/256 帧；连续 `write_span()`，短读停；暂停在帧边界；PING 先预留 PONG | **高风险：分开预留/提交/消费**；预算跨 CQE 保存，EOF 不可第二次消费 |
| `serve_readable` L5944；`drain_wbuf_to_socket` L5721–5793 | 同一服务窗口尝试发，peer EOF 有专门例外。`sendmsg(MSG_NOSIGNAL)` 最多两段；默认写预算 256 KiB。按发出的最后一个字节计帧，再 consume 和减 pending | **第一实验点**：共享结果处理，栈上 `msghdr/iovec` 不可沿用；`write_armed` 不等于 TX 在途 |
| `try_begin_write_shutdown` L6051；`finish_peer_closed` L6097；`park_close` L6497；`drain_input_then_close` L6572–6683 | 主动关闭按 rbuf 一次取预算；不承诺内核排队字节全应答。peer 先 FIN 可等一次 FIFO 轮。park 后仍读，应用可能继续收到输入，但新回复会被拒绝 | **最高风险：保持各条关闭分支**，不能改成“关闭即停读”或“pending 永远归零才 FIN” |
| `buffer_pool` L609–740；`~connection` L3344；`release_connection_buffers` L4089；attach L5308 | 双池、64 B 对齐、约 1 MiB chunk，槽页不主动触碰，池外元数据；最后一个引用可能在其他线程释放 | **保持分配器**；异步引用必须保活到目标完成，池和 owner 的寿命须覆盖归还 |
| `cleanup` L5107；`discard_pending_output` L6436；`teardown_closed` L6693 | 当前可立即清空 wbuf、摘表、关 fd、释放 admission、排队回调；停机时未执行的 send task 不全计入 `bytes_dropped` | **最高风险：拆开退役与回收**。仅增加 `shared_ptr` 不能阻止过早 clear、丢失计账或提前重用准入额度 |

现有 [oracle](../tools/conn_fsm_spec.h) 的五个离散轴是 `phase/read/write_armed/in_round/round`，时间和预算是载荷。[生成器](../tools/gen_conn_fsm.cpp) 联动头文件、[用例](../verify/suites/conn_fsm_cases.inc) 和 [状态表文档](conn-fsm.md)。[现有测试](../verify/suites/tcp_server_fsm_test.cpp) 还与旧实现随机对走，预算耗尽有刻意差异。**建议增加正交的操作机和组合守卫，而非把每个 SQ 状态乘入旧表。**

## 2. 方案比较

| 方案 | 潜在收益 | 实现成本 | 回归风险 | 运行依赖 | 适用条件 | 推荐度 |
|---|---|---|---|---|---|---|
| E：epoll-only | 空闲连接没有在途请求；立即写路径短；行为基准 | 最低 | 最低 | 现有 Linux 接口；无新库 | 未知内核、受限容器、小包低并发、故障回滚 | **默认，长期保留** |
| H1：epoll 管 accept、控制、时间和冷连接就绪；ring 做单次 RX/TX | 活跃批次可合并提交；在途内存按活跃上限付费 | 中高，需操作表、CQ 通知、兴趣投影 | 高，主要是 FIN、LT 空转、唤醒与释放 | 每 reactor 一 ring 和独立 CQ eventfd；可选 liburing | 100k–1M 空闲，少量热连接，有专机可复测 | **首选实验** |
| H2：epoll 只管 accept、控制和时间；数据连接常驻 ring 读 | 省去数据 fd 的 LT 切换，热流更连续 | 高，需管理长期请求和全量取消 | 高，静默连接占请求，停机回收可能集中 | ring、足够的内核请求资源；可选 provided buffers | 活跃占比高、连接规模可控，H1 的 MOD 已证实成瓶颈 | **后续对照** |
| U：全 io_uring | 可统一等待、accept、唤醒和超时，减少跨机制通知 | 最高，重做 accept/EMFILE、控制、计时、清理 | 最高，主备两套循环长期维护 | `ACCEPT`、`POLL_ADD`、`TIMEOUT`、数据与取消能力；高级特性另探 | 专用环境，证据说明混合桥接开销占主导 | **首版不做** |

**事件时序与成本假设**

- **E**：`epoll_wait → recv → 解析/回调 → sendmsg → 必要时才 MOD`。一次收发都可能跨多帧；不存在每帧固定两个 syscall 的保证。
- **H1**：`epoll 可读 → 批量 RECV → 收 RX CQE → 服务窗口 → 提交 SENDMSG → 收 TX CQE`。控制和 deadline 仍由现循环处理。收发用逐次非阻塞语义 `MSG_DONTWAIT`，发送保留 `MSG_NOSIGNAL`；在目标 TCP 栈验证 EAGAIN 行为。若完成在本轮可见，直接处理，不等通知。长驻在途时按方向屏蔽 LT；同轮已终结则合并掉无意义的 MOD。收益来自跨连接批处理，损失来自 `enter`、eventfd 读、MOD、CQ 排队及缓存压力。
- **H2**：不为全部连接同时保留 epoll 读驱动。读请求可以等待数据；必须另证 socket 标志与内部 poll 行为。若有 N 个静默连接，长期请求可达 O(N)，**SQ 深度不是已被内核消费的在途数上限**。没有足够额度又没有冷连接发现机制时，部分连接将永远没有读机会。
- **U**：accept 线程可保留但换 ring；用 `POLL_ADD` 观察控制 eventfd，以最近切片的 `TIMEOUT` 唤醒，`submit_and_wait` 后收割并重挂。无需每连接一个 timer。multishot accept 还要处理最后一个 CQE、准入拒绝、停机时迟到的新 fd；每个成功返回的 fd 必须被接管或关闭。

### 2.1 H1 的推荐循环（行为示意，不是实现）

```text
owner 每轮：
  限额续作；收割现有 CQ；执行完成产生的协议动作；安全点 flush callbacks
  提交待发 SQ；清 CQ 通知并复查 CQ、可运行队列及待提交项
  有可运行工作则 wait(0)，否则 wait(min(下一 sweep 剩余时间, tick_ms))
  分流控制唤醒、CQ 唤醒和 socket 就绪；先处理错误/读后写约束
  提交就绪触发的批次；限额收割；每次可应答的 RX 优先推动 TX
  flush callbacks → process_pending（保留内部安全点）→ 到期 sweep → flush
  提交本轮新请求；发布统计；有积压则下一轮不阻塞
```

1. **只在 epoll 阻塞。** 使用普通 `IORING_REGISTER_EVENTFD`，不是只报异步完成的变体。控制 eventfd 和 CQ eventfd 分离；用类型化事件或预留且由 ID 分配器跳过的 tag，不能随手占用有效 `conn_id`。eventfd 计数不等于 CQE 条数，允许合并和空唤醒。读通知到 EAGAIN 后复查 CQ；预算用尽留下 runnable 标记，不能等第二次通知。默认关闭 `DEFER_TASKRUN`，避免单纯等待 epoll 时缺少任务推进。
2. **控制两种压力。** 本地操作槽满时去重排队，释放额度后轮转；保留独立的取消额度。SQ 满先提交/收割，不以同步收发接管同方向。只有当前可推进的工作才触发零超时；纯等完成时应能睡眠。分方向合并 mask，ERR/HUP 即使未订阅也可能出现；需在持续 HUP 且已有关联读时暂时摘除并在完成后重新判断，避免误判为“无可读数据”或空转。
3. **保持 write-through 的可验证部分。** 对可发送且未遇 peer-EOF 特例的响应，在同一服务窗口形成 TX 并尽快真正提交；低流量不等凑批。首先对比“逐窗口提交”和“有界小批、睡前必提交”，不得把仅填 SQE 当首字节已发。若逐窗口成本过高，可单独测试保留同步首写的变体，必须先证明没有在途 TX，不能临时双驱动。
4. **公平性。** 完成按条数、字节和时间限额，使用原读写预算和续作队列；连续 CQ 洪峰仍须执行 pending 与 sweep。idle 以 `max(last_recv_ms,last_drain_progress_ms)` 为准；按成功完成观察时间更新，不按提交刷新。到期前先处理可见相关完成，记录 CQ 延迟与误超时；不能因存在在途读就永久跳过扫描。

### 2.2 为什么首版不启用高级特性

| 机制 | 可能有益的条件 | 额外契约与首版结论 |
|---|---|---|
| SQPOLL | 饱和、提交频繁且有独立 CPU 预算 | 内核线程轮询 SQ，不替应用收 CQ；休眠后仍可能需唤醒。每 reactor 一线程会改变 CPU 和功耗基线；首版关 |
| multishot recv | 热流持续、重挂成本实测明显 | 不是新 opcode。兼容配置用 `len=0`、`IOSQE_BUFFER_SELECT`、不用 `MSG_WAITALL`；每条检查 `F_BUFFER` 与 `F_MORE`，最后一条也可能有数据。暂停时仍可能多条到达；必须先解决信用、耗尽和公平性 |
| provided buffer ring | 希望按到达取块、降低固定读缓冲成本 | 选中块并非连接的连续 `rbuf`；要么拷入再归还，要么引入分段解析和借用计数。`-ENOBUFS` 要补给并按 MORE 决定重挂，禁止忙重试 |
| `SEND_ZC` / `SENDMSG_ZC` | 大块、不可变载荷且拷贝为实测瓶颈 | 首 CQE 按结果计发送；若 `F_MORE` 置位，必须等 `F_NOTIF` 才能复用，不重复计发送。可能退化为拷贝；小帧、环回与真实网卡分别验证 |
| `IOSQE_IO_LINK` / HARDLINK / LINK_TIMEOUT | 先后依赖固定、无应用决策 | 链内顺序不代表发完；普通 send 短写不一定断链，HARDLINK 更不提供该保证。禁止预链 `SEND → SHUTDOWN`；超时不替代目标结果，保留分片 sweep |

## 3. API 证据：主线最低版本不等于部署许可

表中版本指上游首次提供相应接口或标志，不保证该版满足生产修复、发行版回移、liburing helper 或具体 flags 组合。`IORING_OP_` 在表中按需省略。原始依据：[setup(2)](https://man7.org/linux/man-pages/man2/io_uring_setup.2.html) · [enter(2)](https://man7.org/linux/man-pages/man2/io_uring_enter.2.html) · [register(2)](https://man7.org/linux/man-pages/man2/io_uring_register.2.html)。

| 接口 / 能力 | Linux 最低主线 | 如何验证 / 证据 |
|---|---|---|
| 现路径 `epoll_create1`、`eventfd`、`accept4` | 2.6.27、2.6.22（所用 flags 2.6.27）、2.6.28 | [epoll_create](https://man7.org/linux/man-pages/man2/epoll_create.2.html) · [eventfd](https://man7.org/linux/man-pages/man2/eventfd.2.html) · [accept](https://man7.org/linux/man-pages/man2/accept.2.html)；不是整个工程的兼容性承诺 |
| setup / enter / register、`POLL_ADD`、固定 `REGISTER_BUFFERS`、SQPOLL | 5.1 | [v5.1 UAPI](https://github.com/torvalds/linux/blob/v5.1/include/uapi/linux/io_uring.h)；实际建环、映射和往返 |
| `IORING_REGISTER_EVENTFD` / `_ASYNC` | 5.2 / 5.6 | [v5.2 UAPI](https://github.com/torvalds/linux/blob/v5.2/include/uapi/linux/io_uring.h) · [注册语义](https://man7.org/linux/man-pages/man3/io_uring_register_eventfd.3.html)；真实注册和唤醒测试 |
| `SENDMSG`、`RECVMSG`、`IOSQE_IO_LINK` | 5.3 | [v5.3 UAPI](https://github.com/torvalds/linux/blob/v5.3/include/uapi/linux/io_uring.h) · [短写与 LINK](https://man7.org/linux/man-pages/man3/io_uring_prep_send.3.html) |
| `TIMEOUT`；`ACCEPT`、`ASYNC_CANCEL`、`LINK_TIMEOUT`、`IOSQE_IO_HARDLINK` | 5.4；5.5 | [v5.4](https://github.com/torvalds/linux/blob/v5.4/include/uapi/linux/io_uring.h) · [v5.5](https://github.com/torvalds/linux/blob/v5.5/include/uapi/linux/io_uring.h) · [取消结果与竞态](https://man7.org/linux/man-pages/man7/io_uring_cancelation.7.html) |
| `IORING_FEAT_NODROP`、`SUBMIT_STABLE` | 5.5 | 读 setup `params.features`；NODROP 不能消除极端内存不足导致的丢失；提交元数据稳定不等于数据可复用 |
| `RECV`、`SEND`、`IORING_REGISTER_PROBE` | 5.6 | [v5.6](https://github.com/torvalds/linux/blob/v5.6/include/uapi/linux/io_uring.h)；检查 probe 条目 `IO_URING_OP_SUPPORTED`，不从 opcode 推断 flags |
| `IORING_FEAT_FAST_POLL`、`PROVIDE_BUFFERS`、`IOSQE_BUFFER_SELECT` | 5.7 | [v5.7](https://github.com/torvalds/linux/blob/v5.7/include/uapi/linux/io_uring.h)；前者为内核内部就绪等待能力，不是 SQPOLL |
| SQPOLL 普通 fd；不再要求特殊权限 | 5.11；5.13 | [setup(2)](https://man7.org/linux/man-pages/man2/io_uring_setup.2.html)；看 `IORING_FEAT_SQPOLL_NONFIXED` 并核准策略 |
| `SHUTDOWN`；multishot `POLL_ADD` | 5.11；5.13 | [enter(2)](https://man7.org/linux/man-pages/man2/io_uring_enter.2.html)；H1 保留同步 `shutdown` |
| `IORING_REGISTER_PBUF_RING`、multishot accept、按 fd/ALL 取消 | 5.19 | [register(2)](https://man7.org/linux/man-pages/man2/io_uring_register.2.html) · [accept](https://man7.org/linux/man-pages/man3/io_uring_prep_accept.3.html) · [cancel](https://man7.org/linux/man-pages/man3/io_uring_prep_cancel.3.html)；H1 默认按 user_data，flags=0 |
| `IORING_RECV_MULTISHOT`、`SEND_ZC`；`SENDMSG_ZC` | 6.0；6.1 | [recv](https://man7.org/linux/man-pages/man3/io_uring_prep_recv.3.html) · [ZC 双完成](https://man7.org/linux/man-pages/man3/io_uring_prep_send_zc.3.html) · [v6.1](https://github.com/torvalds/linux/blob/v6.1/include/uapi/linux/io_uring.h)；小样本验证 flags 和归还 |
| `IORING_SETUP_SINGLE_ISSUER`；`DEFER_TASKRUN` | 6.0；6.1 | [setup(2)](https://man7.org/linux/man-pages/man2/io_uring_setup.2.html)；后者需前者且必须主动推进，H1 均不依赖 |

**H1 最小能力交集**：按本草案选用 `RECV + SENDMSG + ASYNC_CANCEL + PROBE + 普通 EVENTFD + NODROP`，未回移主线接口交集为 **5.6**。若将 FAST_POLL 列为硬门则是 **5.7**，首版非阻塞尝试不强制。**这不是建议部署 5.6**：建议先选组织仍维护、已打补丁的 6.1/6.6 系列或更高版本镜像做验证；生产只开实测通过的镜像。老内核或未知环境继续 E。

### 3.1 部署判定与回滚

1. **编译与加载先于运行时选择。** 建议默认禁用扩展，所有 TU 统一开关，保留现有两个 policy；纯 E 产物不包含 liburing 头、不链接新库、零 ring 调用。实验产物优先用 [liburing](https://github.com/axboe/liburing) 处理 ABI、屏障与队列；仍可单头分发项目代码，但额外需要开发头和链接。建议固定一个通过 CI 的版本；helper 最低库版本、目标架构包及许可清单**待核实**。动态库缺失可能在 `main` 前失败，不能靠 `auto` 解决，必须另备 E 镜像。直接 UAPI 少链接依赖却增加 mmap、屏障、回绕、错误恢复和跨架构测试成本；首版不自写封装。
2. **策略先行。** 配置名提议为 `epoll`（默认不探测）、`auto`（获准后探测）、`require_uring`（不满足即启动失败）。[Docker 默认 seccomp 文档](https://docs.docker.com/engine/security/seccomp/) 列出 setup/register/enter 三项限制。[内核 sysctl](https://docs.kernel.org/admin-guide/sysctl/kernel.html#io-uring-disabled) 中 `io_uring_disabled` 为 0/1/2 分别表示该开关不限制、按权限/组限制、禁止新建；不改变已有 ring。具体引入/回移版本与目标云策略**待核实**，文件缺失不代表可用。若 [seccomp](https://man7.org/linux/man-pages/man2/seccomp.2.html) 可能直接终止进程，禁止在服务内盲探；采用同镜像、同身份、同策略的部署前独立检查，无法确认则 E。不要为实验放宽策略或提升权限。
3. **开始监听服务前全员预检。** 在最终权限和实际 owner 环境创建资源，检查 `features`、实际 SQ/CQ 深度、必需 opcode、注册 CQ eventfd、epoll 加入和真实 enter。用受控本机 TCP 对验证双段发、读、EOF、通知、取消与自然完成竞态；单独验证可确定取消的待决请求。探测也须完整退役，限时且不触碰业务连接。`PROBE` 不证明注册项、操作 flags、seccomp 授权或修复状态。
4. **失败分类。** `ENOSYS`、`EPERM/EACCES`、缺能力、映射/注册/往返失败：记录阶段和原始错误；`EINVAL` 先查参数，`ENOMEM/EMFILE/ENFILE` 另报资源不足，不能误报版本旧。任一 reactor 失败，撤销全部已建资源，`auto` 在 E 资源复检通过后整体回退，严格模式不接流量。只允许在无未决业务操作时选型。记录 `requested/effective/reason/stage`、内核构建、库版本、特性和每环容量。
5. **运行中不切换活 fd。** 单连接错误按原协议；ring 失效按 `on_reactor_failed` 隔离、停止分发，能证明终结则退役，最后一个 owner 失效按现有失败流程处理。若 CQ 已丢失或内核持有状态不可证明，保留隔离资源、标 unhealthy，交由监督进程受控替换；不得在同进程释放后重用。灰度按实例分流，超阈值先停止新增流量，部署 E、排空旧实例；超时按 abort 处理。回滚不承诺现有 TCP 跨进程迁移。

## 4. 缓冲、资源上界与安全

### 4.1 从 acquire 到归还

- **RX**：预留当前 `write_ptr()/write_span()` 内连续且非零的区间；提交时不 `commit`。租约期不改该写尾、不重置或二次写入；已提交前缀可按守卫解析。正完成先验 `n ≤ offered` 和尾位置，再恰好 `commit(n)`。`commit` 内部截断不是越界校验。handler 对 payload 的借用只在回调有效，跨线程需自有副本。
- **TX**：操作记录持有稳定的 `msghdr + iovec[2]` 和连接引用；在途前缀只读，仍在 `wbuf.readable()` 和 `pending_bytes` 内，允许向不重叠的尾部追加。普通发送在目标 CQE 后才按实发量释放前缀。零拷贝还要单独跟踪可复用边界；直接 `consume` 后允许覆盖会破坏约束。
- **退役**：从调度上摘除不等于可析构。操作表保留强引用，不能与连接形成自持环。待目标和控制请求结清、借用结束后再回收；在途期间不提前退准入票。若后续要拆分 `admission_ticket` 的连接数、IP 与字节额度，先证明退役字节也计入硬上限。重启前旧 owner、池和 API 引用必须交接完毕。
- **固定注册与提供缓冲不是一回事。** `REGISTER_BUFFERS` 长期固定页，需核对 memlock、内存账和注销完成；普通 `RECV/SENDMSG` 不因注册自动使用固定槽。动态 slab 空块释放与注册寿命冲突，不能注册后照旧 `free_chunk`。若引入，建独立固定 arena，停止借出→目标终结→注销成功→释放。provided ring 则把选择权交给内核；需另管可用、已提供、CQ 已选、解析借用、归还五阶段。不能把尚在组里的槽还给 slab。

### 4.2 容量算例（GiB，1 GiB = 2³⁰ B）

`logical = N × (R + W)`；`slot_bytes = N × (align64(R) + align64(W))`。后者只计已占槽位，不计 chunk 空洞/留存。配置来自头文件 L251–260、4268–4274、4430 及 [run_1m.sh](../verify/bench/run_1m.sh)。

| 配置，假设 R=W | 每连接逻辑字节 | 100k 逻辑 / 对齐 | 1M 逻辑 / 对齐 |
|---|---:|---:|---:|
| 默认 payload 65,536 + 8 B 帧头 | 131,088 | 12.21 / 12.22 | 122.09 / 122.19 |
| 基准 payload 4,088 + 8 B 帧头 | 8,192 | 0.76 / 0.76 | 7.63 / 7.63 |

**不要将小帧结果外推到默认协议。** 默认 `max_connections=10000`；提升规模要同时核准连接数、字节预算、单 IP、fd、地址/端口和内核 socket 内存。`rbuf_capacity ≥ MAX_FRAME_SIZE`，小帧编译选项改变允许的最大帧，不是无代价调参。冷页未触碰时 RSS 可能显著低于容量；碎片、页表、allocator 和队列也可令实际总占用更高。

**fd 预算也要改。** `warn_fd_ceiling()`（L7366–7379）当前按 `max_connections + 2×(1+reactors) + 16` 预估。H1 每个 owner 额外 1 个 ring fd 和 1 个 CQ eventfd；32 个 reactor 就要另加 64 个 fd，探测期临时 socket 和应用自身 fd 另计。把这项纳入启动预检和 EMFILE 回归；不能由原来 16 个余量吸收。

额外成本按 `N×每连接增量 + Σ各环(已映射队列 + 槽上限×记录大小 + 退役引用与队列)` 建账，另列 socket、epoll、内核请求、固定页，避免重复相加。每增加 16 B 常驻字段，1M 即约 15.26 MiB。示例：32 环、每环 1,024 个 64 B SQE、2,048 个 16 B CQE，**仅条目**约 3 MiB；若每环另预留 1,024 条 256 B 记录则再加 8 MiB。均为假设，不是推荐深度或实际 `sizeof`。按实际映射长度、对象布局、活跃峰值、cgroup 内存与 `smaps_rollup` 校准；退役延迟还可能使少量槽阻止大量 chunk 归还。

### 4.3 风险登记

| 风险 | 先看什么 | 决策 |
|---|---|---|
| 短请求多一次等候；LT 重复唤醒 | RX→首次真正提交、CQ 驻留、MOD/frame、空唤醒、客户端 p99.9 | 先缩服务窗口；仍不达标保留 E |
| SQ/CQ 拥塞、取消饥饿 | 未收割峰值、提交短计数、最老请求年龄、overflow、退役字节 | 限流与保留控制额度；丢失完成阻断上线 |
| 描述符复用、迟到完成、关闭时双计 | 代次不符、操作账差、关闭回调次数、池高水位 | 任何真实错配均停止灰度 |
| 内核安全历史和策略差异 | 如 [Ubuntu CVE-2022-29582](https://ubuntu.com/security/CVE-2022-29582) 记录的超时处理竞态；核对供应商修复清单 | 属历史示例，不据此判定目标受影响；未核准镜像用 E，不以版本号代替补丁审查 |
| 单头维护和测试组合膨胀 | ODR、依赖加载、构建时间、测试后端真伪 | 一个协议机、一个操作机、薄适配器；高级选项逐项 ADR，禁止一次性全开 |

## 5. 推荐路径

先评审 [SDD 草案](hybrid-io-sdd.md) 的 S03–S07 与 G0，再做可确定重放的假完成源。现阶段不改生成区、不更换池、不重写 accept、不承诺性能提升。只有同机对照显示混合有净收益且尾延迟、资源与回退全部合格，才扩大灰度。
