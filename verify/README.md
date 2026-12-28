# verify/ — Linux 验证套件

这个目录只做一件事：**在真 Linux 上把 `tcp-server-mt.h` 编译出来并跑起来**。没有第二套
「宿主侧编译检查」：头文件依赖 `epoll` + `eventfd`，能编译它的机器就是能运行它的机器。

```bash
bash verify/run.sh        # 默认配置；ENABLE_ASAN=1 / ENABLE_TSAN=1 追加配置
```

## 能验证什么

- **运行时行为**：关闭语义、背压、空闲判定、故障注入、`send_to` 的每一种回答
- race 与内存错误：ASan + UBSan、TSan 各跑一整套
- 头文件被多个翻译单元包含时的 ODR/重复定义问题
- syscall seam 的失败注入与唤醒计数：用编译期 policy 一次性注入 `recv` / `sendmsg` / `shutdown` / `epoll_ctl` / `accept4` 的 errno，并统计 eventfd `wake_write` 的调用次数，断言原有计数与 FIN/RST 行为，不再依赖 fork 或降 rlimit

## 延迟与 sweep 套件

- `sweep_slices.cpp`：T1 在 3000 / 600 条空闲连接上断言期限不早于超时、不晚于
  一个 tick（sanitizer 下放宽），并检查单切片访问数不再接近全表；T2 在 10 ms
  tick 下做连接 churn，断言无泄漏；T3 用 5500 条连接验证超出预分配表后仍被完整清扫。
- `sweep_cursor.cpp`：直接驱动 `sweep_cursor`（真实 `conn_table`，不开 socket）：
  一个 cycle 每条连接恰好访问一次、切片数按计划、到期时间按周期分散；切片超调不
  超过一条桶链；插入触发 rehash 后 cycle 重启且不丢连接；空表完成一个 cycle；
  cap 受限（31250 条连接 / tick 8 ms）时规划全部 31 个切片并把它们分散到每个
  毫秒槽，而不是堆在 tick 边界。
- `write_through.cpp`：FIN 紧跟请求、4 KiB 窗口下写不完的回复、分段到达的帧、
  同时突发；断言每个请求都被回答、没有回复滞留。
- `review_stress.cpp`：零拷贝 payload 跨 ring 回绕的逐字节校验；空闲 reactor 上
  的 eventfd 合并唤醒不丢通知。
- `io_backend.cpp`：直接验证默认 `epoll_io_backend` 的中性读写/挂断事件、tag 保留、
  wake/drain 与 close 语义。
- `io_backend_policy.cpp`：在包含头文件前定义 `TCP_SERVER_IO_BACKEND`，用 recording
  backend 跑真实服务器，断言 open/add/mod/del/wait/wake/drain/close 都经过替换类型。

1/8/16/32/64 ms 追赶预算的实测、16 ms 波动的原因和切片大小实验见
[docs/deadline-sweep.md](../docs/deadline-sweep.md)。

The FSM suite is the one that opens no sockets. It compiles
the working-tree `conn_machine` and the checked-in `tcp-server-mt.prev.h`
(the `close_fsm` at the branch point) into different namespaces, then checks
every admitted state, compares every close decision against the old machine,
and runs 40x20000 random walks. `tools/gen_conn_fsm.cpp` regenerates the
header region, `verify/suites/conn_fsm_cases.inc` and `docs/conn-fsm.md`; its
`--check` mode compares all three and is part of `verify/run.sh`.

## 不能验证什么

- **这台内核造不出的状态**：内核不投递 `EPOLLHUP|EPOLLERR`、或把 `SO_LINGER{on,0}` 变成干净 FIN 时，
  相关用例只能打印 `[SKIP]` 并写明理由 —— 跳过不等于通过
- 跨内核差异：结论只对跑它的那台机器成立

## 跑全套

```bash
bash verify/run.sh                             # 全部套件；两个跨 reactor 用例各多跑一次
ENABLE_ASAN=1 bash verify/run.sh               # 另跑一轮 ASan + UBSan
ENABLE_TSAN=1 bash verify/run.sh               # 另跑一轮 TSan
ENABLE_ASAN=1 ENABLE_TSAN=1 bash verify/run.sh # 全都要
```

三个配置是**分别**构建的：ASan 与 TSan 不能链进同一个二进制，而且两者都慢到足以让人不再愿意跑第三个。

## `close_semantics.cpp` —— 断言线上可见的关闭行为

`close_semantics.cpp` 断言的是**线上可见的行为**，编译器看不见。

```bash
# 只能在 Linux 上跑
g++ -std=c++17 -Wall -Wextra -pthread verify/suites/close_semantics.cpp -o close_semantics && ./close_semantics

CS_REACTORS=1 ./close_semantics     # 所有客户端落到同一个 reactor
```

`CS_REACTORS` 不是可有可无的旋钮：`pick_reactor()` 是轮转分配，多于一个 worker 时，**只发生在某一个
worker 上的故障会被平均掉** —— 两个 reactor 时表现为"每隔一条连接死一次"。

| 用例 | 断言 |
|------|------|
| A | `send_to` 应答 + `close_connection`（"先答再挂"）→ 应答完整收到，结束于 FIN 而非 RST |
| B | 关闭时服务端尚有未读请求 → 不得退化为 RST，且请求不被静默丢弃 |
| C | 坏 magic → 对端观察到 RST，`parse_errors` / `aborted` 计数 |
| D | `accepted == closed`，无连接泄漏 |

> **首轮跑就抓了个 P0。** `accepted=0`、所有 `connect()` 直接失败：accept 线程在 `running` 发布之前
> 就判定自己该退出，循环一次都没进，顺手把监听套接字关了（CODE-REVIEW.md 的 P0-3）。静态审查没看出来，
> 因为它取决于调度器先唤谁 —— 只有真机跑才会露头。这条路值得维护。
>
> 之后同一台机器上又抓到三个（P0-4 / P0-5 / P0-6），全都在**关闭路径与启动发布**上。

## `fault_injection.cpp` —— 让故障开关有消费者

`fail_worker_for_test` / `fail_accept_for_test`（以及按索引精确定位某个 reactor 的
`fail_worker_reactor_for_test`）是为"worker 从异常里退出以后该怎么办"准备的，
但在补这个文件之前，**没有任何代码翻动它们**：两个开关，零个消费者。
没人去扳的开关，和被注释掉的断言一样，都不是测试。

```bash
g++ -std=c++17 -Wall -Wextra -pthread \
    verify/suites/fault_injection.cpp -o fault_injection && ./fault_injection
```

这些开关现在是服务器的**私有成员**：类定义不再随宏变化（两个编译单元对同一个
类有不同定义是 ODR 违规），而"总是存在"不等于"谁都能碰"——只有 `harness.h` 里
的 `industrial::test_access`（服务器声明的友元）能扳动它们。原来那个
`INDUSTRIAL_TCP_TESTING` 宏因此失去意义，已删除；私有性本身由
`verify/evidence/probe_test_hooks_private.sh` 守住（直接访问必须编译失败），
`verify/run.sh` 每次都会执行它。

| 用例 | 断言 |
|------|------|
| A | reactor 异常退出 → 只死一个（failpoint 用 exchange 消费）、`reactor_failures` 恰好加一、`is_running()` 仍为真、幸存 reactor 应答 PING、`reactor_stats()` 标出 dead 槽位；再注入一次 → 最后一个 reactor 失败才停服；`stop()` 与重启均正常 |
| B | accept 线程异常退出 → `is_running()` 转假、`accept_thread_failures` 计数（`reactor_failures` 不动），且它把持的监听套接字被真正释放 |
| C | 12 轮「启动 → 注入故障 → stop → 再启动」→ 每次都留下一个还能重新起来的服务器 |
| D | `close_linger_ms` / `backlog <= 0` 在 `start()` 被拒绝（否则 fd/准入泄漏或零长度 accept 队列） |
| E | message handler 抛异常 → 被吞掉（与 R8-2 的 open state handler 同处理），连接继续分发 |
| F | close 队列拒绝 → `close_wanted` 记录请求，tick sweep 在一拍内完成关闭 |
| G | accept setup 在 spare fd 打开后失败 → 全部描述符（含 spare）释放；重试与析构均无泄漏 |
| H | handler pool 启动失败（listen、reactor、accept 线程均已存在）→ 完整回滚、端口释放、重试成功 |
| I | 第二个 reactor 启动失败 → 已启动的子集被停止、无 fd 泄漏、重试成功 |
| J | 每 reactor 统计之和等于生命周期聚合值；重启后仍累计；resolved reactor 数收缩后多余槽位标记 `retired`、流量仍计入总和；失败启动保留已分配槽位；stop 后连接数归零；handler 卡住 → `reactor_stalls` 计数但不停服；timeout < `max(100, 2×tick_ms)` 被拒绝；watchdog 在发布 stalled 前被隔离抢占时，dead 槽位不残留 stalled、不误计 `reactor_stalls` |
| K | 按 `reactor_stats()[i].connections` 定位连接所属 reactor，用索引 failpoint 精确隔离它 → close_handler 收到 `reactor failure`、对端看到 RST、另一个 reactor 继续服务 |

`stop()` 一律包在带超时的 `within()` 里跑：恢复路径死锁时的表现只是"测试跑得久"，
而退出码分不清那和一台慢机器有什么区别。

## `backpressure.cpp` —— 一次广播排得下吗

`kMaxPendingTasks` 曾经是每 reactor 恒定的 8192。它是一个队列上限，但服务器长大之后就变成了
**扇出上限**：一次广播填满队列，之后的全被计入 `queue_drops`，而这个计数向运维说的是"对端没收"。

用例做两件事来保证自己量到的是那一条机制：把 `max_pending_bytes` 和 `wbuf_capacity` 都抬到不可达
（三条拒帧路径里只有被测量的那条能触发），再把 worker 扣在 open 回调里（队列只有在没人排空它时
才会填满）。修复时它是 **红 → 绿** 的：

```
修复前   queued 8192 of 9000 (808 refused), queue_drops=808
修复后   queued 9000 of 9000 (0 refused),  queue_drops=0
```

8192 一帧不差 —— 卡住的位置正好是那条常量。它是故意先红着提交的（`f8a6523`）。

队列现在还为控制任务保留 64 个槽位：`send_task` 在 `cap - 64` 停止入队，而
close/drain/park/new-connection 仍可用满 cap。因此 case B 在数据队列已满时仍能把
close 排进队列，`close_requests_dropped` 保持 0，而不是退回 `close_wanted` 的
tick sweep。

## `send_results.cpp` —— send_to 的五种回答、两个计数器，外加 offload

`send_to()` 是应用往连接上放字节的唯一入口，`send_result` 是它能拿回的全部信息。但第六轮之前，
四个失败态（`not_connected` / `too_large` / `overloaded` / `invalid_argument`）**整个 verify/ 里没有任何
一条断言碰过**。"正确但无人守护"是最糟的一种状态：任何一次编辑都能改掉它，而所有配置仍然全绿。

覆盖的用例：

| 用例 | 断言 |
|------|------|
| 五种回答 | 每个值各一条，且都落在真正产生它的状态上；`overloaded` 用"帧大于 32 字节上限"达成，不去和排空赛跑 |
| 关闭中发送 | `closed`，且不留 `queue_drops` / `bytes_dropped`（R6-3） |
| `accept_errors` | 子进程把 `RLIMIT_NOFILE` 的**硬**限制压到 20，父进程连 40 个peer 撑爆它；拒绝的 accept 必须被计数 |
| accept rescue | EMFILE 救援的重试判定：EINTR/ECONNABORTED 保留本轮，EAGAIN/EMFILE 停止本轮 |
| handler offload | 两条同连接请求由 offload 任务返回，顺序与到达一致；任务睡眠期间另一连接的 PING 仍被 reactor 及时应答 |

`accept_errors` 那条必须 fork：描述符上限是**每进程**的，得让"耗尽的一方"和"不停敲门的一方"是两个进程。
压的是硬限制而不是软限制——`start()` 会把软限制往硬限制抬，抬得上去的 ceiling 不是 ceiling。

`hup/err` 分支（`EPOLLHUP|EPOLLERR` → `close_conn(c, "hup/err", false)`）同样补了用例，但它是
**先问后测**：先用一对裸 socket 问内核"被中止的连接在 epoll 上是否可见"。早期开发机（4.4 内核）
把它报成干净 FIN，`EPOLLHUP|EPOLLERR` 永远不会被投递，于是该分支在这里**无法到达**，用例打印
`[SKIP]` 并说明它问了什么。**跳过不等于通过**；换到真内核上那条断言自动生效。

这与 C 用例的 `kernel_honours_zero_linger()` 是同一个规矩：先确定机器能不能造出这个状态，
再决定断言还是跳过。不这么做的话，断言的对象就从头文件变成了宿主机。

## 七种假阴性（按发现顺序）

> 更新：现在是八种。第 8 条是关于 **cpplint 的退出码** —— 见本节末尾。

前面三形态是**检查器自身**失效；后面几条是**测试自身**在骗人，更隐蔽，因为它们有输出、有绿色。

> 第 1–3 条描述的是已删除的宿主侧编译检查（`build.sh` + `stub/`），保留作为历史记录：
> 它们讲的是「编译器根本没跑、却报告干净」这一类陷阱，在 Linux 上同样值得警惕。

1. **`cc1plus` 的 DLL 不在 PATH** → 编译器退出码 1 且零诊断，看上去和"干净"一模一样。
2. **探针追加到文件末尾** → 探针在命名空间外、只被 `inline` 修饰，没有调用者就不生成代码，
   名字查找都没被触发，`build.sh` 照样报 OK。注入必须在命名空间内部、最好直接在已有函数体里。
3. **流水线本身没在编译** → 宿主 shell 的 PATH 被上层包装脚本弄坏（`ls` / `tr` / `head` 全部
   command not found）时输出为空，而"输出为空"和"零诊断"长得一样。做法：只要调用方式变了、
   或距上次成功过了很久，先编译一个故意写错的**对照文件**，确认它报出精确行号且 exit 1。
4. **测试抓错了连接。** B 用例用 `connection_ids().front()` 取 id，而当时 `conns_` 里有一条本该
   消失的连接 —— 于是它关了**错误**的套接字，下面每条断言都在对一个没人测试的连接通过。
   本该抓到丢失应答的用例，正在丢应答的同时报告成功（P0-6 之所以藏了那么久）。现在：
   记录连接前的 id 集合，只认可连接之后新出现的那个。
5. **把"干净的 FIN"当成"没有 RST"。** 旧版 `read_to_end` 只有一个 `reset` 布尔量，
   FIN、超时（什么都没到）、无效描述符全都折叠成 `false`。于是"服务端没中止"和
   "服务端中止了但内核拒绝发 RST"给出同一个答案。现在返回三态并打印。
6. **时序决定成败。** B 用例先写两个请求再立刻 `close_connection`，请求到达与否取决于网络栈，
   约五把里输一把。现在等 `bytes_recv` —— 把用例锚定到它真正要测的那一刻（字节已抵达、
   reactor 是否读过仍未定），而不是把断言放松。
7. **退出码没有过桥。** 本套件的每条结论都读自 `$?`。早期这套件是从 Windows 把内联字符串
   交给 Linux 执行的（`bash -lc '...'`），那时 `$?` **恒为 0**：`(exit 3)`、一个编译出来
   `return 7` 的程序，全都报 0。于是脚本会输出"全部通过"，而这里的"通过"与"失败"
   长得完全一样 —— 这是最难挽回的一种形态，因为它连"有异常发生"这个信号都不给。
   现在套件只以**脚本文件**的方式在 Linux 上执行（`bash verify/run.sh`），退出码天然完好。
8. **cpplint 无论有没有发现东西都返回 0。** 实测：一个只有 `int x = (size_t)y;` 的文件会打印
   `Total errors found: 2`，退出码照样是 0。所以结论只能从输出里解析，问 `$?` 等于让这个检查
   永远通过。更细的一层：`Total errors found:` 这行**只在非零时打印**，文件干净时除
   `Done processing` 外什么都不输出 —— 于是"干净"和"根本没跑"的输出长得也一样。
   因此 `run.sh` 每次先 lint 一个必定报错的对照文件，它不报错就不接受后面的"干净"结果。

## 一处 TSan 误报（此机器上）

`backpressure.cpp` 要扣住 worker，最自然的写法是 mutex + `condition_variable`。早期开发机
（g++ 11.4）的 ThreadSanitizer 会对此报 **double lock of a mutex**，紧接着报"同时被
这把锁保护着"的标志量有 data race —— 而 **`verify/evidence/probe_tsan_condvar.sh` 里那段不含服务端、
不含套接字的标准握手，报的是完全一样的两种错**。也就是说这是库/平台的性质。

处理方式不是加 suppression：那等于让代码库永久地与 sanitizer 争执。改成在原子量上轮询并带
20 秒上限 —— 要测的性质（worker 被扣住、队列没人排空）一点没变，可被误建模的构件没有了。
改完之后 TSan 配置下该用例 `rc=0`。

> 这里有一条更一般的教训：**sanitizer 报错时先做最小复现，不要先改代码**。上一节列的七条是
> "明明错了却报绿"，这一条是它的镜像 —— "明明没错却报红"。两者都能把人带到完全错误的方向。

## 一处无法断言的地方（不是缺陷）

早期开发机的内核（4.4）**不把 `SO_LINGER{on,0}` 变成 RST**：用一对裸 socket
验证过，设了零 linger 再 close，对端收到的是干净 FIN。这是机器的性质，不是服务端的。

所以 C 用例会先自己问内核一次（`kernel_honours_zero_linger()`），把结论打印出来：支持就断言 RST，
不支持就打印 `[SKIP]` 并改为断言服务端侧的证据（`parse_errors` / `aborted`）。**跳过会写明理由，
不等于通过。** 换到真正的 Linux 内核上，那条断言自动恢复生效。

## 一个概率型缺陷怎么测：case F 与插桩工具

`close_semantics` 的 F 用例（20 轮"一知道请求到了就关"）针对的窗口只有几微秒：请求已被处理，
但它产生的应答任务还没执行，此时 close 落进来会马上 park，跟在它后面的应答任务被 `closing`
拒绝。单次跑几乎必过——跑一遍看到 `0 of 20` 不代表没问题。

因此：

- **评估只能看复现率**：`bash verify/evidence/loop_close_race.sh 8 <修复前的 ref>`，
  两份构建各跑 N 遍 TSan 并统计。本机实测修复前 4/8 复现、修复后 0/8。
- **定位靠插桩不靠猜**：`python3 verify/evidence/trace_close_race.py <in> <out>` 给 header
  **副本**打上决策点日志（`SUBMIT_SEND` / `SUBMIT_CLOSE` / `TASK_SEND` / `PARK_IMMEDIATE`
  / `PARK_DEFER` / `REFUSE`），出错那轮的顺序是一条 reading-list：

```
[t] SUBMIT_SEND id=22     handler 排入应答 A
[t] SUBMIT_CLOSE id=22    应用的关闭插在 A 与 B 之间
[t] SUBMIT_SEND id=22     handler 排入应答 B
[t] TASK_SEND id=22       A 执行 → 放行
[t] PARK_IMMEDIATE id=22  关闭任务发现已无可读 → 立刻 park
[t] TASK_SEND id=22 → REFUSE  B 撞上 closing
```

前三个假设都是错的，trace 一行就给出答案。**但注意 tracing 会改变被测窗口的时序**，所以
A/B 对照必须用两份都未插桩的构建——`loop_close_race.sh` 就是这么做的。

可复用判据：判断"这条连接还欠字节吗"要看 `pending_bytes > 0`（已占额度、还没进 wbuf），
而不是 `wbuf.empty()`。handler 的应答是 `submit_send` 排的任务，从不直写 wbuf。

## 怎么给一个"不会发生的危险"做证据

有些隐患今天不可达，所以没法写一个会失败的用例——但它们才是将来某次重构之后最贵的东西。
两个已落地的处理办法：

**（一）注入：把不变量打破，让危险变成真的。**

`do_tick` 的迭代安全原本依赖"若 `fin_sent` 则必 `closing`"这条跨 5 个函数、没有注释也没有断言的
不变量。`verify/evidence/inject_fin_without_closing.py` 把 `fin_sent && !closing` 的状态直接摆到
`do_tick` 眼前——这正是任何一次只改了其中一处、漏了另一处的重构会造出来的样子。

```
bash verify/evidence/check_doTick_invariant.sh f27cfc1^
   before  AddressSanitizer: heap-use-after-free   rc=1
   after   accepted=24 closed=24 stillOpen=0       rc=0
```

两侧都注入，唯一变量是被测的 `do_tick`。**必须显式给 before 参数**：默认 HEAD 的话，修复一落地
脚本就在拿修复跟修复自己比较，还打印一个自信满满的结论。

**（二）计数：让"不可达"保持可测量，而不是停留在判断。**

`server_stats::epipe_writes` 数 drain 撞上 EPIPE 的次数。目前五种"让对端带着未读数据消失"的构造
（`verify/evidence/probe_epipe.cpp`：SO_LINGER 0、直接 close、带未读数据 close、先半关闭…）
实测都是 0。这不等于不可达，只等于"没触发成功"——计数器的意义就是有朝一日它动起来时，能让那个
差别被看见，而不是等到有人报告"连接不释放"。

注意本机内核把 `SO_LINGER{on,0}` 变成 FIN 而不是 RST（`verify/evidence/so_linger_probe.cpp`），
所以想在这里造真 RST 比看起来困难；`eof_reads=1` 则说明五种场景里对端 FIN 都被正常识别，没有读自旋。
