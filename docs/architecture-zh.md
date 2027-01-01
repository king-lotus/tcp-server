# tcp-server 架构与使用（当前实现）

对应实现：`include/tcp-server.h`。单头文件、C++17、Linux（`epoll` + `eventfd`），
无第三方依赖。本文描述的是**当前代码的实际行为**，不是设计意图；两者不一致时以
头文件里的注释和代码为准。

---

## 1. 它是什么

- 一个服务端库：接收 TCP 连接、按 8 字节帧头切分消息、把完整帧交给应用回调。
- 一个头文件就是全部交付物：复制 `include/tcp-server.h` 到你的工程即可，
  没有 `.cpp`、没有链接步骤。
- 只支持 Linux。头文件里直接 `#error`，默认 `epoll_io_backend` 依赖 `epoll` 和
  `eventfd`；就绪与唤醒通过编译期 `io_backend` policy 封装，可在包含头文件前用
  `TCP_SERVER_IO_BACKEND` 替换实现。
- 不提供：TLS、客户端实现、重连、协议版本协商、跨平台抽象。

```cpp
#include "tcp-server.h"   // -I<repo>/include -std=c++17 -pthread
tcp_server::server server(cfg);
```

---

## 2. 总体架构

### 2.1 线程与所有权

```
应用线程（任意多个）
    send_to(id, ...) / close_connection(id) / conn_ids() / stats()
              │
              │ 查 shared_ptr<connection>，再把任务投递到连接所属 reactor
              ▼
┌──────────────────────────────────────────────────────────────┐
│ server : private reactor_host                                │
│   cfg_ / stats_ / conn_shards_（16 分片） / published_slots_ │
│   handlers_（handler_pool 成员，owner = this）               │
└───────────────┬─────────────────────────────┬────────────────┘
                │ make_reactor_env()          │ round-robin (pick_reactor)
                │（每个 reactor 一份 env_）    │
                ▼                             ▼
      ┌──────────────────┐          ┌──────────────────┐
      │ reactor 0        │   ...    │ reactor N-1      │
      │ reactor_env env_ │          │ reactor_env env_ │
      │ 自己的线程        │          │ 自己的线程        │
      │ io_backend(epoll)│          │ io_backend(epoll)│
      │ eventfd 唤醒      │          │ eventfd 唤醒      │
      │ conns_（按 id）   │          │ conns_（按 id）   │
      │ 任务 + 新连接队列 │          │ 任务 + 新连接队列 │
      └────────┬─────────┘          └────────┬─────────┘
               │ 冷路径回调 env_.host        │
               ▼                             ▼
           若干 socket                   若干 socket

      ┌──────────────────────────────────────────────────┐
      │ accept 线程                                       │
      │ listen fd + backend poller/wake                   │
      │ accept4（每轮最多 256 个）→ 准入检查 → 分块交棒     │
      └──────────────────────────────────────────────────┘
```

- **一个 accept 线程 + N 个 reactor**。`config::num_reactors == 0` 时取
  `std::thread::hardware_concurrency()`，上限 `config::k_max_reactors = 64`。
- **reactor 不认识 `server`**：`server` 私有继承 `reactor_host`，在构造每个
  `reactor` 时传入 `reactor_env env_`（按值保存；详见 2.4）。reactor 通过
  `env_.run.running()` 判断宿主是否仍在运行，通过 `env_.host` 上报打开、关闭、
  失败和停止请求，代码里不出现 `server` 类型。
- **连接归属固定**：一条连接从注册到销毁只属于一个 reactor。`connection` 的非原子字段
  只由该 reactor 线程读写；应用线程只通过 `send_to` / `close_connection` 触碰
  原子字段，或通过 `conn_ids()` / `stats()` 读全局快照。
- **任务队列 + eventfd**：跨线程提交不是直接操作连接，而是把任务放进目标
  reactor 的队列，再写 eventfd 唤醒它。这保证连接状态始终由 owner 线程修改。
- **owner-thread 快速路径**：handler 本来就在连接所属 reactor 上，调用 `send_to`
  时可以直接写 wbuf，绕过全局锁、任务队列和 eventfd；只有非 owner 线程、其它
  reactor 的连接，或 wbuf 暂时没空间时才走队列。`try_send_local` 还会核对
  `expected`（调用方 `server` 地址），同进程多个 `server` 不会串用快路径。
- **可选 handler 池（`handler_pool`）**：`server` 内嵌一个
  `handler_pool handlers_{this}` 成员（不再是散在 `server` 里的若干字段）。
  `config::handler_threads > 0` 时 `start()` 通过它创建 N 条 worker，只执行
  `offload()` 提交的任务（见 4.1）。它们不属于任何 reactor，也不直接持有
  连接；任务里的 `send_to` 走队列路径回到 owner。
- **轮转分配**：`pick_reactor()` 用 `next_reactor_` 递增取模，连接均匀落到各
  reactor。`reactor_spread` 套件断言了这一点。

### 2.2 accept 线程

1. `io_backend::wait` 监听监听 fd 和 backend 自带的 wake eventfd；事件只暴露
   中性 `io_event{events, tag}`（accept 线程用 tag 区分 listener 与 wake）。
2. 每轮最多 `accept4` 256 个连接，先缓存再分发，避免新连接洪峰饿死其它 fd。
   一整轮不少于 16 条时按 16 条一组交给轮转选中的 reactor（一次加锁、一次
   `eventfd` 唤醒）；不足 16 条的回合仍逐条轮转，保持低负载下的 reactor 分散。
   遇 EAGAIN/错误/EMFILE 先分发已接受的连接，再走原有的耗尽回收与退避。
3. 监听 socket 启动时设置 `TCP_NODELAY`、`SO_KEEPALIVE`（`TCP_KEEPIDLE=30s`、
   `TCP_KEEPINTVL=10s`、`TCP_KEEPCNT=3`）。Linux 会把这些选项继承给 accepted
   socket；首个准入连接用 `getsockopt` 探测一次，若该内核不继承则回退到逐连接
   `setsockopt`（POSIX 不保证继承）。
4. 取对端地址字符串（IPv4 用 `inet_ntop` 直接格式化；IPv4-mapped 与 IPv6
   仍走 `getnameinfo`，以保留原有格式与 /64 掩码），分配递增的连接 id。
   未配置每 IP 上限时不构造 IP key。
5. 准入：`admission_ticket` 是 move-only 值对象，直接嵌在 `new_conn_task` 与
   `connection` 里，不用每连接堆分配；它用 RAII 同时计入连接数与缓冲字节
   （`rbuf_capacity + wbuf_capacity`）。超过 `max_connections`、超过
   `max_total_buffer_bytes`，或同一数字 IP 已有 `max_connections_per_ip`
   条连接时，直接 `rejected++`（后两者另计
   `buffer_budget_rejections` / `ip_rejections`）并关闭新 fd。
6. 轮转选 reactor，把 fd 所有权交给它；同一分块共享一次入队与唤醒。注册成功后
   才 `accepted++`，失败则 `rejected++`。

`accepted` 统计的是“已经注册进 reactor 的连接”，不是“accept 返回的 fd”；
准入计数与字节预占覆盖从 accept 到连接销毁的整个生命周期。缓冲由每 reactor
的 `buffer_pool` 从约 1 MiB、64 字节对齐的 slab chunk 切槽复用：元数据放在
槽位之外，槽位页在真正写入前不落盘，但预占按完整容量记账，所以
`max_total_buffer_bytes` 仍是上限。

### 2.3 reactor 主循环

每个 reactor 线程大致做这些事，顺序固定：

```
while (running_ && env_.run.running()) {
    处理本 reactor 的待读连接（最多 64 条，每条 handle_read 有预算）
    publish_stats()（把本地累加的 frames/bytes 计数发布到 env_.stats）
    io_backend::wait(..., read_head_ ? 0 : min(到下一个切片的毫秒数, tick_ms))
    处理 io_read / io_write / io_error   // io_hangup 与 io_read 同到走读路径
    flush_close_callbacks()     // 延迟的关闭回调
    process_pending()          // 任务与新连接队列，整批事件处理完后统一跑
    flush_close_callbacks()
    到切片点则 do_tick()，并在 8 ms 预算内追赶已到期的切片
}
```

`read_head_` 非空时 `io_backend::wait` 超时为 0：本 reactor 还有欠读的连接，处理完再等。
`do_tick()` 由 `sweep_cursor::next_due_ms()` 驱动：每个 `tick_ms` 开始一轮 deadline sweep，一轮被
切成多个切片，切片按计划分散在整个周期内。reactor 跟得上事件批次时，每条连接在
每个 tick 内被访问一次，期限在一个 tick 内触发；handler 批次很长、或大量连接同时
到期使单个切片超出追赶预算时，一轮扫描会跨多个 tick，期限可能晚于一个 tick。追赶
预算限制的是每轮循环多做的工作量，不是期限延迟。

### 2.4 reactor 与宿主之间的接缝（`reactor_env` / `reactor_host`）

早期 `reactor` 直接持有 `server*` 并透过它访问一切。现在拆成了三层：

| 类型 | 角色 | 生命周期与约束 |
|---|---|---|
| `reactor_settings` | 已解析的配置快照（“0 表示自动”字段已算好），按值存在 `reactor_env` 里 | 每个 reactor 在 `make_reactor_env()` 时拿到自己的快照，本次运行内固定；改配置不影响在跑的 reactor。`reactor_run_count` 也在快照里，`start()` 据此算队列上限 |
| `reactor_host` | 冷路径回调接口：`connection_opened(id, c)`（返回 `false` 拒绝并由 reactor 回滚）、`connection_closed(id)`、`reactor_failed(r)`、`stop_requested()` | `server` 私有继承并实现；测试用 fake host。`reactor_failed` 只负责通知，计数（`reactor_failures`）、隔离标记 `dead_`、是否致命（`live_reactors_` 递减到 1）都由宿主策略决定 |
| `reactor_env` | 传给 `reactor(idx, env)` 构造函数的环境包：非空 `owner`、`host` 引用、`settings` 快照、`stats` 引用、三个 handler 引用、`run_view`、`reactor_faults`、`slots` 引用 | **所有引用成员指向的对象都必须活得比 `reactor` 对象本身久**（不只是活得比 `loop()` 久）。聚合初始化不会延长临时 `std::function` 的生命周期，回调必须绑定到具名长生命周期对象 |

和 `stop()` 安全相关的机制也随之泛化为 **owner token + `callback_scope`**：

- 每个线程有一个 `thread_local const void*` 槽位（`callback_owner_slot()`）。
  reactor 的事件循环和 `handler_pool` 的 worker 在进入用户回调前用
  `callback_scope` 把自己的 `owner` 放进槽位，离开时恢复。
- `in_callback_of(owner)` 只有在 `owner != nullptr` 且与当前槽位相等时返回
  `true`。因此 `reactor_env::owner` 必须非空：传 `nullptr` 永远不会匹配任何
  回调作用域（见 `reactor_isolated` I13）。
- 在 owner 自己的回调里调用 `reactor::stop()`（`server::stop()` 同理）只会调用
  `env_.host.stop_requested()`（对 `server` 即 `request_stop()`）后返回，不会
  自 join。从外部控制线程再次调用 `stop()` 才会真正 join 并清理。
- `reactor` 可独立驱动：不创建 `server`，自己提供 `reactor_host`、`stats`、
  handler、生命周期原子量和 `admission_ticket` 即可使用全部帧/定时器/关闭能力。
  单连接交棒用 `reactor::submit_new_connection(fd, peer, id, admission)`，它在
  提交时写入 `accepted_ms = now_ms()`（批量的 accept 路径在 accept 后已写好），
  连接注册时用 `accepted_ms` 初始化 `last_recv_ms`——交棒排队耗时不会算进对端
  的空闲预算，也不会因为时间戳为 0 一上线就被空闲扫描误杀。
- 任务队列与连接队列分开放：普通跨线程任务放在 `pending_tasks_`（
  `queue_task` 是含 send/close/finish-peer-closed/drain-input/park-close 五种
  类型的 variant），新连接放在 `pending_conns_`（`new_conn_task`，避免
  move-only 句柄和 admission ticket 塞进 variant）。两个队列共用同一把
  `pending_mutex_` 和同一个容量上限（数据帧预留 64 个槽位给控制类任务）。

---

## 3. 帧协议

线上是 8 字节大端帧头 + 载荷：

| 偏移 | 长度 | 字段 | 说明 |
|---|---|---|---|
| 0 | 2 | magic | 固定 `0xEB90`，大端 |
| 2 | 2 | type | `1=DATA`、`2=PING`、`3=PONG`，大端 |
| 4 | 4 | length | 载荷字节数，大端，最大 `65536` |
| 8 | length | payload | 原始字节，服务端不解释 |

- `FRAME_HEADER_SIZE = 8`
- `MAX_FRAME_PAYLOAD = 64 * 1024`
- `MAX_FRAME_SIZE = 8 + 65536 = 65544`

服务端对帧的处理：

| 收到 | 行为 |
|---|---|
| `PING` | 自动回一个 8 字节 `PONG`（无载荷），不经过应用回调 |
| `PONG` | 直接消费，忽略 |
| `DATA` | 把载荷交给 `message_handler(id, payload, len)` |
| 未知类型 | 默认关闭连接并计入 `unknown_frame_types`；`allow_unknown_frame_types=true` 时作为 DATA 交给回调 |
| magic 错 | `parse_errors++`，中止连接（RST） |
| `length > MAX_FRAME_PAYLOAD` | `parse_errors++`，中止连接（RST） |
| 帧不完整 | 留在 `rbuf`，等下一次 `recv` |
| `rbuf` 满且帧仍不完整 | 中止连接（原因 `rbuf full with incomplete frame`） |

注意：`message_handler` 只收到载荷，**收不到 type**。默认未定义类型会被拒绝；
如果应用需要自定义 opcode，应显式打开 `allow_unknown_frame_types` 并把类型编码进
载荷。`PING` 的回 `PONG` 也受 `max_pending_bytes` 约束：预占失败时先暂停读
（见 6.4 的读侧背压），把同一帧留给恢复后重试，而不是直接中止连接。

---

## 4. 读路径

```
level-triggered io_read
  → handle_read(c)
      预算：每次最多 64 KiB / 256 帧
      recv() 直接写进 rbuf 的连续可写段
      预算用完 → schedule_read(c)（挂到 reactor 的待读链表）→ 下一轮继续
  → parse_frames(c)
      完整帧 → 分发（PING/PONG/DATA）
```

几个关键点：

- **`rbuf` 是环形缓冲，但 recv 只使用连续可写段**。环尾只剩 1 字节时就只读 1
  字节，下一次从回绕后的尾部继续；读操作从不跨环尾拆分。写路径的
  `write_span()` / `commit()` 就是为这件事存在的。
- **一次 `handle_read` 有固定预算**，所以“对端发了很多”不会让一条连接独占
  reactor；剩余输入通过 `schedule_read` 在后续轮次继续。
- **`last_recv_ms` 只在 `recv` 拿到字节时更新**，解析帧时不更新。空闲判定看的是
  “对端是否还在发字节”，不是“是否完成了一帧”。一个慢慢滴一个大帧的对端不算
  **空闲**。
- **但帧有独立的装配期限**：从当前帧的第一个字节开始计 `frame_started_at_ms`，后续
  字节不刷新它；超过 `frame_assembly_timeout_ms` 就以“frame assembly timeout”
  中止连接并计入 `frame_assembly_timeouts`。默认 `0` 表示 `5 × idle_timeout_ms`。
  这条期限解决的是“对端一直发字节、但帧永远装配不完”的 slowloris；`idle_timeout_ms`
  对它无效。
- **`frames_recv` 是批量发布的**：每个 reactor 先在本地 `frames_recv_local_` 累加，
  每轮循环（以及退出时）发布一次到共享原子量。空闲时是精确值；有流量时最多滞后
  一轮。
- **handler 默认在 reactor 线程上同步执行**。连续 payload 直接指向连接的
  `rbuf`，只有跨回绕时才复制到 reactor 的 `frame_scratch_`。两种指针都只在
  本次回调期间有效；要保留必须自己拷贝。需要把慢工作移出 reactor 时，用可选的
  handler 池（见 4.1）。

### 4.1 慢 handler 卸载（offload）

`config::handler_threads == 0`（默认）时不启动池，`offload()` 恒返回 `false`。
设为 N（上限 64）后，`start()` 调 `handlers_.start(N, handler_queue_limit)`
创建 N 个 worker（`server::start_handler_pool` 只是做了一次测试 failpoint 检查后
转发给它）。message handler 仍在 reactor 上执行，但它可以复制需要的数据，把
阻塞部分交给 `offload(conn_id, fn)`（`server::offload` 直接转发给
`handlers_.offload`）：

```cpp
cfg.handler_threads    = 4;
cfg.handler_queue_limit = 8192;   // 所有连接共享的排队上限

server.set_message_handler(
    [&server](uint64_t id, const uint8_t* data, size_t len) {
        std::vector<uint8_t> copy(data, data + len);   // payload 是借用的
        const bool accepted = server.offload(
            id, [srv = &server, id, copy = std::move(copy)] {
                const std::string reply = slow_work(copy);
                (void)srv->send_to(id, reply.data(), reply.size());
            });
        if (!accepted) {
            // 池未启用或队列已满：拒绝、关闭或自行降级处理
        }
    });
```

契约与内部结构（`handler_pool`）：

- **同一个 `conn_id` 的任务严格串行、先进先出**；不同连接的任务可以并行。
  内部用 `unordered_map<uint64_t, handler_conn>` 存每个连接的 deque，外加一条
  **侵入式 ready 链表**（`next_ready` 指针，`active` 表示正在被执行、
  `in_ready` 表示在链表上）。两者互斥保证同一连接同一时刻最多被一个 worker
  拿走，就绪的其它连接则可被不同 worker 并行取走。
- `handler_queue_limit` 是所有连接排队任务总数的上限（默认 8192，`queued_`
  原子计数）。满时或池未运行时 `offload()` 返回 `false`，任务不会入队；没有
  单独的统计计数器，由调用方按返回值处理。map 或 deque 分配抛异常时
  `offload()` 捕获并返回 `false`：新插入的空 `handler_conn` 会回滚删除，`queued_`
  只在 push 成功后才加一，不会出现“返回 false 但任务已入队”或“任务入队却不在
  ready 链表上”的情况。
- **启动、重复启动与重启**：`handler_pool::start(threads, queue_limit)` 在
  `mutex_` 下检查 `running_ || !threads_.empty()`，运行中重复调用返回 `false`
  （不会重置队列上限或叠加 worker 线程）；外部线程完整 `stop()` 后 `threads_`
  已清空，可以再次 `start()` 重启（P7）。`threads <= 0` 是空操作返回 `true`。
  启动中途线程创建抛异常时先置 `running_ = false`、解锁再 `stop()` 回收已建
  线程并返回 `false`。
- 任务在池 worker 上运行，不在 reactor 上。从 worker 调用 `send_to()` 走第 5 节
  的队列路径，仍然线程安全。worker 执行任务时包在
  `callback_scope(owner_)`（对 `server` 就是 `server*`）里：在 offload 任务里
  调用 `server.stop()` 只发出停止请求。同理，在池自己的任务里调用
  `pool.stop()` 只置停止标志并唤醒，不 join、不清 `threads_`（否则析构 joinable
  的 `std::thread` 会 `terminate`）；**后续必须由外部线程再调一次 `pool.stop()`
  完成 join 和清理，池的析构也必须发生在池线程之外**。
- 任务抛出的异常会被 worker 捕获并丢弃（`callback_scope` 由 RAII 恢复，抛异常
  也不会污染后续任务的回调身份），不会杀死池线程；这与 inline handler
  的“不要抛”契约一致，但错误不会自动上报。
- `server::stop()` 在停止 accept、停止所有 reactor 并清空分片连接表之后调用
  `handlers_.stop()`：外部线程调用的 `pool.stop()` 设置停止标志、唤醒并 join
  全部 worker、清空队列和 ready 链表（`threads_` 已空时幂等），**尚未开始**的
  任务被丢弃；已经开始的任务会先完成。因此关机时不保证已入队的 offload 任务
  一定执行，需要可靠完成的工作应在应用层确认。
- **连接关闭不会取消已入队的任务**：它们仍会执行，此时任务里的 `send_to()`
  返回 `not_connected` 或 `closed`。需要随连接取消的工作由应用自己在任务里检查。
- **没有跨路径的额外排序**：handler 在 `offload()` 之后的同步 `send_to` 与
  offload 任务里的 `send_to` 之间按实际提交时刻决定；两个 offload 任务之间才按
  提交顺序。

---

## 5. 写路径与背压

```
应用线程 / handler 调用 send_to(id, data, len)
  ├─ 校验：len <= MAX_FRAME_PAYLOAD、data、is_running()
  ├─ 当前线程是 owner reactor（handler 的常见情况）？
  │    └─ try_send_local:
  │         ├─ 在本 reactor 的 conns_ 查找（无全局锁）
  │         ├─ 未关闭、未 closing、close_requests == 0
  │         ├─ 预占 pending_bytes
  │         ├─ 直接写 8 字节头 + 载荷到 wbuf
  │         └─ arm_write → ok
  │       （wbuf 没空间或已排队 close 时回退到下面的队列路径）
  └─ 队列路径（非 owner 线程、其它 reactor、或快路径回退）：
       ├─ 查按 conn_id 分片的 conns_ 得到 shared_ptr<connection>
       ├─ 校验连接未关闭/未进入 closing
       ├─ 分配 frame = 8 字节头 + 载荷
       ├─ 预占 pending_bytes（<= max_pending_bytes）
       └─ owner->submit_send(frame)  → reactor 队列 + eventfd
reactor 线程（队列路径）
  ├─ process_pending() 取出任务
  ├─ wbuf.write(frame)
  ├─ arm_write(c)（按需打开 io_write）
  └─ handle_write → drain_wbuf
       每次最多写 write_budget_bytes
       帧的最后一个字节到达内核 → frames_sent++、bytes_sent += n
```

owner-thread 快路径是常见 echo 用的路径：它不分配 frame/task，不跨队列和
eventfd。`close_requests` 在 `submit_close()` 之前递增、入队失败时回退；成功入队
后保持非零，直到连接销毁（此时连接已经 closing 或 closed）。快路径看到非零就回退
到队列路径，所以“先 close_connection 再 send_to”仍按队列顺序落到 close 之后（因此
仍会被丢弃），并发调用 `close_connection()` 也不会互相清除请求。

非 owner 队列路径的 submission 屏障和连接表按 `conn_id` 分成 16 个 shard：发送/
关闭只锁自己的 shard，`stop()` 一次性取全部 shard 把在途调用排空。队列用 typed
task（variant）：send_task/close_task/延迟任务内联，新连接任务用 `unique_ptr`（每连接
一次），因此每帧不再分配 `std::function`；分派表由 variant 的 alternative 列表
在编译期生成（`index_sequence`），运行时仍按 variant index 查
function-pointer table。发送仍分配 frame vector，owner 快路径两者都不分配。

`send_result` 的语义：

| 值 | 含义 |
|---|---|
| `ok` | **已接受**（owner 线程直接写 wbuf，或其它线程入队），不表示已送达；关机或断连仍可能丢弃 |
| `not_connected` | 没有这个连接 id |
| `closed` | 服务已停止，或连接已关闭 / 正在关闭 |
| `too_large` | 载荷超过 `MAX_FRAME_PAYLOAD` |
| `overloaded` | 单连接 `pending_bytes` 到顶，或 reactor 队列满 / 分配失败 |
| `invalid_argument` | `data == nullptr && len > 0` |

背压有两层：

1. **单连接 `max_pending_bytes`**（默认 65544）：覆盖“还在队列里的帧 + 已在 wbuf
   里的字节”。这是软上限，超过时 `overloaded` 且 `queue_drops++`。
2. **每 reactor 任务队列上限**：`max(8192, (max_connections / reactors) * 4)`。
   满时提交被拒绝，同样计入 `queue_drops`。数据帧在距上限 64 个槽位处就停止入队，
   这 64 个槽位留给 close/drain/park/new-connection，避免回复风暴拒绝掉推进关闭
   所必需的任务。
3. **读侧水位线**：`pending_bytes` 超过 `read_high_watermark_bytes` 时，reactor
   停在帧边界、取消 `io_read`，让 TCP 对发送方施加压力；降到
   `read_low_watermark_bytes` 及以下再恢复。暂停期间跳过帧装配超时扫描，
   空闲超时仍按“最近收到字节或最近写出字节”计算。关闭请求会越过暂停，
   由 `close_input_bytes` 与 `close_linger_ms` 继续封顶。

`wbuf_capacity` 默认也是 65544，正好能放下一个最大帧。`start()` 只要求
`wbuf_capacity >= 8`；如果显式调小，最大帧的回复会以 `overloaded`/`too_large`
被拒绝——这是允许的配置，测试套件就利用这一点观察 `overloaded`。

**顺序**：同一线程连续 `send_to` 的帧保持提交顺序；多个线程并发 `send_to` 同一条
连接时，交错顺序未定义。

---

## 6. 关闭协议

关闭分两条路，线上行为不同：

### 6.1 优雅关闭（公开 API 的默认路径）

`close_connection(id)` 把请求投递给 owner reactor，然后：

1. **先服务已经到达的请求**：`drain_input_then_close()` 读取并处理已经可读的输入。
   额度 `close_input_bytes` 是**关闭请求出队那一刻 `rbuf` 里的字节数**；它按
   `handle_read` 的预算可能分多轮，关闭后新到的数据不能无限延长关闭。
   **这个额度不含内核接收缓冲里的字节。** drain 会临时恢复读取，
   `conn_state::in_round()` 标记这一轮并使其不受输出水位约束，因此它最多再从内核
   取出一个读预算（64 KiB / 256 帧）；
   关闭落定（park）之前，连接的普通读续跑可能再多服务一些，但那条路径仍受高水位
   约束；落定之后 `closing` 会解除高水位检查，后续输入仍会被解析并交给 handler
   （应答被拒），直到对端 FIN 或 `close_linger_ms`。两者都不是承诺。读侧背压暂停中的连接差距最大——
   暂停的存在就是为了把字节留在内核里。实测
   （`verify/evidence/probe_close_while_paused.cpp`）：内核里排着 4000 个请求、
   一次关闭 → 对端收到 256 个应答，然后 FIN；`frames_recv` 记到 4000，说明这些
   请求都已被解析并交给 handler，没出去的只是应答。对端能依赖的只有线上的字节数。
   这样定的理由：统计内核缓冲要 `FIONREAD`，排空它则让关闭等一个由对端控制的
   管道、只剩 `close_linger_ms` 兜底——那等于把「我们不再理这个对端」的决定权
   交给对端。
2. **排空输出**：`park_close()` 置 `closing=true`，把 wbuf 里已有的字节尽量写进
   内核；写不完就打开 `io_write`，由 `handle_write` 继续。
3. **发 FIN**：wbuf 空了以后 `shutdown(SHUT_WR)`。关闭**之前**已经排队的应答
   仍会被写出；`closing` 拒绝的是关闭之后的新提交。
4. **等对端 FIN**：继续读，直到 `recv` 返回 0（对端 FIN）。整个关闭从
   `park_close()` 起算共用 `close_linger_ms` 预算（含排空与发 FIN），到期即
   强制中止——无论 FIN 是否已经发出。
5. **销毁连接**：`teardown_closed()` → `close(fd)`，然后在安全栈帧上执行延迟的
   `conn_state_handler(false)` 和 `close_handler`。

`close_connection()` 返回 `true` 表示关闭已被接受：请求已进入 reactor 队列，或
队列已满时记录在 `close_wanted`，由 `do_tick()` 的扫描在一个 tick 内执行同样的
“先排输入、再关闭”。返回 `false` 表示这次调用无法安排关闭：没有可关闭的对象
（服务器未运行、连接未知、没有 owner），或所属 reactor 已停止接受提交（此时由
shutdown 的 cleanup 接管）。队列满与生命周期拒绝都会计入
`close_requests_dropped`（队列压力信号），但前者仍由 `do_tick()` 完成，后者由
cleanup 完成。

### 6.2 中止（内部路径）

协议错误、`hup/err`、linger 到期、帧装配超时、PONG 发不出去、reactor 被隔离
（关闭原因 `reactor failure`），以及未排空的 `stop()` 等走
`close_conn(..., graceful=false)`：设置 `SO_LINGER{1,0}`，丢弃待发数据并让内核
发 RST。对端看到的是重置，不是有序 FIN。

### 6.3 延迟回调与 `stop()`

关闭回调不是从关闭连接的栈帧里直接调用的，而是先放进 `pending_closes_`，由
`flush_close_callbacks()` 在连接引用已经释放后执行。这样回调里调用 `stop()` 是
安全的。

`stop()` 的语义：

- 幂等；重复调用或 `start()` 失败后调用都直接返回。
- 停止 accept 线程、各 reactor，清空分片连接表，`port()` 归 0。
- **它对其余连接是中止性的**：仍在关闭中的连接不再等待，由 reactor 的 cleanup
  中止。
- **从回调里调用 `stop()` 只发出停止请求**，不会 join 自己所在线程；控制线程
  必须随后再调用一次 `stop()`（或销毁 server）来完成 join。
- **不要在回调里销毁 `server`**：析构时 `stop()` 无法 join 当前
  线程，`std::thread` 析构会 `std::terminate()`。最后一个外部 owner 必须在控制
  线程的 `stop()` 返回之后再释放。
- `stop_gracefully(timeout_ms)` 是整机排空版本：先停止 accept（join 后监听套接字
  已关闭），再反复对当前连接调用 `close_connection()`，直到
  `conn_count()==0` 且没有 pending 的新连接，或 `timeout_ms` 到期；最后执行
  正常的 `stop()`。返回 `true` 只表示连接表与 admission 归零：linger 期满被强制
  中止的连接同样满足该条件，因此 `true` 不保证没有发生 RST（看
  `stats().aborted`）。`false` 表示超时仍有残留，或从回调里调用（此时只
  `request_stop()` 并返回）。必须从控制线程调用。

---

## 7. 空闲与定时器

| 配置 | 默认 | 作用 |
|---|---|---|
| `tick_ms` | 500 | deadline sweep 的周期：空闲/linger/帧装配期限由切片检查；也是 `io_backend::wait` 的基准超时 |
| `idle_timeout_ms` | 120000 | 超过这么久没收到任何字节，优雅关闭连接 |
| `frame_assembly_timeout_ms` | `0`（= 5 × `idle_timeout_ms`） | 一个帧从第一个字节到装配完成的上限；超时中止连接 |
| `close_linger_ms` | 5000 | 一次优雅关闭的总预算，从关闭被 park 起算：排空 wbuf、发 FIN、等对端 FIN；超时中止 |

- 这些超时由 deadline sweep 的切片检查，不是只在 tick 边界统一检查。reactor 跟得上
  事件批次时，实际触发最多晚一个 `tick_ms`；handler 批次很长或大量连接同时到期时，
  一轮扫描可能跨多个 tick，会晚得更多。`start()` 在 `tick_ms` 大于任一超时时打印
  警告，但不会拒绝启动。
- 空闲看的是 `max(last_recv_ms, last_drain_progress_ms)`：最后一次收到字节或成功
  向 socket 排空数据的时间，不是最后一帧完成的时间。
- 帧装配期限看的是 `frame_started_at_ms`（当前不完整帧的第一个字节），**不随后续
  字节刷新**。这是它和 `idle_timeout_ms` 的分工：空闲管“对端是否还在发”，装配期限
  管“帧是否在前进”。
- 处于 `closing` 的连接按 `close_started_at_ms` 计算 linger，优先于空闲/装配期限。

---

## 8. 配置

`server::config`：

| 字段 | 默认值 | 说明 |
|---|---|---|
| `bind_addr` | `"0.0.0.0"` | 监听地址 |
| `port` | `0` | 0 表示内核选临时端口；启动后用 `server.port()` 读回 |
| `backlog` | `1024` | `listen()` backlog，必须 > 0 |
| `reuse_port` | `false` | 是否设置 `SO_REUSEPORT`；默认关闭，重复实例会 bind 失败 |
| `num_reactors` | `0` | 0 = `hardware_concurrency()`；上限 64 |
| `max_connections` | `10000` | 准入上限，必须 > 0 |
| `max_total_buffer_bytes` | `0` | 准入缓冲字节上限；0 = `max_connections × (rbuf+wbuf)`；至少要能容纳一条连接 |
| `max_connections_per_ip` | `0` | 单个数字 IP 的最大在线连接数；0 = 不限，必须 >= 0 |
| `idle_timeout_ms` | `120000` | 空闲关闭阈值，必须 > 0 |
| `frame_assembly_timeout_ms` | `0` | 0 = `5 × idle_timeout_ms`；正数为绝对毫秒；必须 >= 0 |
| `tick_ms` | `500` | 定时器粒度，必须 > 0 |
| `stall_timeout_ms` | `0` | reactor 停滞看门狗；0 关闭，否则必须 >= `max(100, 2 × tick_ms)`（一轮循环 = `tick_ms` 的 backend wait + 循环体）；accept 线程至少每 `min(500 ms, timeout/2)` 采样一次。停滞有两个后果：计一次 `reactor_stalls` 并打日志；**新连接不再投给该 reactor**（`reactor_stall_skips`），直到它连续一个完整窗口有进展才恢复。既有连接不动，服务器不停 |
| `rbuf_capacity` | `MAX_FRAME_SIZE` (65544) | 读缓冲；必须 >= 65544 |
| `wbuf_capacity` | `MAX_FRAME_SIZE` (65544) | 写缓冲；必须 >= 8 |
| `max_pending_bytes` | `MAX_FRAME_SIZE` (65544) | 单连接待发软上限；启动时会被压到 `<= wbuf_capacity` |
| `socket_send_buffer_bytes` | `0` | accepted socket 的 `SO_SNDBUF`；0 = 保留系统默认 |
| `read_high_watermark_bytes` | `0` | 读暂停高水位；0 = 有效 `max_pending_bytes` 的 3/4 |
| `read_low_watermark_bytes` | `0` | 读恢复低水位；0 = 高水位的一半；显式值需满足 `0 < low < high <= max_pending_bytes` |
| `write_budget_bytes` | `262144` | 单次 drain 最多写多少字节，必须非 0 |
| `close_linger_ms` | `5000` | 一次优雅关闭的总预算（park 起算，含排空与等对端 FIN），必须 > 0 |
| `handler_threads` | `0` | 可选的 offload 池线程数；0 = 不启用；上限 64 |
| `handler_queue_limit` | `8192` | 所有连接共享的 offload 排队上限；启用池时必须 > 0 |

`start()` 在以下情况返回 `false`：

- 服务已经在运行/启动中/停止中；
- `rbuf_capacity < MAX_FRAME_SIZE`；
- `wbuf_capacity < FRAME_HEADER_SIZE`；
- `max_pending_bytes < FRAME_HEADER_SIZE`；
- `max_connections`、`tick_ms`、`idle_timeout_ms`、`close_linger_ms`、`backlog`
  任一 <= 0；
- `frame_assembly_timeout_ms < 0`（0 合法，表示 `5 × idle_timeout_ms`）；
- `stall_timeout_ms < 0`，或正值小于 `max(100, 2 × tick_ms)`；
- `write_budget_bytes == 0`；
- `handler_threads < 0`、`> 64`，或 `handler_threads > 0 && handler_queue_limit == 0`；
- `max_connections_per_ip < 0`；
- `max_total_buffer_bytes` 小于单条连接的 `rbuf_capacity + wbuf_capacity`；
- 读水位线不满足 `0 < low < high <= max_pending_bytes`（0 表示自动推导）；
- 监听 socket、epoll/eventfd、reactor 线程、accept 线程或 handler 池创建失败。

`start()` 成功只表示 accept 线程已经就绪且此刻没有组件失败；`port()` 只有在
`start()` 成功之后、`stop()` 之前才有意义。

---

## 9. 统计

`server.stats()` 返回 `const server_stats&`，字段都是原子量。主要计数器：

| 计数器 | 何时增加 |
|---|---|
| `accepted` | 连接在 reactor 中完成注册（不是 accept 返回时） |
| `rejected` | 超过 `max_connections` / `max_total_buffer_bytes` / `max_connections_per_ip`、注册失败，或所有 reactor 都已隔离、无人可接收 |
| `buffer_budget_rejections` | 因 `max_total_buffer_bytes` 无空余被拒 |
| `ip_rejections` | 因同一 IP 达到 `max_connections_per_ip` 被拒 |
| `buffer_bytes` | 当前被准入连接预占的缓冲字节（gauge） |
| `closed` | 连接完成销毁 |
| `frames_recv` | 解析出一个完整帧；每 reactor 本地累加，每轮发布，空闲精确、繁忙最多滞后一轮 |
| `frames_sent` | 帧的最后一个字节到达内核（不是入队时）；同样本地累加、每轮发布 |
| `bytes_recv` / `bytes_sent` | 实际 recv/send 到内核的字节数；同样本地累加、每轮发布 |
| `queue_drops` | 整帧被拒或丢失：`max_pending_bytes` 到顶、reactor 队列满，或排队任务执行时连接已销毁；控制类任务（新连接、close、续排）被同一队列拒绝也计入 |
| `bytes_dropped` | 已接受但未发出的字节：整帧被丢弃（容量不足、连接已在关闭，或排队任务执行时找不到连接），或销毁时 wbuf 中仍未发出的部分 |
| `aborted` | 强制断开（RST），不是优雅关闭 |
| `frames_dropped_on_close` | 关闭已开始后被丢弃的 PING：对端收到的是有序 FIN，不是这些 PONG |
| `parse_errors` | magic 错或长度超限 |
| `idle_timeouts` | 空闲超时触发 |
| `frame_assembly_timeouts` | 不完整帧超过 `frame_assembly_timeout_ms`（字节仍在到达） |
| `sweep_slices` | deadline sweep 已运行的切片数；连接少时每 tick 一片，连接多时把一轮扫描分摊到 tick 内。切片同时执行它选出的关闭动作，所以这是工作量计数，不是延迟保证 |
| `sweep_slice_max` | 单个切片访问过的最大连接数；分片生效时稳定在每切片上限（通常 128，`tick_ms` 槽位不足时最高 1024），与连接总数无关。它是工作量分配指标，不是停顿/延迟上界；读到 1024 说明上限生效，而不是分片失效 |
| `epoll_ctl_errors` | backend 的 `add`/`mod` 注册失败（默认后端即 `epoll_ctl` 失败） |
| `reactor_failures` | reactor 线程异常退出。该 reactor 被隔离：不再接新连接、其连接全部重置（关闭原因 `reactor failure`）；只要还有别的 reactor 存活，服务器继续服务 |
| `accept_thread_failures` | accept 线程在运行时失败（backend `wait` 返回错误或 accept 循环抛异常）。启动时的描述符建立失败由 `start()` 报告，不计入此计数器。与 reactor 失败不同，它总是致命的：没有别的线程接受连接，服务器随即停止。与 `reactor_failures` 分开计数，便于和 `reactor_stats()` 对账 |
| `reactor_stalls` | stall watchdog 发现某 reactor 超过 `stall_timeout_ms` 未完成一轮循环；每个"停滞 episode"计一次（连续一个完整窗口恢复后才算结束）；采样间隔不超过 `min(500 ms, timeout/2)`，更短的瞬态可能落在两次采样之间；只在服务器运行中采样；不停服 |
| `reactor_stall_skips` | 本该投给停滞 reactor 的新连接改投给了存活 reactor。按连接计一次，不按被跳过的 reactor 计。看门狗关闭时为 0；全部 reactor 都停滞时也为 0（此时宁可按原轮转投递，也不拒绝连接） |
| `handler_installs_refused` | `set_message_handler` / `set_conn_state_handler` / `set_close_handler` 在服务器未完全停止时被调用，或安装本身失败，handler 保持原样。reactor 线程与池 worker 无同步地读这些 `std::function`，运行中替换是数据竞争而非"重新配置" |
| `accept_errors` | `accept4` 因 fd 耗尽失败（EMFILE/ENFILE） |
| `pending_tasks_total` | 累计入队任务数 |
| `pending_tasks_depth` | 当前队列深度（gauge） |
| `eof_reads` | `recv` 返回 0 的次数（对端 FIN） |
| `close_requests_dropped` | `close_connection` 的队列投递被拒；队列满时由 `do_tick` 完成，生命周期拒绝时由 shutdown cleanup 完成（计数表示队列压力） |
| `read_pauses` | 读侧背压触发次数（`pending_bytes` 越过高位、取消 `io_read`） |
| `epipe_writes` | `sendmsg` 返回 EPIPE（预期为 0，用于验证不可达路径） |
| `close_callbacks_dropped` | 关闭回调因分配失败被丢弃（预期为 0） |
| `callback_exceptions` | 关闭侧回调抛异常（已捕获并计数，进程继续运行） |

`bytes_dropped` 中“销毁时仍未发出”的部分指 `discard_pending_output()` 释放的 wbuf；
整帧被拒（容量不足、连接已在关闭、排队任务执行时连接已销毁）同样计入该计数器。
`cleanup()` 关停时队列里剩余的 `send_task` 不计入 `bytes_dropped` / `queue_drops`：
它们预占的 `pending_bytes` 随连接一起销毁，不会泄漏；此刻已没有连接可供计数归属。

四个流量计数器（`frames_recv`、`frames_sent`、`bytes_recv`、`bytes_sent`）都是
“每 reactor 本地累加 + 每轮循环发布一次”：空闲时精确，有流量时最多滞后一轮。
`server_stats` 的热计数器按 64 字节隔离，避免不同 reactor 更新不同计数器时的
false sharing；同一个计数器（例如 `frames_sent`）仍由多个 reactor 更新，但频率
从每帧降到每轮一次。

### 9.1 reactor 隔离（quarantine）

单个 reactor 的循环因异常或 backend `wait` 失败退出时，它把自己标记为 dead，
`reactor_failures` 加一，但**不会**立即让服务器失效。`live_reactors_` 是一个
原子计数，在任何 reactor 线程启动前就被设为整组 reactor 的数量（某个
`start()` 拒绝则减一）；只要它还大于零，`is_running()` 保持为真：
accept 线程每轮调用
`reap_dead_reactors()` 把这个 reactor `join` 掉、关闭它的 backend poller/wake fd，
`pick_reactor()` 跳过它，因此它不再接新连接；它原有的连接在退出前的
`cleanup("reactor failure")` 中全部以 RST 重置。最后一个存活 reactor 失败
（`live_reactors_` 的递减返回 1）或 accept 线程失败时，才会调用 `fail()`，
`is_running()` 转假。判断“最后一个”只使用这一个原子计数的返回值，不通过扫描
各 reactor 的标志位——后者在弱内存模型下是可与“标记 dead”重排的 Dekker 竞争。

---

## 10. 使用方法

### 10.1 集成

```bash
# 只需要头文件和两个编译选项
g++ -std=c++17 -O2 -pthread -I<repo>/include your_server.cpp -o your_server
```

单头文件已经包含全部实现；不要把它再拆成 `.cpp`（`inline` 定义就是为此）。

### 10.2 最小可运行服务器

```cpp
#include "tcp-server.h"

#include <cstdio>
#include <string>

int main() {
    tcp_server::server::config cfg;
    cfg.bind_addr       = "0.0.0.0";
    cfg.port           = 9000;   // 0 = 内核选端口，启动后读 server.port()
    cfg.num_reactors    = 0;      // 0 = hardware_concurrency()
    cfg.max_connections = 10000;

    tcp_server::server server(cfg);

    // 连接建立/关闭。false 回调是延迟执行的，可以安全地调用 stop()。
    server.set_conn_state_handler(
        [](uint64_t id, const std::string& peer, bool connected) {
            std::printf("conn %llu %s %s\n",
                        static_cast<unsigned long long>(id), peer.c_str(),
                        connected ? "opened" : "closed");
        });

    // 收到 DATA（以及任何非 PING/PONG 帧）的载荷。运行在 owner 线程上。
    server.set_message_handler(
        [&server](uint64_t id, const uint8_t* data, size_t len) {
            // 回显。ok 只表示入队，不表示已送达。
            const tcp_server::send_result r = server.send_to(id, data, len);
            if (r != tcp_server::send_result::ok) {
                // not_connected / closed / too_large / overloaded /
                // invalid_argument：按业务决定记录或断开。
            }
        });

    // 关闭原因。peer 和 reason 只在回调期间有效。
    server.set_close_handler(
        [](uint64_t id, const std::string& peer, const char* reason) {
            std::printf("close %llu %s: %s\n",
                        static_cast<unsigned long long>(id), peer.c_str(),
                        reason);
        });

    if (!server.start()) {
        std::fprintf(stderr, "start failed (check config)\n");
        return 1;
    }
    std::printf("listening on %u\n", server.port());

    // 真实程序在这里跑自己的事件循环、信号处理或控制线程；
    // 退出时由控制线程调用 server.stop()。
    // wait() 只是每 200ms 轮询 is_running() 的便捷方法。
    server.wait();
    return 0;
}
```

### 10.3 回调契约

- **在 `start()` 之前安装**，运行期间不要替换（没有同步保护）。
- 回调在多个 reactor 线程上并发执行，必须自己保证线程安全。
- **不要抛异常**。message handler 与 conn-state handler 的 open 转换抛出的异常会被
  捕获并丢弃（R8-2 / R9-2）。关闭侧回调（conn-state `false` 与 `close_handler`）抛出
  的异常同样逐个捕获并计入 `callback_exceptions`，不会终止进程，另一回调仍会执行。
  这些路径都不计入 `reactor_failures`。
- **不要让回调阻塞**。回调在 owner reactor 线程上同步执行；一次慢调用（数据库、
  磁盘、锁、同步 RPC）会拖住该 reactor 上的所有连接，表现为其它连接的 PONG/应答
  延迟、空闲超时和尾延迟上升。需要阻塞工作时，用 `offload()`（需
  `handler_threads > 0`）或应用自己的线程池；两者都要保持同一连接的消息顺序。
  `offload()` 已经保证同一 `conn_id` 串行，见 4.1。
- `payload`、`peer`、`reason` 都是借用，只在本次回调期间有效；要保留就拷贝。
- 回调里可以调用 `send_to()`、`close_connection()`、`conn_ids()`、
  `stats()`。
- 回调里可以调用 `stop()`，但它只发出停止请求；控制线程必须随后完成 join。
- **不要在回调里销毁 server**（见 6.3）。

### 10.4 发送与关闭

```cpp
// 任意线程可调用。ok 表示已接受：owner 线程直接写 wbuf，其它线程入队。
tcp_server::send_result r = server.send_to(id, reply.data(), reply.size());

// 优雅关闭：先送完已排队的回复，再 FIN。
// true = 请求到达 reactor 队列；false = 没送到，连接仍然活着。
bool queued = server.close_connection(id);

// 整机优雅关闭：停止 accept、逐连接 close，最多等 timeout_ms。
// true = 连接表与 admission 归零（linger 期满被中止也满足，故不保证未被 RST）；
// false = 超时仍有残留，或在回调中调用（此时仅请求停止并返回）。
bool drained = server.stop_gracefully(3000);

// 可选的慢 handler 卸载；需要 cfg.handler_threads > 0。
// true = 已入队；false = 池未启用或全局排队上限已满。
bool accepted = server.offload(id, [id, &server] {
    // 不在 reactor 线程上；同一连接的 offload 任务串行执行。
    const std::string reply = slow_work();
    (void)server.send_to(id, reply.data(), reply.size());
});
```

### 10.5 客户端侧

服务端只负责帧的收发，客户端可以按第 3 节的协议自己实现。下面是最小发送/接收
参考；测试里的完整实现见 `verify/support/harness.h` 的 `harness::peer`。

```cpp
#include "tcp-server.h"

#include <cerrno>
#include <cstring>
#include <vector>

bool read_all(int fd, void* buf, size_t len) {
    auto* p = static_cast<uint8_t*>(buf);
    while (len > 0) {
        ssize_t n = ::recv(fd, p, len, 0);
        if (n == 0) return false;                 // 对端 FIN
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        p += n;
        len -= static_cast<size_t>(n);
    }
    return true;
}

bool send_frame(int fd, tcp_server::frame_type type,
               const void* payload, size_t len) {
    if (len > tcp_server::MAX_FRAME_PAYLOAD) return false;
    std::vector<uint8_t> frame(tcp_server::FRAME_HEADER_SIZE + len);
    tcp_server::encode_frame_into(frame.data(), type, payload, len);
    size_t off = 0;
    while (off < frame.size()) {
        ssize_t n = ::send(fd, frame.data() + off, frame.size() - off, 0);
        if (n <= 0) return false;
        off += static_cast<size_t>(n);
    }
    return true;
}

bool recv_frame(int fd, tcp_server::frame_type* type,
               std::vector<uint8_t>* payload) {
    uint8_t hdr[tcp_server::FRAME_HEADER_SIZE];
    if (!read_all(fd, hdr, sizeof hdr)) return false;

    const uint16_t magic = (static_cast<uint16_t>(hdr[0]) << 8) | hdr[1];
    if (magic != tcp_server::FRAME_MAGIC) return false;

    *type = static_cast<tcp_server::frame_type>(
        (static_cast<uint16_t>(hdr[2]) << 8) | hdr[3]);
    const uint32_t len = (static_cast<uint32_t>(hdr[4]) << 24)
                       | (static_cast<uint32_t>(hdr[5]) << 16)
                       | (static_cast<uint32_t>(hdr[6]) << 8)
                       |  static_cast<uint32_t>(hdr[7]);
    if (len > tcp_server::MAX_FRAME_PAYLOAD) return false;

    payload->resize(len);
    return read_all(fd, payload->data(), len);
}
```

---

## 11. 构建与验证

### 11.1 运行套件

```bash
bash verify/run.sh                               # plain 配置
ENABLE_ASAN=1 ENABLE_TSAN=1 bash verify/run.sh   # 三种配置全跑
```

套件二进制列表与每配置的运行次数以 `verify/run.sh` 为准（`close_semantics` 和
`reactor_spread` 各多跑一次不同 reactor 数），三种配置 `{plain, asan+ubsan, tsan}`。
plain 每次运行由 `timeout 180` 兜底，sanitizer 配置为 300 秒；非零退出即失败。

### 11.2 CMake

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
```

CTest 项与 `run.sh` 的运行矩阵一一对应（数量同样以 `CMakeLists.txt` 为准，不在文档写死）。

`-DTCP_SANITIZE=address,undefined` 或 `-DTCP_SANITIZE=thread` 切换 sanitizer；
`-DTCP_BUILD_BENCH=ON` 打开七个 benchmark。

### 11.3 cpplint

```bash
python3 -m cpplint include/tcp-server.h
```

`CPPLINT.cfg` 固定 80 列，并过滤掉不适用于本仓库的 `legal/copyright`。

### 11.4 套件各自负责什么

| 套件 | 断言 |
|---|---|
| `close_semantics` | 线上可见的关闭行为：FIN vs RST、关闭时未读请求、计数闭合 |
| `idle_semantics` | 空闲按字节而不是按帧判断 |
| `ping_pong` | PING/PONG、关闭途中到达的 PING |
| `send_results` | `send_result` 每个值、`accept_errors`、关闭中发送、offload 串行且不阻塞 reactor |
| `backpressure` | 广播时的队列上限与 `queue_drops` |
| `fault_injection` | reactor/accept 线程异常后的恢复（故障开关是私有成员，经 `tcp_server::test_access` 扳动） |
| `reactor_spread` | 轮转分配确实把连接分到不同 reactor |
| `config_budget` | 默认缓冲区预算、`buffer_pool` slab 槽位复用、`ring_buffer` 就地写 API、新配置的校验 |
| `watermark` | 读侧背压：暂停/恢复、关闭覆盖暂停、帧装配超时豁免 |
| `hardening` | id 不复用、回调异常隔离、字节预算、每 IP 上限、`SO_REUSEPORT` 开关 |
| `harness_selftest` | 测试 harness 自身 |
| `reactor_isolated` | 不创建 `server`，用 fake `reactor_host` 驱动真实 `reactor`（I1–I13）：回显与计数、`submit_send`、PING、优雅关闭与对端断开、失败上报宿主并 RST、回调内 `stop()` 只请求宿主停止、`run` 标志结束循环不记失败、`reactor_settings`（未知帧类型等）生效、`connection_opened` 拒绝时回滚、shutdown teardown 回调里 `stop()`、单连接交棒空闲时钟、空 `owner` 不匹配回调作用域 |
| `handler_pool` | `handler_pool` 单独测试及经 `server` 测试（P1–P10、S1–S2）：按连接串行与跨连接并行、有界队列、`stop()` 丢弃未开始任务且幂等、未启动池返回 false、worker 在 owner 的 `callback_scope` 中运行、任务抛异常不杀死 worker 且不污染后续回调身份、停止后可重启、运行中重复 `start` 拒绝、worker 内自 `stop()` 由外部 join、并发 `offload` 与 `stop()` 竞跑；经 `server` 转发与无池返回 false |
| `settings_snapshot` | `reactor_settings` 快照经 `server` 到达 reactor（T1–T5）：`frame_assembly_timeout_ms = 0` 解析为 5 倍空闲期、显式装配超时被遵守、`idle_timeout_ms`/`tick_ms` 进入扫描、`allow_unknown_frame_types` 与 `max_pending_bytes` 从快照生效 |

`verify/evidence/` 下的一次性探针不属于常驻套件，不接入 runner。

---

## 12. 容量与性能（当前机器上的参考值）

- 每连接按容量预占约 **129 KB**（`rbuf` 65544 + `wbuf` 65544）。缓冲按
  reactor 从约 1 MiB、64 字节对齐的 slab chunk 中切出槽位复用，元数据不写入
  槽位页；槽位页在真正读写前不落盘（此前每连接 `new uint8_t[]` 时 200 条空闲
  连接实测约 **9 KB/连接**）。默认 `max_connections = 10000` 的预占上限约
  **1.3 GB**，可用 `max_total_buffer_bytes` 收紧。
- 最大帧 **64 KiB + 8 字节头**。
- 在开发 VM 上，4 KB 批量 ingest 约 **2.8 GB/s**，占用 8 核中的约 0.83 核；
  这些数字依赖机器、内核和编译选项，不是承诺。
- 发送 echo（owner-thread 快路径，`bench_send` 多客户端）：1/1 p50 35us /
  p99 63us；2/2 p50 17us / p99 56us；4/4 p50 26us / p99 70us。VM 8 vCPU，
  每客户端 2 万条，10 次中位数；延迟受调度影响，不是承诺。
- 非 owner 队列路径（`-DTCP_SERVER_NO_SEND_FASTPATH`）分片锁前后：2/2
  p50 18.4→13.9us、p99 62.1→41.4us、吞吐 92k→131k/s；1/1 与 4/4 在噪声内。
  该路径仍每帧分配 frame buffer；任务本身已在队列内联。
- typed task 与 `std::function` 的 10 次 A/B：1/1 与 2/2 基本持平或略好
  （2/2 130.8k vs 118.6k/s），4/4 在噪声内偏慢（102k vs 110k/s）；主要收益是
  去掉每帧 `std::function` 分配，不是延迟。
- typed task 的分派用 function-pointer table（由 variant 的 alternative 列表在
  编译期生成）；与 switch 的 10 次 A/B 基本持平或略好（4/4 108.4k vs
  104.5k/s，p99 77.6 vs 81.7us）。
- 读路径已经不是瓶颈；剩余差异主要在 kernel 和测试客户端。

---

## 13. 已知边界与注意事项

- **Linux only**：`epoll`、`eventfd`、`accept4`、`SO_LINGER` 的行为都按 Linux
  实现。
- **`send_to` 的 `ok` 不是送达确认**。它只表示帧已被接受（owner 线程写入
  wbuf，或其它线程入队）；关机、断连、关闭中的连接都可能让它最终没有发出。
- **非 owner 发送仍每帧分配 frame buffer**：队列路径的 typed task 不再分配
  `std::function`，但帧本身的 vector 仍分配；owner reactor 上的 handler 快路径
  两者都不分配。性能敏感且从非 owner 线程发送时，优先把发送放在 handler 里。
- **`stop()` 是立即中止**：它不等待在途回复；需要零丢失退出时用
  `stop_gracefully(timeout_ms)`，并给 `close_linger_ms` 留出时间。
- **优雅关闭可能被已有积压延迟**，但只服务关闭时已经缓冲的输入；新到的数据不能
  无限延长关闭，最终由 `close_linger_ms` 兜底。
- **空闲超时看字节，但帧有独立的装配期限**：一个持续发送但永远不发完一帧的
  对端不会因空闲被回收；`frame_assembly_timeout_ms`（默认 5 × `idle_timeout_ms`）
  会中止它并计入 `frame_assembly_timeouts`。读侧背压暂停期间该期限不扫描
  （不读是本地输出积压，不是对端 dribble）；恢复读时重新计时。
  暂停期间对端 FIN 不会产生事件，要等恢复读或空闲回收；
  对端 RST 仍以 `io_error` 立即中止。`rbuf_capacity` 和 TCP keepalive 仍是
  内存/死连接的第二道约束。如果合法客户端需要更久来装配一个最大帧，应显式调大
  该值。
- **handler 不能抛异常**，也不能在回调里销毁 server。
- **offload 池是可选的**：`handler_threads == 0` 时 `offload()` 恒返回 `false`；
  `handler_queue_limit` 是全局排队上限，满时任务不入队。`stop()` 会丢弃尚未开始的
  offload 任务，任务异常也被吞掉；需要可观测性或可靠完成时由应用层保证。
- **`max_pending_bytes` 是软上限**：并发 `send_to` 与 PONG 预占同时发生时，可能
  短暂看到略旧的值；代价是多拒一帧，不是正确性问题。
- **`wbuf_capacity` 可以小于 `MAX_FRAME_SIZE`**，但此时最大帧的回复会被拒绝。
  默认值故意取在帧上限。
- **没有 TLS、没有客户端库、没有重连/心跳以外的应用层协议**。PING/PONG 是传输层
  保活，不携带应用语义。
- 统计计数器是原子量，但**不是同一时刻的一致快照**；需要精确对账时按增量读，
  或在空闲时读。
