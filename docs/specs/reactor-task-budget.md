# SDD: Reactor task-queue work budget

Status: implemented. Scope: `reactor::process_pending()` and the reactor loop.

## 1. Spec

### Goal

Bound the number of queued cross-thread tasks one loop iteration may run, so a
large backlog cannot starve I/O events, close callbacks, or deadline sweeps.
The read-continuation list and the sweep already have per-iteration budgets;
the task queue is the remaining unbounded loop body.

### Non-goals

- No change to queue capacities, data/control task reserve, or `send_to` /
  `close_connection` public semantics.
- No change to FIFO order between tasks, or to the close protocol.
- No new configuration knob or public API.

### Observable contracts

| ID | Given / When | Then |
|---|---|---|
| S01 | A reactor has more than `k_task_budget` queued tasks | One loop iteration runs at most `k_task_budget` tasks (connection + general batches combined); the rest stay queued for the next iteration |
| S02 | Active tasks remain after a budget stop | The next iteration resumes them before swapping in newer pending tasks; no task is dropped, duplicated, or reordered |
| S03 | Active tasks remain | The loop does not block in `epoll_wait`; it polls with `wait_ms = 0` until the active work drains |
| S04 | Queued replies are followed by a close | All replies still precede FIN; budget splits the batch across iterations without changing wire order |
| S05 | `stop()` / reactor failure with active tasks remaining | Remaining active tasks are dropped with the same cleanup/accounting rules as before |

### Invariants

| ID | Assertion |
|---|---|
| I1 | `active_conns_` is consumed before `active_tasks_` within one active batch |
| I2 | A pending batch is swapped into active only when both active cursors are at the end; `pending_tasks_depth` is decremented only at swap |
| I3 | Each active task is executed at most once; cursors never move backwards |
| I4 | A budget stop never clears the active remainder; a stop/failure does |
| I5 | Tasks from the same enqueue batch keep their original order across iterations |

## 2. Design

- Add `k_task_budget = 64`, matching the existing read-continuation budget.
- Keep `active_conns_` / `active_tasks_` plus `active_conns_pos_` /
  `active_tasks_pos_` cursors. Vectors are cleared when fully consumed.
- `process_pending()` swaps a pending batch only when no active work remains,
  then runs active connection tasks, then general tasks, decrementing one
  shared budget per task.
- Return `has_active_work()` from `process_pending()`; the loop ORs it into
  the `wait_ms = 0` condition (together with `read_head_`).
- `cleanup()` resets both cursors with the vectors.

## 3. Tasks and gates

| Gate | Task | Acceptance |
|---|---|---|
| G0 | Spec / invariants frozen (this file) | Review |
| G1 | Implement cursor + shared budget + non-blocking continuation | Compiles; targeted suites |
| G2 | Regression suite `verify/suites/task_budget.cpp` | Backlog > budget delivered in order; replies-then-close keeps all replies before FIN; second connection serviced while backlog drains |
| G3 | Full local CI and same-host perf comparison | `verify/run.sh` plain + ASan/UBSan + TSan pass; RSS/ingest/send p50/p99 within noise |

## 4. Acceptance matrix

| Case | Suite / command |
|---|---|
| V01 ordered backlog larger than budget | `task_budget` |
| V02 replies + close across budget slices | `task_budget`, `close_semantics` |
| V03 I/O progress while backlog drains | `task_budget` |
| V04 stop/cleanup with active remainder | `fault_injection`, full sanitizer run |
| V05 existing behavior | `verify/run.sh` all configurations |
| V06 performance | same-host `verify/bench` A/B vs `HEAD` |
