# Naming

The conventions this repository holds itself to. They exist because the same  
codebase currently carries three constant styles, two generations of state  
machine names, and a type hierarchy whose prefixes read backwards. The rules  
below pick one way; the last section lists the names that still deviate and  
what they become.

The guiding idea: **one concept, one spelling.** Short names are fine when the  
scope is small and the meaning is unambiguous (`c`, `wbuf`, `k_slice_max`).  
Longer, prettier names that drift from the vocabulary are not.

## Vocabulary

Use the terms in [`GLOSSARY.md`](../GLOSSARY.md) and do not invent synonyms:

- **connection** (type) / `conn_` (identifier prefix, e.g. `conn_table`,  
  `close_conn`). Not `session`, `client`, `peer_obj`.
- **reactor** for the object that runs one event loop and owns its connections.  
  Not `worker`, `loop`, `sub_reactor`.
- **accept thread** for the thread that accepts and hands off. Not `acceptor`.
- **deadline sweep** for the periodic pass, cut into **slices**. Not `timer`,  
  `scan`, `tick` (tick is the period only).
- **wbuf** / **rbuf** for a connection's write and read ring buffers; in prose,  
  "write buffer" and "read buffer".
- **server** for the object that owns reactors, the accept thread and config.  
  Not `multi_reactor_server`, `manager`.

## Case rules

| Construct                                      | Rule                                                         | Example                                                   |
| ---------------------------------------------- | ------------------------------------------------------------ | --------------------------------------------------------- |
| Namespace                                      | one `lower_snake_case` namespace, no nesting                 | `tcp_server`                                              |
| Types (`class`, `struct`, `enum class`)        | `lower_snake_case`, singular noun, no structural prefix      | `ring_buffer`, `connection`, `server`, `reactor`          |
| Functions and methods                          | `lower_snake_case`, verb phrase; event handlers `on_<event>` | `drain_wbuf_to_socket`, `on_peer_fin`, `stop_gracefully`  |
| Observer predicates                            | assert the state, no `get_` prefix                           | `empty()`, `closing()`, `writable()`                      |
| Class data members                             | `lower_snake_case` with trailing `_`                         | `cap_`, `poll_fd_`, `published_`                          |
| Public aggregate/config fields                 | plain `lower_snake_case`, no prefix or suffix                | `idle_timeout_ms`, <u>`max_connections`</u>, `fd`, `peer` |
| Local constants                                | `k_snake_case`, all lower after `k`                          | `k_slice_max`                                             |
| Protocol constants bound to the wire format    | `SCREAMING_SNAKE`                                            | `FRAME_MAGIC`, `MAX_FRAME_PAYLOAD`, `FRAME_HEADER_SIZE`   |
| Public macros (cross-TU compile-time switches) | `TCP_SERVER_SCREAMING_SNAKE`                                 | `TCP_SERVER_IO_BACKEND`, `TCP_SERVER_MAX_FRAME_PAYLOAD`   |
| Enum values                                    | `lower_snake_case`; wire-protocol values stay upper          | `send_result::not_connected`, `frame_type::DATA`          |
| Template parameters                            | short capital letter                                         | `F`, `T`                                                  |
| C++ files                                      | `lower_snake_case.h` / `.cpp`, no hyphens, no `_test` suffix | `tcp_server.h`, `verify/suites/fsm.cpp`                   |
| Documentation files                            | `kebab-case.md`                                              | `deadline-sweep.md`, `naming.md`                          |

Rules of thumb behind the table:

- **No structural prefixes in type names.** `sub_` and `multi_` describe where a  
  type sits in the current implementation, not what it is. `server` and  
  `reactor` say what they are.
- **No `get_`, no Hungarian prefixes, no `m_`.** A trailing `_` on members is  
  enough, and only non-public members get it.
- **Tight scopes may use one letter**: `i`, `k`, `n` for loops, `c` for a local  
  `connection*` whose declaration is visible. Not across a function.
- **A function name says what it does, not how**: `apply_interest`, not  
  `do_epoll_ctl_mod`.

## Length and redundancy

No hard length limit. Up to about 24 characters is normal; past that, remove
words that repeat the enclosing type or subsystem rather than truncating the
remaining words. `release_connection_buffers` only takes a `connection*`, so
`release_buffers` is enough; `conn_buf_sz` is not an improvement.

Public config fields (`max_connections_per_ip`, `max_total_buffer_bytes`), test
hook names (`fail_reactor_start_after_for_test_`) and frozen oracle names are
exempt: their length carries meaning or failure-point precision.

## Approved abbreviations

These are the abbreviations that may appear in type, field, function and file  
names. Anything else there is written out. Short names inside a local scope  
(`ev`, `ss`, `tmp`) are not covered by this table; keep them within the  
function that declares them.

| Abbreviation             | Meaning                                            |
| ------------------------ | -------------------------------------------------- |
| `conn`                   | connection (as a prefix)                           |
| `rbuf`, `wbuf`, `buf`    | read / write / generic buffer                      |
| `fd`                     | file descriptor                                    |
| `io`                     | input/output event or backend                      |
| `fsm`                    | finite state machine                               |
| `ctx`                    | context struct                                     |
| `ms`, `us`               | milliseconds, microseconds (suffix on time values) |
| `len`, `cap`, `idx`, `n` | length, capacity, index, count                     |
| `cfg`                    | local variable holding a `config` copy only        |

`sm`, `st`, `pub`, and `cfg_` as member names are not abbreviations to keep;  
they are on the rename list below.

## What not to name

- **Do not rename string literals.** Close reasons (`"peer closed"`,  
  `"hup/err"`), log text and stats key names are matched by tests and  
  operators.
- **Do not rename the wire protocol** or its constants (`FRAME_MAGIC`,  
  `MAX_FRAME_PAYLOAD`, `DATA`/`PING`/`PONG`).
- **Do not touch generated code.** `conn_state_id` enumerators such as  
  `open_act_W` come from `tools/gen_conn_fsm.cpp`.
- **Do not touch the frozen oracle** `verify/support/tcp-server-mt.prev.h`.
- **Do not leave dual names.** No `using old_name = new_name` shims: the header  
  has no released consumers, so a rename is a clean break.

## Current deviations

Targets for the rename work. Each row can land as its own mechanical commit.

| Current                                  | Target                                        |
| ---------------------------------------- | --------------------------------------------- |
| namespace `industrial`                   | namespace `tcp_server`                        |
| `include/tcp-server-mt.h`                | `include/tcp_server.h`                        |
| `multi_reactor_server`                   | `server`                                      |
| `sub_reactor`                            | `reactor`                                     |
| `kBuckets`, `kChunkTarget`, `kSlotAlign` | `k_buckets`, `k_chunk_target`, `k_slot_align` |
| `conn_machine sm;` in `connection`       | `connection_fsm fsm;`                         |
| `st_` (machine working state)            | `state_`                                      |
| `pub_` (published phase)                 | `published_`                                  |
| `cfg_` (server member)                   | `config_`                                     |
| `verify/suites/tcp_server_fsm_test.cpp`  | `verify/suites/fsm.cpp`                       |

## Applying a rename

1. A rename commit changes identifiers and nothing else: no formatting, no  
   comment rewrites, no behaviour. Subject starts with `refactor:`.
2. One category per commit (public names; constants; private members; test  
   files). Update `README.md`, `docs/` and the affected suites in the same  
   commit as the public name they mention.
3. After each commit: `git grep -w <old_name>` returns nothing outside the  
   frozen paths, the header compiles with the project warning flags, and  
   `verify/run.sh` stays green.
