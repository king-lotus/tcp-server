#!/usr/bin/env python3
"""G6 shutdown and rollback drill harness (stdlib Python 3 only).

Per drill (run in sequence on one fixed loopback TCP port):
1. Start H server (require_uring + io_uring_rx + io_uring_tx) and active
   closed-loop echo client load (32 conns, payload 56 B).
2. Synchronize a tight external TCP connect probe thread to start AT the
   moment runner sends SIGTERM to the server process.
3. Record separately (all CLOCK_MONOTONIC):
   - stop_accept_ms: SIGTERM sent -> first external TCP connect_ex != 0
     (plus server-side t_sig_recv_ns for exact signal-delivery breakdown and
     post-refusal reopen_count over 20 ms).
   - graceful_stop_ms: server t_stop_call_ns -> t_stop_return_ns, and
     drain_after_accept_closed_ms from first refusal to stop_gracefully return.
   - process_exit_ms: SIGTERM sent -> subprocess waitpid return.
   - In-process resource release before exit: conns==0, buffer_bytes==0,
     live_rings==0, ring opens==closes (fd_at_exit is also recorded).
4. Rollback drill: immediately start the SEPARATE zero-dependency E artifact
   (--e-server-bin, policy epoll) on the SAME port and verify real closed-loop
   echo with 0 wrong frames, 0 timeouts and 0 connect/io errors.

Also runs non-root EMFILE / RLIMIT_NOFILE checks on the real production binary
with zero library test hooks. For each child via preexec_fn (parent limits and
fds untouched, no sudo, no sysctl):
- set child RLIMIT_NOFILE soft=hard=lim (hard lowered in child too so the
  library's warn_fd_ceiling cannot raise soft away);
- pre-open `filler` inheritable /dev/null descriptors to raise open-fd pressure.
With max_connections=32 and 4 reactors, the scan finds a (lim, filler) pair
where ring precheck genuinely hits kernel EMFILE (raw_errno=24) and, after ring
teardown, E resource recheck still fits: "auto" must fall back with
reason="fallback_e", raw_errno=24 and serve real echo, and "require_uring" at
the identical (lim, filler) must refuse with reason="strict_refused", errno=24
and port==0 (exit code 3).

Short smoke runs (--drills < 10 or non-H load settings) are labelled
authoritative=false and gate_verdict=non_authoritative_smoke.
"""

import argparse
import errno
import json
import os
import resource
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time

BACKEND_ARGS = {
    "H": ["--policy", "require_uring", "--rx", "1", "--tx", "1"],
    "E": ["--policy", "epoll", "--rx", "0", "--tx", "0"],
}


def read_jsonl(path):
    out = []
    if not os.path.exists(path):
        return out
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
    return out


def wait_server_start(stats_path, proc, timeout_s=30):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        for obj in read_jsonl(stats_path):
            if obj.get("type") == "start":
                return obj
        if proc.poll() is not None:
            raise RuntimeError(f"server exited early rc={proc.returncode}")
        time.sleep(0.05)
    raise RuntimeError("server start timeout")


def find_free_port():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def ldd_has_liburing(path):
    out = subprocess.check_output(["ldd", path], text=True)
    return "liburing" in out


def run_echo_probe(client_bin, port, conns, duration_ms, d, tag):
    summary_path = os.path.join(d, f"{tag}_summary.json")
    cmd = [
        client_bin, "--mode", "closed", "--host", "127.0.0.1",
        "--port", str(port), "--conns", str(conns), "--payload", "56",
        "--warmup-ms", "100", "--duration-ms", str(duration_ms),
        "--max-rtt-samples", "50000", "--summary", summary_path,
    ]
    with open(os.path.join(d, f"{tag}.log"), "w", encoding="utf-8") as lf:
        subprocess.call(cmd, stdout=lf, stderr=subprocess.STDOUT, timeout=60)
    with open(summary_path, "r", encoding="utf-8") as f:
        return json.load(f)


def run_one_drill(a, idx, port, root_dir):
    d = os.path.join(root_dir, f"drill_{idx:02d}")
    os.makedirs(d, exist_ok=True)
    stats_path = os.path.join(d, "h_server_stats.jsonl")
    hcmd = [
        a.h_server_bin, "--bind", "127.0.0.1", "--port", str(port),
    ] + BACKEND_ARGS["H"] + [
        "--reactors", str(a.reactors), "--max-conn", "4096",
        "--stats-ms", "200", "--drain-ms", str(a.drain_ms),
        "--stats-file", stats_path,
    ]
    slog = open(os.path.join(d, "h_server.log"), "w", encoding="utf-8")
    sproc = subprocess.Popen(hcmd, stdout=slog, stderr=slog)
    try:
        sstart = wait_server_start(stats_path, sproc)
        if sstart["effective"] != "H":
            raise RuntimeError(f"expected H server, got {sstart['effective']}")
        # Start background echo client load (long window; stopped via SIGTERM).
        load_summary = os.path.join(d, "load_summary.json")
        lcmd = [
            a.client_bin, "--mode", "closed", "--host", "127.0.0.1",
            "--port", str(sstart["port"]), "--conns", "32",
            "--payload", "56", "--warmup-ms", "500",
            "--duration-ms", "120000", "--max-rtt-samples", "100000",
            "--summary", load_summary,
        ]
        llog = open(os.path.join(d, "load_client.log"), "w", encoding="utf-8")
        lproc = subprocess.Popen(lcmd, stdout=llog, stderr=llog)
        time.sleep(1.0)  # ensure measurement load established

        first_refused_ns = None
        reopen_count = 0
        stop_probing = threading.Event()

        def probe_loop():
            nonlocal first_refused_ns, reopen_count
            while not stop_probing.is_set():
                s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                s.settimeout(0.5)
                rc = s.connect_ex(("127.0.0.1", sstart["port"]))
                s.close()
                if rc != 0 and first_refused_ns is None:
                    first_refused_ns = time.monotonic_ns()
                    break
                time.sleep(0.0005)

        t_start_evt = threading.Event()
        t_ready_evt = threading.Event()

        def coordinated_probe():
            t_ready_evt.set()
            t_start_evt.wait()
            probe_loop()
            # After first refusal, verify port stays closed for 20 ms.
            if first_refused_ns is not None:
                end_check = time.monotonic_ns() + 20_000_000
                while time.monotonic_ns() < end_check:
                    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                    rc = s.connect_ex(("127.0.0.1", sstart["port"]))
                    s.close()
                    if rc == 0:
                        reopen_count += 1
                    time.sleep(0.001)

        th = threading.Thread(target=coordinated_probe)
        th.start()
        t_ready_evt.wait(timeout=2)

        t_sig_sent_ns = time.monotonic_ns()
        t_start_evt.set()
        sproc.send_signal(signal.SIGTERM)
        # Quiesce load generation at the same moment for a normal shutdown
        # drill so client peers close sockets instead of flooding graceful
        # close until the drain deadline.
        lproc.send_signal(signal.SIGTERM)
        th.join(timeout=10)

        t_exit_ns = time.monotonic_ns()
        while sproc.poll() is None:
            time.sleep(0.001)
            t_exit_ns = time.monotonic_ns()
        sproc.wait(timeout=10)

        try:
            lproc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            lproc.kill()
            lproc.wait(timeout=5)
        llog.close()

        srv_all = read_jsonl(stats_path)
        finals = [o for o in srv_all if o.get("type") == "final"]
        fin = finals[-1] if finals else {}
        if first_refused_ns is None:
            stop_accept_ms = None
            drain_after_ms = None
            from_recv_ms = None
        else:
            stop_accept_ms = (first_refused_ns - t_sig_sent_ns) / 1e6
            drain_after_ms = (fin.get("t_stop_return_ns", 0) -
                              first_refused_ns) / 1e6
            from_recv_ms = (first_refused_ns - fin.get("t_sig_recv_ns", 0)) / 1e6
        graceful_ms = (fin.get("t_stop_return_ns", 0) -
                       fin.get("t_stop_call_ns", 0)) / 1e6
        process_exit_ms = (t_exit_ns - t_sig_sent_ns) / 1e6
        pre_exit_clean = (
            fin.get("conns") == 0 and fin.get("buffer_bytes") == 0 and
            fin.get("live_rings") == 0 and
            fin.get("opens") == fin.get("closes") and fin.get("drained") == 1)
        timing_sane = (stop_accept_ms is not None and stop_accept_ms >= 0 and
                       stop_accept_ms <= 5000 and reopen_count == 0 and
                       process_exit_ms <= (a.drain_ms + 5000))

        h_shutdown_ok = (sproc.returncode == 0 and pre_exit_clean and
                         timing_sane and stop_accept_ms is not None)

        # Rollback: immediately start separate E-only artifact on same port.
        er_stats = os.path.join(d, "e_rollback_stats.jsonl")
        ecmd = [
            a.e_server_bin, "--bind", "127.0.0.1", "--port", str(port),
        ] + BACKEND_ARGS["E"] + [
            "--reactors", str(a.reactors), "--max-conn", "4096",
            "--stats-ms", "200", "--drain-ms", str(a.drain_ms),
            "--stats-file", er_stats,
        ]
        elog = open(os.path.join(d, "e_rollback.log"), "w", encoding="utf-8")
        eproc = subprocess.Popen(ecmd, stdout=elog, stderr=elog)
        rollback_ok = False
        rollback_detail = {}
        try:
            estart = wait_server_start(er_stats, eproc)
            cs = run_echo_probe(a.client_bin, port, 8, 1500, d, "rollback_echo")
            rollback_ok = (
                estart["effective"] == "E" and estart["port"] == port and
                cs["ok_frames"] > 0 and cs["wrong_frames"] == 0 and
                cs["timeouts"] == 0 and cs["connect_errors"] == 0 and
                cs["io_errors"] == 0)
            rollback_detail = {
                "e_eff": estart["effective"],
                "e_reason": estart["reason"],
                "echo_ok_frames": cs["ok_frames"],
                "wrong_frames": cs["wrong_frames"],
                "timeouts": cs["timeouts"],
            }
        finally:
            if eproc.poll() is None:
                eproc.send_signal(signal.SIGTERM)
            try:
                eproc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                eproc.kill()
                eproc.wait(timeout=10)
            elog.close()
        rollback_ok = rollback_ok and eproc.returncode == 0

        res = {
            "drill": idx,
            "stop_accept_ms": stop_accept_ms,
            "stop_accept_from_sig_recv_ms": from_recv_ms,
            "graceful_stop_ms": graceful_ms,
            "drain_after_accept_closed_ms": drain_after_ms,
            "process_exit_ms": process_exit_ms,
            "reopen_count_after_refusal": reopen_count,
            "h_server_rc": sproc.returncode,
            "pre_exit_clean": pre_exit_clean,
            "h_final": {
                "conns": fin.get("conns"),
                "buffer_bytes": fin.get("buffer_bytes"),
                "live_rings": fin.get("live_rings"),
                "opens": fin.get("opens"), "closes": fin.get("closes"),
                "fd_at_exit": fin.get("fd_at_exit"),
                "aborted": fin.get("aborted"),
            },
            "h_shutdown_ok": h_shutdown_ok,
            "rollback_ok": rollback_ok,
            "rollback_detail": rollback_detail,
        }
        with open(os.path.join(d, "drill_result.json"), "w",
                  encoding="utf-8") as f:
            json.dump(res, f, indent=2)
        return res
    finally:
        slog.close()
        if sproc.poll() is None:
            sproc.kill()
            sproc.wait(timeout=10)


def run_emfile_probe_once(a, root_dir, tag, policy, lim, filler, reactors=4,
                          probe_echo=True):
    """Run one child with child-only RLIMIT (soft=hard=lim) + filler fds.

    Filler fds are opened in the parent and passed via pass_fds because CPython
    runs preexec_fn BEFORE _close_open_fds (fds opened inside preexec_fn would
    be closed before exec). Parent closes its copies immediately after Popen.
    """
    d = os.path.join(root_dir, tag)
    if os.path.exists(d):
        shutil.rmtree(d)
    os.makedirs(d, exist_ok=True)
    stats_path = os.path.join(d, "stats.jsonl")
    parent_hard = resource.getrlimit(resource.RLIMIT_NOFILE)[1]
    cmd = [
        a.h_server_bin, "--bind", "127.0.0.1", "--port", "0",
        "--policy", policy, "--rx", "0" if policy == "epoll" else "1",
        "--tx", "0" if policy == "epoll" else "1",
        "--reactors", str(reactors), "--max-conn", "32",
        "--stats-ms", "500", "--drain-ms", "5000",
        "--stats-file", stats_path,
    ]

    def preexec():
        resource.setrlimit(resource.RLIMIT_NOFILE, (lim, lim))

    parent_fds = [os.open("/dev/null", os.O_RDONLY) for _ in range(filler)]
    slog = open(os.path.join(d, "server.log"), "w", encoding="utf-8")
    try:
        proc = subprocess.Popen(cmd, stdout=slog, stderr=slog,
                                preexec_fn=preexec, pass_fds=tuple(parent_fds))
    finally:
        for fd in parent_fds:
            os.close(fd)
        parent_fds = []
    start_obj = None
    failed_obj = None
    try:
        deadline = time.time() + 20
        while time.time() < deadline:
            for obj in read_jsonl(stats_path):
                if obj.get("type") == "start":
                    start_obj = obj
                elif obj.get("type") == "start_failed":
                    failed_obj = obj
            if start_obj or failed_obj or proc.poll() is not None:
                break
            time.sleep(0.05)
        if start_obj is not None and not probe_echo:
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
            proc.wait(timeout=20)
            return {"policy": policy, "started": True,
                    "effective": start_obj["effective"],
                    "reason": start_obj["reason"],
                    "raw_errno": start_obj.get("raw_errno"),
                    "pass": False}
        if start_obj is not None:
            time.sleep(0.3)
            cs = run_echo_probe(a.client_bin, start_obj["port"], 4, 800, d,
                                "emfile_echo")
            probe_ok = (cs["ok_frames"] > 0 and cs["wrong_frames"] == 0 and
                        cs["timeouts"] == 0 and cs["io_errors"] == 0 and
                        cs["connect_errors"] == 0)
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
            proc.wait(timeout=30)
            ok = (policy == "auto" and proc.returncode == 0 and
                  start_obj["effective"] == "E" and
                  start_obj["reason"] == "fallback_e" and
                  start_obj.get("raw_errno") == errno.EMFILE and probe_ok)
            return {"policy": policy, "child_nofile_soft_hard": lim,
                    "parent_hard_nofile": parent_hard, "filler_fds": filler,
                    "started": True, "effective": start_obj["effective"],
                    "reason": start_obj["reason"],
                    "stage": start_obj.get("stage"),
                    "raw_errno": start_obj.get("raw_errno"),
                    "fd_before_traffic": start_obj.get("fd_before_traffic"),
                    "echo_ok": probe_ok, "server_rc": proc.returncode,
                    "pass": bool(ok)}
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=20)
        reason = failed_obj.get("reason") if failed_obj else None
        stage = failed_obj.get("stage") if failed_obj else None
        err_no = failed_obj.get("errno") if failed_obj else None
        sport = failed_obj.get("port") if failed_obj else -1
        ok = (policy == "require_uring" and failed_obj is not None and
              proc.returncode == 3 and not start_obj and sport == 0 and
              reason == "strict_refused" and err_no == errno.EMFILE)
        return {"policy": policy, "child_nofile_soft_hard": lim,
                "parent_hard_nofile": parent_hard, "filler_fds": filler,
                "started": False, "reason": reason, "stage": stage,
                "raw_errno": err_no, "port": sport,
                "server_rc": proc.returncode, "pass": bool(ok)}
    finally:
        slog.close()
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=10)


def run_emfile_check(a, root_dir, policy, lim, filler):
    tag = f"emfile_{policy}_l{lim}_f{filler}"
    return run_emfile_probe_once(a, root_dir, tag, policy, lim, filler)


def find_emfile_soft_limit(a):
    """Find (lim, filler) where auto falls back via real EMFILE and strict fails."""
    hard = resource.getrlimit(resource.RLIMIT_NOFILE)[1]
    scan_dir = os.path.join(a.out_dir, "_emfile_scan")
    os.makedirs(scan_dir, exist_ok=True)
    for lim in (80, 96, 128, 160):
        if lim >= hard:
            continue
        for filler in range(10, lim - 12):
            sobj = run_emfile_probe_once(
                a, scan_dir, f"scan_l{lim}_f{filler}", "auto", lim, filler,
                probe_echo=False)
            if sobj.get("reason") == "fallback_e" and \
                    sobj.get("raw_errno") == errno.EMFILE and \
                    sobj.get("effective") == "E":
                sreq = run_emfile_probe_once(
                    a, scan_dir, f"scan_strict_l{lim}_f{filler}",
                    "require_uring", lim, filler, probe_echo=False)
                if sreq.get("reason") == "strict_refused" and \
                        sreq.get("raw_errno") == errno.EMFILE:
                    return {"lim": lim, "filler": filler}
    return None


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--h-server-bin", required=True)
    ap.add_argument("--e-server-bin", required=True)
    ap.add_argument("--client-bin", required=True)
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--drills", type=int, default=12)
    ap.add_argument("--reactors", type=int, default=8)
    ap.add_argument("--drain-ms", type=int, default=5000)
    ap.add_argument("--port", type=int, default=0)
    ap.add_argument("--skip-emfile", action="store_true")
    args = ap.parse_args()

    if not os.path.exists(args.h_server_bin) or \
            not os.path.exists(args.e_server_bin):
        raise RuntimeError("server binaries missing")
    if not shutil.which("ldd"):
        raise RuntimeError("ldd required to verify E-only binary")
    if ldd_has_liburing(args.e_server_bin):
        raise RuntimeError(f"--e-server-bin {args.e_server_bin} links liburing; "
                           "rollback artifact must be zero-dependency E")

    os.makedirs(args.out_dir, exist_ok=True)
    port = args.port if args.port > 0 else find_free_port()

    results = []
    for i in range(1, args.drills + 1):
        r = run_one_drill(args, i, port, args.out_dir)
        results.append(r)
        print(f"drill {i}: h_ok={r['h_shutdown_ok']} "
              f"rollback_ok={r['rollback_ok']} "
              f"stop_accept_ms={r['stop_accept_ms']:.2f} "
              f"process_exit_ms={r['process_exit_ms']:.2f}")

    emfile = {}
    if not args.skip_emfile:
        chosen = find_emfile_soft_limit(args)
        emfile["chosen_soft_limit"] = chosen["lim"] if chosen else None
        emfile["chosen_filler_fds"] = chosen["filler"] if chosen else None
        if chosen is not None:
            emfile["auto"] = run_emfile_check(
                args, args.out_dir, "auto", chosen["lim"], chosen["filler"])
            emfile["require_uring"] = run_emfile_check(
                args, args.out_dir, "require_uring",
                chosen["lim"], chosen["filler"])

    h_pass = sum(1 for r in results if r["h_shutdown_ok"])
    rb_pass = sum(1 for r in results if r["rollback_ok"])
    emfile_ok = (not args.skip_emfile and
                 emfile.get("auto", {}).get("pass") and
                 emfile.get("require_uring", {}).get("pass"))
    config_authoritative = (args.drills >= 10 and not args.skip_emfile)
    all_ok = (h_pass == args.drills and rb_pass == args.drills and
              (args.skip_emfile or emfile_ok))
    report = {
        "type": "g6_shutdown_rollback_drills",
        "port": port,
        "drills_requested": args.drills,
        "h_shutdown_pass": h_pass,
        "rollback_pass": rb_pass,
        "ldd_e_no_liburing": True,
        "emfile_checks": emfile,
        "emfile_checks_ok": bool(emfile_ok),
        "emfile_skipped": args.skip_emfile,
        "authoritative": config_authoritative,
        "computed_verdict": "pass" if all_ok else "fail",
        "gate_verdict": (("pass" if all_ok else "fail")
                         if config_authoritative
                         else "non_authoritative_smoke"),
        "results": results,
    }
    out_file = os.path.join(args.out_dir, "shutdown_drills_report.json")
    with open(out_file, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    print(json.dumps({k: report[k] for k in [
        "drills_requested", "h_shutdown_pass", "rollback_pass",
        "emfile_checks_ok", "authoritative", "gate_verdict"]},
        indent=2))
    print(f"report: {out_file}")
    if not config_authoritative:
        return 0
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
