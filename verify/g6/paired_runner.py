#!/usr/bin/env python3
"""G6 paired E/T/H benchmark runner and E baseline reactor pre-scan.

Implements the frozen measurement protocol in acceptance.md §3.3 and §3.4:
- Per cell: warm-up 30 s, measure >=120 s, >=5 counterbalanced E/H pairs,
  plus >=5 E/E noise pairs (checked against --noise-budget-pct).
- p99.9 computed from raw uint64 ns samples read from rtt_out files; runner
  requires >=10^6 samples per cell per round for authoritative runs.
- Paired median ratio + 95% percentile bootstrap CI (fixed seed, stdlib only).
  Verdicts: pass / fail / undecided. Any CI crossing a threshold or E/E noise
  outside budget yields undecided, never pass.
- Client RTT ratios (<=1.05/1.05/1.10) plus absolute ceilings (p99<=2 ms,
  p99.9<=10 ms on paired median H RTT). Minimum gain gate on main load: either
  syscall/frame <=0.90 or server CPU/frame <=0.90 (other <=1.05), throughput
  >=0.97, and no increase in errors/timeouts.
- Syscall counting is done in a SEPARATE strace run, filtered by syscall entry
  timestamp inside [wall_meas_start_sec, wall_meas_end_sec] and by fd kind
  (socket/eventfd) from /proc/<pid>/fd snapshots. Syscall runs are NEVER used
  for RTT, throughput or CPU gates. SQE/CQE per frame come from server
  ring_status counters interpolated over the same window.

Short smoke runs (durations below §3.3, fewer pairs or samples <10^6) are always
labelled authoritative=false and gate_verdict="non_authoritative_smoke"; the
computed threshold verdict is still reported under computed_verdict so the
decision logic itself is exercised in self-tests.
"""

import argparse
import array
import hashlib
import json
import math
import os
import random
import re
import shutil
import signal
import statistics
import subprocess
import sys
import time

def drain_wait_s(a):
    return max(30.0, a.drain_ms / 1000.0 + 30.0)


def and3(a, b):
    if a == "fail" or b == "fail":
        return "fail"
    if a == "undecided" or b == "undecided":
        return "undecided"
    return "pass"


def or3(a, b):
    if a == "pass" or b == "pass":
        return "pass"
    if a == "undecided" or b == "undecided":
        return "undecided"
    return "fail"


def pf3(ok):
    return "pass" if ok else "fail"


PROFILES = {
    "E": {"policy": "epoll", "rx": 0, "tx": 0, "eff": "E"},
    "T": {"policy": "require_uring", "rx": 0, "tx": 1, "eff": "T"},
    "H": {"policy": "require_uring", "rx": 1, "tx": 1, "eff": "H"},
    "AUTO": {"policy": "auto", "rx": 1, "tx": 1, "eff": "H"},
}


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def taskset_wrap(cmd, cpus):
    if not cpus:
        return cmd
    return ["taskset", "-c", cpus] + cmd


def read_jsonl(path):
    if not os.path.exists(path):
        return []
    out = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                pass
    return out


def interp(samples, t_ns, key):
    pts = [(s["mono_ns"], s[key]) for s in samples if key in s]
    pts.sort(key=lambda x: x[0])
    if not pts:
        return None
    if t_ns <= pts[0][0]:
        return float(pts[0][1])
    if t_ns >= pts[-1][0]:
        return float(pts[-1][1])
    for i in range(1, len(pts)):
        t1, v1 = pts[i]
        if t1 >= t_ns:
            t0, v0 = pts[i - 1]
            if t1 == t0:
                return float(v1)
            frac = (t_ns - t0) / float(t1 - t0)
            return float(v0) + frac * (float(v1) - float(v0))
    return float(pts[-1][1])


def median_in_window(samples, key, t0, t1):
    vals = [float(s[key]) for s in samples
            if t0 <= s.get("mono_ns", 0) <= t1 and key in s and s[key] >= 0]
    if not vals:
        vals = [float(s[key]) for s in samples if key in s and s[key] >= 0]
    return statistics.median(vals) if vals else 0.0


def rtt_quantiles(rtt_path):
    arr = array.array("Q")
    size = os.path.getsize(rtt_path) if os.path.exists(rtt_path) else 0
    n = size // 8
    if n == 0:
        return {"samples": 0, "p50_ns": 0, "p99_ns": 0, "p999_ns": 0}
    with open(rtt_path, "rb") as f:
        arr.fromfile(f, n)
    vals = arr.tolist()
    vals.sort()

    def q(p):
        # Nearest-rank definition, 1-indexed ceil(p*n).
        idx = max(0, min(len(vals) - 1, int(math.ceil(p * len(vals))) - 1))
        return vals[idx]

    return {"samples": len(vals), "p50_ns": q(0.50), "p99_ns": q(0.99),
            "p999_ns": q(0.999)}


class Runner:
    def __init__(self, args):
        self.args = args
        self.out = os.path.abspath(args.out_dir)
        os.makedirs(self.out, exist_ok=True)
        self.work_idx = 0

    def next_dir(self, tag):
        self.work_idx += 1
        d = os.path.join(self.out, f"{self.work_idx:04d}_{tag}")
        os.makedirs(d, exist_ok=True)
        return d

    def start_server(self, backend, d, stats_ms=200, extra=None):
        a = self.args
        prof = PROFILES[backend]
        sbin = a.server_bin
        if backend == "E" and a.e_server_bin:
            sbin = a.e_server_bin
        stats_path = os.path.join(d, "server_stats.jsonl")
        cmd = taskset_wrap([
            sbin, "--bind", a.bind, "--port", "0",
            "--policy", prof["policy"],
            "--rx", str(prof["rx"]), "--tx", str(prof["tx"]),
            "--reactors", str(a.reactors), "--max-conn", str(a.max_conn),
            "--idle-ms", str(a.idle_ms), "--assembly-ms", str(a.assembly_ms),
            "--ring-entries", str(a.ring_entries),
            "--drain-ms", str(a.drain_ms), "--stats-ms", str(stats_ms),
            "--stats-file", stats_path,
        ] + (extra or []), a.server_cpus)
        slog = open(os.path.join(d, "server_stderr.log"), "w", encoding="utf-8")
        proc = subprocess.Popen(cmd, stdout=slog, stderr=slog)
        proc.g6_log_file = slog
        deadline = time.time() + a.server_start_timeout_s
        start_obj = None
        while time.time() < deadline:
            for obj in read_jsonl(stats_path):
                if obj.get("type") == "start":
                    start_obj = obj
                    break
                if obj.get("type") == "start_failed":
                    proc.wait(timeout=5)
                    raise RuntimeError(f"server start_failed: {obj}")
            if start_obj is not None:
                break
            if proc.poll() is not None:
                _, err = proc.communicate(timeout=5)
                raise RuntimeError(f"server exited early rc={proc.returncode}: "
                                   f"{err[-1000:]}")
            time.sleep(0.05)
        if start_obj is None:
            proc.kill()
            proc.wait(timeout=10)
            self.stop_server(proc)
            raise RuntimeError("server did not emit start within timeout")
        if start_obj["effective"] != prof["eff"]:
            self.stop_server(proc)
            raise RuntimeError(
                f"backend {backend} expected effective={prof['eff']} but got "
                f"{start_obj['effective']} (reason={start_obj['reason']})")
        if backend == "E" and start_obj.get("live_rings", 0) != 0:
            self.stop_server(proc)
            raise RuntimeError("E baseline opened live rings")
        return proc, start_obj, stats_path, sbin

    @staticmethod
    def stop_server(proc, drain_timeout_s=45):
        if proc.poll() is None:
            try:
                proc.send_signal(signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                proc.wait(timeout=drain_timeout_s)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)
        else:
            try:
                proc.wait(timeout=2)
            except Exception:
                pass
        logf = getattr(proc, "g6_log_file", None)
        if logf is not None and not logf.closed:
            logf.close()

    def run_client(self, d, port, conns, payload, warmup_ms, duration_ms,
                   mode="closed", rate=0, tag="client", extra=None):
        a = self.args
        summary_path = os.path.join(d, f"{tag}_summary.json")
        rtt_path = os.path.join(d, f"{tag}_rtt.bin")
        cmd = taskset_wrap([
            a.client_bin, "--mode", mode, "--host", a.client_host,
            "--port", str(port), "--conns", str(conns),
            "--payload", str(payload), "--warmup-ms", str(int(warmup_ms)),
            "--duration-ms", str(int(duration_ms)),
            "--max-rtt-samples", str(a.max_rtt_samples),
            "--rtt-out", rtt_path, "--summary", summary_path,
        ] + (extra or []), a.client_cpus)
        with open(os.path.join(d, f"{tag}_stdout.log"), "w",
                  encoding="utf-8") as lf:
            rc = subprocess.call(cmd, stdout=lf, stderr=subprocess.STDOUT)
        if not os.path.exists(summary_path):
            raise RuntimeError(f"client did not write summary (rc={rc}) in {d}")
        with open(summary_path, "r", encoding="utf-8") as f:
            s = json.load(f)
        s["rc"] = rc
        return s

    def run_single(self, backend, conns, payload, warmup_s, measure_s, tag,
                   rate=0, mode="closed"):
        d = self.next_dir(tag)
        t0_wall = time.time()
        proc, start_obj, stats_path, sbin = self.start_server(backend, d)
        try:
            # Post-ring idle settle to measure post-ring empty RSS.
            settle_s = min(1.0, max(0.2, warmup_s / 10.0))
            time.sleep(settle_s)
            early_samples = [s for s in read_jsonl(stats_path)
                             if s.get("type") == "sample"]
            empty_smaps_kb = median_in_window(early_samples, "smaps_rss_kb",
                                              0, 1 << 62)
            extra_client = ["--rate", str(rate)] if mode == "open" else None
            cs = self.run_client(d, start_obj["port"], conns, payload,
                                 int(warmup_s * 1000), int(measure_s * 1000),
                                 mode=mode, rate=rate, tag="meas",
                                 extra=extra_client)
        finally:
            self.stop_server(proc)
        srv_all = read_jsonl(stats_path)
        samples = [s for s in srv_all if s.get("type") == "sample"]
        finals = [s for s in srv_all if s.get("type") == "final"]
        fin = finals[-1] if finals else {}

        ts0 = cs["t_meas_start"]
        ts1 = cs["t_meas_end"]
        q = rtt_quantiles(os.path.join(d, "meas_rtt.bin"))
        ok_frames = int(cs["ok_frames"])
        cpu_delta_s = max(0.0, (interp(samples, ts1, "cpu_ns") or 0.0) -
                          (interp(samples, ts0, "cpu_ns") or 0.0)) / 1e9
        frames_srv = ((interp(samples, ts1, "frames_sent") or 0.0) -
                      (interp(samples, ts0, "frames_sent") or 0.0))
        err_keys = ["queue_drops", "bytes_dropped", "aborted"]
        srv_err = {}
        for k in err_keys:
            srv_err[k] = (interp(samples, ts1, k) or 0) - \
                         (interp(samples, ts0, k) or 0)
        dur_s = (ts1 - ts0) / 1e9
        steady_smaps_kb = median_in_window(samples, "smaps_rss_kb", ts0, ts1)
        rss_per_conn_b = ((steady_smaps_kb - empty_smaps_kb) * 1024.0 /
                          max(1, conns))
        rx_sub_d = ((interp(samples, ts1, "rx_sub") or 0) -
                    (interp(samples, ts0, "rx_sub") or 0))
        rx_cqe_d = ((interp(samples, ts1, "rx_cqe") or 0) -
                    (interp(samples, ts0, "rx_cqe") or 0))
        tx_sub_d = ((interp(samples, ts1, "tx_sub") or 0) -
                    (interp(samples, ts0, "tx_sub") or 0))
        tx_cqe_d = ((interp(samples, ts1, "tx_cqe") or 0) -
                    (interp(samples, ts0, "tx_cqe") or 0))
        unexpected_d = ((interp(samples, ts1, "unexpected_cqes") or 0) -
                        (interp(samples, ts0, "unexpected_cqes") or 0))

        client_err = (int(cs["timeouts"]) + int(cs["wrong_frames"]) +
                      int(cs["io_errors"]) + int(cs["connect_errors"]))
        res = {
            "tag": tag,
            "backend": backend,
            "server_bin": sbin,
            "server_pid": start_obj["pid"],
            "effective": start_obj["effective"],
            "eff_at_end": fin.get("eff"),
            "reason": start_obj["reason"],
            "conns": conns,
            "payload": payload,
            "mode": mode,
            "rate_target": rate,
            "warmup_s": warmup_s,
            "measure_s_requested": measure_s,
            "duration_ns": ts1 - ts0,
            "ok_frames": ok_frames,
            "throughput_fps": (ok_frames / dur_s) if dur_s > 0 else 0.0,
            "server_frames_sent_delta": frames_srv,
            "server_cpu_s": cpu_delta_s,
            "server_cpu_ns_per_frame": (cpu_delta_s * 1e9 / ok_frames
                                        if ok_frames else 0.0),
            "client_cpu_ns": cs.get("client_cpu_ns"),
            "p50_ns": q["p50_ns"],
            "p99_ns": q["p99_ns"],
            "p999_ns": q["p999_ns"],
            "samples": q["samples"],
            "post_ring_empty_smaps_rss_kb": empty_smaps_kb,
            "steady_smaps_rss_kb": steady_smaps_kb,
            "rss_per_conn_bytes": rss_per_conn_b,
            "client_timeouts": cs["timeouts"],
            "client_wrong_frames": cs["wrong_frames"],
            "client_io_errors": cs["io_errors"],
            "client_connect_errors": cs["connect_errors"],
            "client_error_timeout_total": client_err,
            "server_queue_drops_delta": srv_err["queue_drops"],
            "server_bytes_dropped_delta": srv_err["bytes_dropped"],
            "server_aborted_delta": srv_err["aborted"],
            "unexpected_cqes_delta": unexpected_d,
            "sqe_per_frame": ((rx_sub_d + tx_sub_d) / ok_frames
                              if ok_frames else 0.0),
            "cqe_per_frame": ((rx_cqe_d + tx_cqe_d) / ok_frames
                              if ok_frames else 0.0),
            "live_rings_end": fin.get("live_rings"),
            "wall_start_epoch": t0_wall,
            "dir": d,
        }
        with open(os.path.join(d, "run_result.json"), "w",
                  encoding="utf-8") as f:
            json.dump(res, f, indent=2)
        return res

    def run_strace_cell(self, backend, conns, payload, rate=0, mode="closed"):
        """Separate syscall counting run; NEVER used for RTT."""
        a = self.args
        if not shutil.which("strace"):
            raise RuntimeError("strace required for --run-syscalls")
        d = self.next_dir(f"strace_{backend}")
        prefix = os.path.join(d, "strace")
        # Wrap server command via strace: start_server builds argv itself, so
        # replicate minimal launch with strace -f -ttt -o.
        prof = PROFILES[backend]
        sbin = a.e_server_bin if (backend == "E" and a.e_server_bin) \
            else a.server_bin
        stats_path = os.path.join(d, "server_stats.jsonl")
        inner = taskset_wrap([
            sbin, "--bind", a.bind, "--port", "0", "--policy", prof["policy"],
            "--rx", str(prof["rx"]), "--tx", str(prof["tx"]),
            "--reactors", str(a.reactors), "--max-conn", str(a.max_conn),
            "--idle-ms", str(a.idle_ms), "--assembly-ms", str(a.assembly_ms),
            "--ring-entries", str(a.ring_entries),
            "--drain-ms", str(a.drain_ms), "--stats-ms", "100",
            "--stats-file", stats_path,
        ], a.server_cpus)
        sfd_log = open(os.path.join(d, "strace_stderr.log"), "w",
                       encoding="utf-8")
        sproc = subprocess.Popen(
            ["strace", "-f", "-ttt", "-s", "32", "-o", prefix] + inner,
            stdout=sfd_log, stderr=sfd_log)
        try:
            start_obj = None
            deadline = time.time() + a.server_start_timeout_s
            while time.time() < deadline:
                for obj in read_jsonl(stats_path):
                    if obj.get("type") == "start":
                        start_obj = obj
                        break
                if start_obj:
                    break
                if sproc.poll() is not None:
                    raise RuntimeError(f"straced server exited rc="
                                       f"{sproc.returncode}")
                time.sleep(0.05)
            if not start_obj:
                raise RuntimeError("straced server start timeout")
            if start_obj["effective"] != prof["eff"]:
                raise RuntimeError(f"strace run wrong effective: "
                                   f"{start_obj['effective']}")

            summary_path = os.path.join(d, "client_summary.json")
            c_args = [
                a.client_bin, "--mode", mode, "--host", a.client_host,
                "--port", str(start_obj["port"]), "--conns", str(conns),
                "--payload", str(payload), "--warmup-ms", "5000",
                "--duration-ms", str(int(a.syscall_measure_s * 1000)),
                "--max-rtt-samples", "10000", "--summary", summary_path,
            ]
            if mode == "open":
                c_args += ["--rate", str(rate)]
            cmd = taskset_wrap(c_args, a.client_cpus)
            cproc = subprocess.Popen(cmd, stdout=subprocess.PIPE,
                                     stderr=subprocess.STDOUT, text=True)
            # Snapshot server fd table mid-window to classify socket/eventfd.
            fd_kinds = {}
            t_mid = (5.0 + a.syscall_measure_s / 2.0)
            time.sleep(min(t_mid, 10.0))
            fd_dir = f"/proc/{start_obj['pid']}/fd"
            try:
                for name in os.listdir(fd_dir):
                    try:
                        tgt = os.readlink(os.path.join(fd_dir, name))
                        fd_num = int(name)
                        if tgt.startswith("socket:"):
                            fd_kinds[fd_num] = "socket"
                        elif "eventfd" in tgt:
                            fd_kinds[fd_num] = "eventfd"
                        elif "io_uring" in tgt:
                            fd_kinds[fd_num] = "ring"
                    except (OSError, ValueError):
                        pass
            except OSError:
                pass
            cproc.communicate(timeout=a.syscall_measure_s + 60)
            with open(summary_path, "r", encoding="utf-8") as f:
                cs = json.load(f)
            # Signal the server PID directly so it runs stop_gracefully and
            # strace exits on its own once its tracee exits.
            try:
                os.kill(start_obj["pid"], signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                sproc.wait(timeout=drain_wait_s(a))
            except subprocess.TimeoutExpired:
                os.kill(start_obj["pid"], signal.SIGKILL)
                sproc.wait(timeout=10)
        finally:
            sfd_log.close()
            if sproc.poll() is None:
                self.stop_server(sproc)

        w0 = cs["wall_meas_start_sec"]
        w1 = cs["wall_meas_end_sec"]
        target_set = {
            "epoll_wait", "epoll_pwait", "epoll_pwait2", "epoll_ctl",
            "recvfrom", "recvmsg", "recvmmsg", "sendto", "sendmsg",
            "sendmmsg", "read", "write", "io_uring_enter", "io_uring_register",
            "io_uring_setup",
        }
        # strace -f into a single -o file prefixes lines with "<pid> <ts> ";
        # -ff per-pid files omit the pid prefix. Accept both; skip resumes.
        line_re = re.compile(
            r"^\s*(?:\d+\s+)?(\d+\.\d+)\s+([A-Za-z_][A-Za-z0-9_]*)\((.*)$")
        fd_re = re.compile(r"\s*(-?\d+)")
        counts = {}
        all_calls = 0
        failed_calls = 0
        for root, _, files in os.walk(d):
            for fn in files:
                if not re.match(r"^strace(\.\d+)?$", fn):
                    continue
                p = os.path.join(root, fn)
                with open(p, "r", encoding="utf-8", errors="replace") as f:
                    for line in f:
                        m = line_re.match(line)
                        if not m:
                            continue  # skips '<... resumed>' lines
                        ts = float(m.group(1))
                        if ts < w0 or ts > w1:
                            continue
                        sc = m.group(2)
                        tail = m.group(3)
                        all_calls += 1
                        if "= -1 " in line:
                            failed_calls += 1
                        if sc not in target_set:
                            continue
                        if sc in ("read", "write"):
                            fm = fd_re.match(tail)
                            fdn = int(fm.group(1)) if fm else -1
                            if fd_kinds.get(fdn) not in ("eventfd", "socket"):
                                continue  # exclude non-socket/non-eventfd io
                        if sc in ("recvfrom", "recvmsg", "recvmmsg",
                                  "sendto", "sendmsg", "sendmmsg"):
                            fm = fd_re.match(tail)
                            fdn = int(fm.group(1)) if fm else -1
                            if fd_kinds.get(fdn, "socket") != "socket":
                                continue
                        counts[sc] = counts.get(sc, 0) + 1
        target_calls = sum(counts.values())
        ok_frames = int(cs["ok_frames"])
        srv_samples = [s for s in read_jsonl(stats_path)
                       if s.get("type") == "sample"]
        ts0, ts1 = cs["t_meas_start"], cs["t_meas_end"]
        sub_d = ((interp(srv_samples, ts1, "rx_sub") or 0) -
                 (interp(srv_samples, ts0, "rx_sub") or 0) +
                 (interp(srv_samples, ts1, "tx_sub") or 0) -
                 (interp(srv_samples, ts0, "tx_sub") or 0))
        cqe_d = ((interp(srv_samples, ts1, "rx_cqe") or 0) -
                 (interp(srv_samples, ts0, "rx_cqe") or 0) +
                 (interp(srv_samples, ts1, "tx_cqe") or 0) -
                 (interp(srv_samples, ts0, "tx_cqe") or 0))
        return {
            "backend": backend,
            "dir": d,
            "used_for_rtt": False,
            "measure_s": (w1 - w0),
            "ok_frames": ok_frames,
            "target_syscalls": target_calls,
            "syscall_per_frame": (target_calls / ok_frames
                                  if ok_frames else 0.0),
            "all_syscalls_observed": all_calls,
            "all_syscalls_per_frame": (all_calls / ok_frames
                                       if ok_frames else 0.0),
            "failed_syscall_share": (failed_calls / all_calls
                                     if all_calls else 0.0),
            "by_syscall": counts,
            "sqe_per_frame": sub_d / ok_frames if ok_frames else 0.0,
            "cqe_per_frame": cqe_d / ok_frames if ok_frames else 0.0,
        }

    def bootstrap_ci(self, vals, seed):
        rng = random.Random(seed)
        n = len(vals)
        if n == 0:
            return [None, None]
        meds = []
        for _ in range(self.args.bootstrap_iters):
            sample = [vals[rng.randrange(n)] for _ in range(n)]
            meds.append(statistics.median(sample))
        meds.sort()
        lo = meds[int(math.floor(0.025 * (len(meds) - 1)))]
        hi = meds[int(math.ceil(0.975 * (len(meds) - 1)))]
        return [lo, hi]

    def ratio_verdict(self, ratios, threshold, lower_better, noise_bad):
        ci = self.bootstrap_ci(ratios, self.args.seed)
        med = statistics.median(ratios) if ratios else None
        if not ratios or noise_bad or ci[0] is None:
            return {"verdict": "undecided", "median": med, "ci95": ci,
                    "threshold": threshold}
        if lower_better:
            if ci[1] <= threshold:
                v = "pass"
            elif ci[0] > threshold:
                v = "fail"
            else:
                v = "undecided"
        else:
            if ci[0] >= threshold:
                v = "pass"
            elif ci[1] < threshold:
                v = "fail"
            else:
                v = "undecided"
        return {"verdict": v, "median": med, "ci95": ci,
                "threshold": threshold}

    def cmd_pair(self):
        a = self.args
        conns = a.conns
        payload = a.payload
        wmode = "open" if a.rate > 0 else "closed"
        cell = (f"{self.args.candidate}_vs_E_{wmode}_c{conns}_p{payload}" +
                (f"_r{a.rate}" if a.rate > 0 else ""))

        # 1. E/E noise pairs (same mode/rate as candidate pairs).
        ee_ratios = {"p50": [], "p99": [], "p999": [], "cpu_frame": [],
                     "tput": []}
        ee_rounds = []
        for r in range(a.ee_pairs):
            e1 = self.run_single("E", conns, payload, a.warmup_s, a.measure_s,
                                 f"ee_r{r}_e1", rate=a.rate, mode=wmode)
            e2 = self.run_single("E", conns, payload, a.warmup_s, a.measure_s,
                                 f"ee_r{r}_e2", rate=a.rate, mode=wmode)
            ee_ratios["p50"].append(e2["p50_ns"] / max(1, e1["p50_ns"]))
            ee_ratios["p99"].append(e2["p99_ns"] / max(1, e1["p99_ns"]))
            ee_ratios["p999"].append(e2["p999_ns"] / max(1, e1["p999_ns"]))
            ee_ratios["cpu_frame"].append(
                e2["server_cpu_ns_per_frame"] / max(1e-9,
                                                   e1["server_cpu_ns_per_frame"]))
            ee_ratios["tput"].append(e2["throughput_fps"] /
                                     max(1e-9, e1["throughput_fps"]))
            ee_rounds.append({"round": r, "e1": e1, "e2": e2})

        # 2. E vs candidate alternating counterbalanced pairs.
        cand = self.args.candidate
        pairs = []
        ratios = {"p50": [], "p99": [], "p999": [], "cpu_frame": [],
                  "syscall_frame": [], "tput": [], "h_p99": [], "h_p999": [],
                  "rss_per_conn_diff": [], "errors_h": [], "errors_e": []}
        for r in range(a.pairs):
            order = ["E", cand] if r % 2 == 0 else [cand, "E"]
            got = {}
            for b in order:
                got[b] = self.run_single(b, conns, payload, a.warmup_s,
                                         a.measure_s, f"eh_r{r}_{b}",
                                         rate=a.rate, mode=wmode)
            e = got["E"]
            h = got[cand]
            rr = {
                "p50": h["p50_ns"] / max(1, e["p50_ns"]),
                "p99": h["p99_ns"] / max(1, e["p99_ns"]),
                "p999": h["p999_ns"] / max(1, e["p999_ns"]),
                "cpu_frame": h["server_cpu_ns_per_frame"] /
                             max(1e-9, e["server_cpu_ns_per_frame"]),
                "tput": h["throughput_fps"] / max(1e-9, e["throughput_fps"]),
            }
            for k in ["p50", "p99", "p999", "cpu_frame", "tput"]:
                ratios[k].append(rr[k])
            ratios["h_p99"].append(h["p99_ns"])
            ratios["h_p999"].append(h["p999_ns"])
            ratios["rss_per_conn_diff"].append(h["rss_per_conn_bytes"] -
                                               e["rss_per_conn_bytes"])
            ratios["errors_h"].append(h["client_error_timeout_total"])
            ratios["errors_e"].append(e["client_error_timeout_total"])
            pairs.append({"round": r, "order": order, "E": e, cand: h,
                          "ratios": rr})

        sys_res = None
        sys_ratios = []
        if a.run_syscalls:
            sys_res = []
            for sr in range(a.syscall_pairs):
                if sr % 2 == 0:
                    h_sys = self.run_strace_cell(cand, conns, payload,
                                                rate=a.rate, mode=wmode)
                    e_sys = self.run_strace_cell("E", conns, payload,
                                                rate=a.rate, mode=wmode)
                else:
                    e_sys = self.run_strace_cell("E", conns, payload,
                                                rate=a.rate, mode=wmode)
                    h_sys = self.run_strace_cell(cand, conns, payload,
                                                rate=a.rate, mode=wmode)
                sys_res.append({"round": sr, cand: h_sys, "E": e_sys})
                sys_ratios.append(h_sys["syscall_per_frame"] /
                                  max(1e-9, e_sys["syscall_per_frame"]))

        nb_pct = a.noise_budget_pct / 100.0
        noise_cis = {}
        noise_bad_keys = []
        for k, vals in ee_ratios.items():
            ci = self.bootstrap_ci(vals, a.seed + 101)
            noise_cis[k] = ci
            if a.ee_pairs > 0 and ci[0] is not None:
                if ci[0] < (1.0 - nb_pct) or ci[1] > (1.0 + nb_pct):
                    noise_bad_keys.append(k)
        any_noise_bad = len(noise_bad_keys) > 0

        v = {
            "p50_ratio": self.ratio_verdict(ratios["p50"], a.rtt_p50_ratio,
                                            True, any_noise_bad),
            "p99_ratio": self.ratio_verdict(ratios["p99"], a.rtt_p99_ratio,
                                            True, any_noise_bad),
            "p999_ratio": self.ratio_verdict(ratios["p999"], a.rtt_p999_ratio,
                                             True, any_noise_bad),
            "tput_ratio": self.ratio_verdict(ratios["tput"], a.min_tput_ratio,
                                             False, any_noise_bad),
        }
        # Absolute ceilings on paired median candidate RTT (stricter applies).
        med_h_p99_ms = statistics.median(ratios["h_p99"]) / 1e6 if \
            ratios["h_p99"] else 0.0
        med_h_p999_ms = statistics.median(ratios["h_p999"]) / 1e6 if \
            ratios["h_p999"] else 0.0
        abs_p99_ok = med_h_p99_ms <= a.max_abs_p99_ms
        abs_p999_ok = med_h_p999_ms <= a.max_abs_p999_ms

        cpu_v = self.ratio_verdict(ratios["cpu_frame"], a.cpu_gain_ratio,
                                   True, any_noise_bad)
        cpu_ni = self.ratio_verdict(ratios["cpu_frame"], a.other_branch_max,
                                    True, any_noise_bad)
        has_sys = sys_res is not None
        if has_sys:
            sys_v = self.ratio_verdict(sys_ratios, a.syscall_gain_ratio,
                                       True, any_noise_bad)
            sys_ni = self.ratio_verdict(sys_ratios, a.other_branch_max,
                                        True, any_noise_bad)
            gain_a = and3(sys_v["verdict"], cpu_ni["verdict"])
            gain_b = and3(cpu_v["verdict"], sys_ni["verdict"])
            gain_overall = or3(gain_a, gain_b)
        else:
            # Authoritative runs always have syscall counts (has_sys required).
            sys_v = {"verdict": "not_measured"}
            sys_ni = {"verdict": "not_measured"}
            gain_overall = "undecided"

        rss_diff_median = (statistics.median(ratios["rss_per_conn_diff"])
                           if ratios["rss_per_conn_diff"] else 0.0)
        rss_conn_ok = rss_diff_median <= a.max_rss_delta_per_conn_b
        err_inc = sum(ratios["errors_h"]) > sum(ratios["errors_e"])
        unexpected = any(p[cand]["unexpected_cqes_delta"] != 0 for p in pairs)

        low_lat_v = and3(and3(v["p50_ratio"]["verdict"],
                              v["p99_ratio"]["verdict"]),
                         and3(v["p999_ratio"]["verdict"],
                              pf3(abs_p99_ok and abs_p999_ok)))
        rss_v = pf3(rss_conn_ok)
        err_v = "fail" if err_inc else "pass"
        corr_v = "fail" if unexpected else "pass"
        computed = and3(and3(low_lat_v, gain_overall),
                        and3(and3(rss_v, v["tput_ratio"]["verdict"]),
                             and3(err_v, corr_v)))

        sample_counts = [p[cand]["samples"] for p in pairs] + \
            [p["E"]["samples"] for p in pairs]
        max_samples = min(sample_counts) if sample_counts else 0
        authoritative = (a.warmup_s >= 30.0 and a.measure_s >= 120.0 and
                         a.pairs >= 5 and a.ee_pairs >= 5 and
                         max_samples >= 1000000 and has_sys)
        report = {
            "type": "g6_paired_report",
            "cell": cell,
            "candidate": cand,
            "conns": conns,
            "payload": payload,
            "mode": wmode,
            "reactor_count": a.reactors,
            "server_cpus": a.server_cpus,
            "client_cpus": a.client_cpus,
            "warmup_s": a.warmup_s,
            "measure_s": a.measure_s,
            "pairs": a.pairs,
            "ee_pairs": a.ee_pairs,
            "noise_budget_pct": a.noise_budget_pct,
            "ee_noise_cis": noise_cis,
            "ee_noise_bad_keys": noise_bad_keys,
            "ratios_raw": {k: ratios[k] for k in
                           ["p50", "p99", "p999", "cpu_frame", "tput"]},
            "gates": v,
            "absolute_rtt_ceilings_ms": {
                "median_h_p99_ms": med_h_p99_ms,
                "median_h_p999_ms": med_h_p999_ms,
                "limit_p99_ms": a.max_abs_p99_ms,
                "limit_p999_ms": a.max_abs_p999_ms,
                "p99_ok": abs_p99_ok,
                "p999_ok": abs_p999_ok,
            },
            "server_cpu_gain_gate": cpu_v,
            "gain_overall": gain_overall,
            "syscall_ratios": sys_ratios,
            "syscall_ratio_gate": sys_v,
            "syscall_noninferiority_gate": sys_ni,
            "syscall_ratio_run": sys_res,
            "rss_delta_per_conn_median_b": rss_diff_median,
            "rss_conn_ok": rss_conn_ok,
            "errors_h_total": sum(ratios["errors_h"]),
            "errors_e_total": sum(ratios["errors_e"]),
            "unexpected_cqes_seen": unexpected,
            "max_samples_per_cell": max_samples,
            "authoritative": authoritative,
            "computed_verdict": computed,
            "gate_verdict": computed if authoritative
                            else "non_authoritative_smoke",
            "ee_rounds": ee_rounds,
            "eh_rounds": pairs,
        }
        out_file = os.path.join(self.out, "paired_report.json")
        with open(out_file, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)
        print(json.dumps({k: report[k] for k in [
            "cell", "authoritative", "gate_verdict", "computed_verdict",
            "max_samples_per_cell", "gain_overall", "ee_noise_bad_keys",
            "absolute_rtt_ceilings_ms"]}, indent=2))
        print(f"report: {out_file}")
        if not authoritative:
            return 0
        return {"pass": 0, "undecided": 2}.get(computed, 1)

    def cmd_prescan(self):
        """Pre-formal E baseline scan over reactor counts inside NUMA node 0."""
        a = self.args
        counts = [int(x) for x in a.reactor_list.split(",") if x.strip()]
        node0_cpus = ""
        p = "/sys/devices/system/node/node0/cpulist"
        if os.path.exists(p):
            with open(p, "r", encoding="utf-8") as f:
                node0_cpus = f.read().strip()
        results = []
        for rc in counts:
            saved = self.args.reactors
            self.args.reactors = rc
            try:
                r = self.run_single("E", a.conns, a.payload, a.warmup_s,
                                    a.measure_s, f"prescan_e_r{rc}")
            finally:
                self.args.reactors = saved
            results.append({
                "reactors": rc,
                "throughput_fps": r["throughput_fps"],
                "server_cpu_ns_per_frame": r["server_cpu_ns_per_frame"],
                "p50_ns": r["p50_ns"], "p99_ns": r["p99_ns"],
                "p999_ns": r["p999_ns"], "ok_frames": r["ok_frames"],
                "effective": r["effective"], "dir": r["dir"],
            })
        out = {
            "type": "g6_reactor_prescan",
            "node0_cpulist": node0_cpus,
            "server_cpus_used": a.server_cpus,
            "client_cpus_used": a.client_cpus,
            "conns": a.conns, "payload": a.payload,
            "warmup_s": a.warmup_s, "measure_s": a.measure_s,
            "authoritative": (a.warmup_s >= 30.0 and a.measure_s >= 120.0),
            "results": results,
            "note": "Freeze chosen reactor count explicitly into formal pair "
                    "runs; prescan does not auto-pick formal parameters.",
        }
        out_path = os.path.join(self.out, "prescan_result.json")
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(out, f, indent=2)
        print(json.dumps(out, indent=2))


def build_arg_parser():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("command", choices=["pair", "prescan"])
    ap.add_argument("--server-bin", required=True)
    ap.add_argument("--e-server-bin", default="",
                    help="Optional separate zero-dependency E binary")
    ap.add_argument("--client-bin", required=True)
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--candidate", default="H", choices=["H", "T", "AUTO"])
    ap.add_argument("--conns", type=int, default=64)
    ap.add_argument("--payload", type=int, default=56)
    ap.add_argument("--rate", type=int, default=0)
    ap.add_argument("--warmup-s", type=float, default=30.0)
    ap.add_argument("--measure-s", type=float, default=120.0)
    ap.add_argument("--pairs", type=int, default=5)
    ap.add_argument("--ee-pairs", type=int, default=5)
    ap.add_argument("--max-rtt-samples", type=int, default=2000000)
    ap.add_argument("--bootstrap-iters", type=int, default=10000)
    ap.add_argument("--seed", type=int, default=20261225)
    ap.add_argument("--noise-budget-pct", type=float, default=5.0)
    ap.add_argument("--rtt-p50-ratio", type=float, default=1.05)
    ap.add_argument("--rtt-p99-ratio", type=float, default=1.05)
    ap.add_argument("--rtt-p999-ratio", type=float, default=1.10)
    ap.add_argument("--max-abs-p99-ms", type=float, default=2.0)
    ap.add_argument("--max-abs-p999-ms", type=float, default=10.0)
    ap.add_argument("--cpu-gain-ratio", type=float, default=0.90)
    ap.add_argument("--syscall-gain-ratio", type=float, default=0.90)
    ap.add_argument("--other-branch-max", type=float, default=1.05)
    ap.add_argument("--min-tput-ratio", type=float, default=0.97)
    ap.add_argument("--max-rss-delta-per-conn-b", type=float, default=128.0)
    ap.add_argument("--run-syscalls", action="store_true")
    ap.add_argument("--syscall-pairs", type=int, default=3)
    ap.add_argument("--syscall-measure-s", type=float, default=10.0)
    ap.add_argument("--server-cpus", default="")
    ap.add_argument("--client-cpus", default="")
    ap.add_argument("--bind", default="127.0.0.1")
    ap.add_argument("--client-host", default="127.0.0.1")
    ap.add_argument("--reactors", type=int, default=8)
    ap.add_argument("--reactor-list", default="8,10,16")
    ap.add_argument("--max-conn", type=int, default=100000)
    ap.add_argument("--idle-ms", type=int, default=120000)
    ap.add_argument("--assembly-ms", type=int, default=10000)
    ap.add_argument("--ring-entries", type=int, default=256)
    ap.add_argument("--drain-ms", type=int, default=5000)
    ap.add_argument("--server-start-timeout-s", type=float, default=60.0)
    ap.add_argument("--payload-max", type=int, default=0)
    return ap


def main():
    args = build_arg_parser().parse_args()
    runner = Runner(args)
    if args.command == "pair":
        return runner.cmd_pair()
    runner.cmd_prescan()
    return 0


if __name__ == "__main__":
    sys.exit(main())
