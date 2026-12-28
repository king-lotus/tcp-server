#!/usr/bin/env python3
"""G6 V11 4K-tier capacity and stability harness (stdlib Python 3 only).

4K tier requirements enforced by this harness (acceptance.md §3.4, spec.md §5):
- Server binary must be compiled with TCP_SERVER_MAX_FRAME_PAYLOAD=4088 and
  report max_frame_payload=4088, rbuf_capacity=4096, wbuf_capacity=4096 on
  start; otherwise this script aborts rather than mislabelling the tier.
- 100k warm-up then 1M live, 2 rounds >=60 min steady each.
- Rotating 0.1% of target per minute for sampled echo plus a pure silent
  slice of --silent-fixed connections never selected for echo.
- Server idle_timeout_ms is explicitly set above total soak duration
  (silent-control override); frame_assembly_timeout_ms=10000 per §5 item 5.
- Server and client run as separate processes and bind disjoint cpusets
  (--server-cpus in NUMA node 0, --client-cpus outside it). Client uses
  127.x.y.z multi-source binding (--multi-src 1) so 1M loopback connections
  work without root sysctl/port-range edits.
- RSS series: server smaps_rollup (from server JSONL and independent runner
  reads of /proc/<pid>/smaps_rollup) kept strictly separate from client RSS.
  First-10-min vs last-10-min steady-state median server RSS growth <=2%.
  Leases/resources return to 0 on exit: conns==0, buffer_bytes==0,
  live_rings==0, total_ring_opens==total_ring_closes (pool retention allowed).

--compare E_REPORT H_REPORT combines two completed v11 reports into the
1M total RSS H/E <=1.05 and per-connection RSS H-E <=128 B comparison.
Short smoke runs set authoritative=false and gate_verdict=non_authoritative_smoke.
"""

import argparse
import json
import math
import os
import signal
import statistics
import subprocess
import sys
import time

BACKENDS = {
    "E": {"policy": "epoll", "rx": 0, "tx": 0, "eff": "E"},
    "H": {"policy": "require_uring", "rx": 1, "tx": 1, "eff": "H"},
    "AUTO": {"policy": "auto", "rx": 1, "tx": 1, "eff": "H"},
}


def mono_ns():
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC)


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


def proc_smaps_rss_kb(pid):
    try:
        with open(f"/proc/{pid}/smaps_rollup", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("Rss:"):
                    return int(line.split()[1])
    except OSError:
        return None
    return None


def median_in_window(series, t0, t1):
    vals = [r for (t, r) in series if t0 <= t <= t1 and r is not None]
    return statistics.median(vals) if vals else None


def interp_field(samples, t_ns, key):
    pts = sorted((s["mono_ns"], s[key]) for s in samples if key in s)
    if not pts:
        return 0.0
    if t_ns <= pts[0][0]:
        return float(pts[0][1])
    if t_ns >= pts[-1][0]:
        return float(pts[-1][1])
    for i in range(1, len(pts)):
        if pts[i][0] >= t_ns:
            t1, v1 = pts[i]
            t0, v0 = pts[i - 1]
            return v0 + (v1 - v0) * (t_ns - t0) / max(1.0, t1 - t0)
    return float(pts[-1][1])


def run_round(a, round_idx, out_dir):
    os.makedirs(out_dir, exist_ok=True)
    prof = BACKENDS[a.backend]
    stats_path = os.path.join(out_dir, "server_stats.jsonl")
    dur_s = int(round(a.round_min * 60))
    ramp_s = a.target / max(1, a.connect_rate)
    life_s = a.warm_hold_s + ramp_s + dur_s + 5.0
    idle_ms = a.idle_ms if a.idle_ms > 0 else int((life_s + 600.0) * 1000)
    srv_stats_ms = max(100, int(a.stats_ms * 1000))

    srv_cmd = (["taskset", "-c", a.server_cpus] if a.server_cpus else []) + [
        a.server_bin, "--bind", a.bind, "--port", "0",
        "--policy", prof["policy"], "--rx", str(prof["rx"]),
        "--tx", str(prof["tx"]), "--reactors", str(a.reactors),
        "--max-conn", str(a.max_conn), "--idle-ms", str(idle_ms),
        "--assembly-ms", str(a.assembly_ms), "--stats-ms", str(srv_stats_ms),
        "--stats-file", stats_path, "--drain-ms", str(a.drain_ms),
    ]
    srv_log = open(os.path.join(out_dir, "server_stderr.log"), "w",
                   encoding="utf-8")
    sproc = subprocess.Popen(srv_cmd, stdout=srv_log, stderr=srv_log)
    start_obj = None
    deadline = time.time() + 60
    while time.time() < deadline:
        for obj in read_jsonl(stats_path):
            if obj.get("type") == "start":
                start_obj = obj
                break
        if start_obj:
            break
        if sproc.poll() is not None:
            srv_log.close()
            raise RuntimeError(f"round {round_idx}: server exited early")
        time.sleep(0.1)
    if not start_obj:
        sproc.kill()
        sproc.wait()
        raise RuntimeError(f"round {round_idx}: server start timeout")

    try:
        if start_obj["effective"] != prof["eff"]:
            raise RuntimeError(f"wrong effective {start_obj['effective']}")
        if (start_obj["max_frame_payload"] != 4088 or
                start_obj["rbuf_capacity"] != 4096 or
                start_obj["wbuf_capacity"] != 4096):
            raise RuntimeError(
                f"server not 4K tier: mfp={start_obj['max_frame_payload']} "
                f"rbuf={start_obj['rbuf_capacity']} "
                f"wbuf={start_obj['wbuf_capacity']}")
        if idle_ms <= life_s * 1000:
            raise RuntimeError(f"idle_ms {idle_ms} not above lifetime {life_s}s")

        time.sleep(1.0)
        empty_samples = [s for s in read_jsonl(stats_path)
                         if s.get("type") == "sample"]
        empty_smaps_kb = (statistics.median(s["smaps_rss_kb"]
                                            for s in empty_samples)
                          if empty_samples else None)

        sample_count = max(1, int(round(a.target * a.sample_pct_per_min / 100.0)))
        summary_path = os.path.join(out_dir, "client_summary.json")
        client_log = os.path.join(out_dir, "client_hold_samples.jsonl")
        warm_conns = min(a.warm_conns, a.target)
        sample_every_ms = a.sample_every_ms if a.sample_every_ms > 0 else (
            60000 if a.round_min >= 60.0
            else max(500, int(dur_s * 1000 / 4)))
        ccmd = (["taskset", "-c", a.client_cpus] if a.client_cpus else []) + [
            a.client_bin, "--mode", "hold", "--host", a.bind,
            "--port", str(start_obj["port"]), "--target", str(a.target),
            "--warm-conns", str(warm_conns), "--warm-hold-s",
            str(int(a.warm_hold_s)), "--duration-s", str(dur_s),
            "--connect-rate", str(a.connect_rate),
            "--sample-count", str(sample_count), "--sample-every-ms",
            str(sample_every_ms),
            "--stats-ms", str(a.stats_ms * 1000),
            "--silent-fixed", str(a.silent_fixed), "--multi-src",
            "1" if a.multi_src else "0", "--payload", str(a.payload),
            "--summary", summary_path, "--log", client_log,
        ]
        clog = open(os.path.join(out_dir, "client_stdout.log"), "w",
                    encoding="utf-8")
        cproc = subprocess.Popen(ccmd, stdout=clog, stderr=subprocess.STDOUT)
        runner_rss_series = []
        rss_interval_s = max(0.5, min(30.0, (dur_s + a.warm_hold_s) / 60.0))
        next_rss = time.monotonic() + rss_interval_s
        try:
            while cproc.poll() is None:
                now_m = time.monotonic()
                if now_m >= next_rss:
                    r = proc_smaps_rss_kb(start_obj["pid"])
                    runner_rss_series.append([mono_ns(), r])
                    next_rss = now_m + rss_interval_s
                time.sleep(min(0.5, rss_interval_s / 4.0))
            cproc.wait(timeout=30)
        finally:
            clog.close()
        with open(summary_path, "r", encoding="utf-8") as f:
            cs = json.load(f)
    finally:
        if sproc.poll() is None:
            try:
                sproc.send_signal(signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                sproc.wait(timeout=a.drain_ms / 1000.0 + 60.0)
            except subprocess.TimeoutExpired:
                sproc.kill()
                sproc.wait(timeout=20)
        srv_log.close()

    srv_all = read_jsonl(stats_path)
    samples = [s for s in srv_all if s.get("type") == "sample"]
    finals = [s for s in srv_all if s.get("type") == "final"]
    fin = finals[-1] if finals else {}

    t0 = cs["steady_start_ns"]
    t1 = cs["t_end_ns"]
    total_steady_s = (t1 - t0) / 1e9
    auth_windows = total_steady_s >= 1200.0
    first_end = t0 + 600.0 * 1e9 if auth_windows else t0 + 0.25 * (t1 - t0)
    last_start = (t1 - 600.0 * 1e9 if auth_windows
                  else t1 - 0.25 * (t1 - t0))

    first_med = median_in_window(runner_rss_series, t0, first_end)
    last_med = median_in_window(runner_rss_series, last_start, t1)
    first_cnt = sum(1 for t, r in runner_rss_series
                    if t0 <= t <= first_end and r is not None)
    last_cnt = sum(1 for t, r in runner_rss_series
                   if last_start <= t <= t1 and r is not None)
    growth_pct = (((last_med / first_med) - 1.0) * 100.0
                  if first_med and last_med else None)

    steady_med_smaps = median_in_window(
        [(s["mono_ns"], s["smaps_rss_kb"]) for s in samples], t0, t1)
    steady_med_vmrss = median_in_window(
        [(s["mono_ns"], s["rss_kb"]) for s in samples], t0, t1)
    rss_per_conn_b = ((steady_med_smaps - empty_smaps_kb) * 1024.0 /
                      max(1, a.target)
                      if steady_med_smaps is not None and
                      empty_smaps_kb is not None
                      else None)

    hold_rows = read_jsonl(client_log)
    sb_rows = [r for r in hold_rows if r.get("kind") == "steady_begin"]
    live_at_start = sb_rows[-1]["alive"] if sb_rows else -1
    srv_rej_delta = (interp_field(samples, t1, "rejected") -
                     interp_field(samples, t0, "rejected"))
    srv_bb_delta = (interp_field(samples, t1, "bb_rej") -
                    interp_field(samples, t0, "bb_rej"))
    srv_ip_delta = (interp_field(samples, t1, "ip_rej") -
                    interp_field(samples, t0, "ip_rej"))
    srv_aborted_delta = (interp_field(samples, t1, "aborted") -
                         interp_field(samples, t0, "aborted"))
    srv_qdrop_delta = (interp_field(samples, t1, "queue_drops") -
                       interp_field(samples, t0, "queue_drops"))

    leases_zero = (fin.get("conns") == 0 and fin.get("buffer_bytes") == 0 and
                   fin.get("live_rings") == 0 and
                   fin.get("opens") == fin.get("closes"))
    clean_counters = (
        live_at_start == a.target and cs["alive_at_stop"] == a.target and
        cs["unexpected_disconnects"] == 0 and cs["open_fail"] == 0 and
        cs["unsolicited"] == 0 and cs["sample_err"] == 0 and
        cs["sample_timeouts"] == 0 and srv_rej_delta == 0 and
        srv_bb_delta == 0 and srv_ip_delta == 0 and
        srv_aborted_delta == 0 and srv_qdrop_delta == 0 and
        (fin.get("unexpected_cqes") or 0) == 0)
    rss_growth_ok = (growth_pct is not None and growth_pct <= 2.0 and
                     first_cnt >= (5 if auth_windows else 2) and
                     last_cnt >= (5 if auth_windows else 2))

    authoritative = (a.target >= 1000000 and warm_conns >= 100000 and
                     a.round_min >= 60.0 and auth_windows and
                     idle_ms > dur_s * 1000 and first_cnt >= 5 and
                     last_cnt >= 5)
    round_ok = clean_counters and leases_zero and rss_growth_ok
    res = {
        "round": round_idx,
        "backend": a.backend,
        "target": a.target,
        "warm_conns": warm_conns,
        "sample_count_per_round_window": sample_count,
        "sample_every_ms": sample_every_ms,
        "silent_fixed": a.silent_fixed,
        "idle_timeout_ms": idle_ms,
        "rbuf_capacity": start_obj["rbuf_capacity"],
        "wbuf_capacity": start_obj["wbuf_capacity"],
        "max_frame_payload": start_obj["max_frame_payload"],
        "steady_duration_s": total_steady_s,
        "steady_live_at_start": live_at_start,
        "client_alive_at_stop": cs["alive_at_stop"],
        "empty_smaps_rss_kb": empty_smaps_kb,
        "steady_median_smaps_rss_kb": steady_med_smaps,
        "steady_median_vmrss_kb": steady_med_vmrss,
        "rss_per_conn_delta_bytes": rss_per_conn_b,
        "rss_first_window_median_kb": first_med,
        "rss_last_window_median_kb": last_med,
        "rss_first_window_samples": first_cnt,
        "rss_last_window_samples": last_cnt,
        "rss_last10_over_first10_pct": growth_pct,
        "rss_growth_ok": rss_growth_ok,
        "clean_counters_ok": clean_counters,
        "leases_zero_on_exit": leases_zero,
        "server_rejected_steady_delta": srv_rej_delta,
        "server_bb_rej_steady_delta": srv_bb_delta,
        "server_ip_rej_steady_delta": srv_ip_delta,
        "server_aborted_steady_delta": srv_aborted_delta,
        "server_queue_drops_steady_delta": srv_qdrop_delta,
        "server_final": {
            "conns": fin.get("conns"), "buffer_bytes": fin.get("buffer_bytes"),
            "live_rings": fin.get("live_rings"), "opens": fin.get("opens"),
            "closes": fin.get("closes"),
            "unexpected_cqes": fin.get("unexpected_cqes"),
        },
        "client_summary": cs,
        "runner_rss_series_len": len(runner_rss_series),
        "authoritative": authoritative,
        "round_verdict": "pass" if round_ok else "fail",
    }
    with open(os.path.join(out_dir, "round_result.json"), "w",
              encoding="utf-8") as f:
        json.dump(res, f, indent=2)
    return res


def compare_reports(e_path, h_path, out_path=None):
    with open(e_path, "r", encoding="utf-8") as f:
        er = json.load(f)
    with open(h_path, "r", encoding="utf-8") as f:
        hr = json.load(f)
    e_med = statistics.median(r["steady_median_smaps_rss_kb"]
                              for r in er["rounds"] if r["steady_median_smaps_rss_kb"])
    h_med = statistics.median(r["steady_median_smaps_rss_kb"]
                              for r in hr["rounds"] if r["steady_median_smaps_rss_kb"])
    ratio = h_med / e_med if e_med else None
    e_pc = statistics.median(r["rss_per_conn_delta_bytes"]
                             for r in er["rounds"]
                             if r["rss_per_conn_delta_bytes"] is not None)
    h_pc = statistics.median(r["rss_per_conn_delta_bytes"]
                             for r in hr["rounds"]
                             if r["rss_per_conn_delta_bytes"] is not None)
    pc_diff_b = (h_pc - e_pc) if (h_pc is not None and e_pc is not None) else None
    both_auth = bool(er.get("authoritative") and hr.get("authoritative"))
    ok = (ratio is not None and ratio <= 1.05 and
          pc_diff_b is not None and pc_diff_b <= 128.0)
    out = {
        "type": "g6_v11_rss_comparison",
        "e_report": e_path, "h_report": h_path,
        "e_1m_median_smaps_kb": e_med, "h_1m_median_smaps_kb": h_med,
        "h_over_e_rss_ratio": ratio,
        "e_rss_per_conn_b": e_pc, "h_rss_per_conn_b": h_pc,
        "h_minus_e_rss_per_conn_b": pc_diff_b,
        "rss_1m_ratio_limit": 1.05, "rss_per_conn_limit_b": 128.0,
        "authoritative": both_auth,
        "computed_verdict": "pass" if ok else "fail",
        "gate_verdict": ("pass" if ok else "fail") if both_auth
                        else "non_authoritative_smoke",
    }
    if out_path:
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(out, f, indent=2)
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--compare", nargs=2, metavar=("E_REPORT", "H_REPORT"))
    ap.add_argument("--compare-out", default="")
    ap.add_argument("--server-bin")
    ap.add_argument("--client-bin")
    ap.add_argument("--out-dir")
    ap.add_argument("--backend", default="H", choices=list(BACKENDS))
    ap.add_argument("--bind", default="127.0.0.1")
    ap.add_argument("--target", type=int, default=1000000)
    ap.add_argument("--warm-conns", type=int, default=100000)
    ap.add_argument("--max-conn", type=int, default=0)
    ap.add_argument("--rounds", type=int, default=2)
    ap.add_argument("--round-min", type=float, default=60.0)
    ap.add_argument("--sample-pct-per-min", type=float, default=0.1)
    ap.add_argument("--sample-every-ms", type=int, default=0)
    ap.add_argument("--silent-fixed", type=int, default=1000)
    ap.add_argument("--idle-ms", type=int, default=0)
    ap.add_argument("--assembly-ms", type=int, default=10000)
    ap.add_argument("--payload", type=int, default=4088)
    ap.add_argument("--reactors", type=int, default=8)
    ap.add_argument("--drain-ms", type=int, default=10000)
    ap.add_argument("--connect-rate", type=int, default=20000)
    ap.add_argument("--warm-hold-s", type=float, default=60.0)
    ap.add_argument("--stats-ms", type=int, default=10)
    ap.add_argument("--multi-src", type=int, default=1)
    ap.add_argument("--server-cpus", default="")
    ap.add_argument("--client-cpus", default="")
    args = ap.parse_args()

    if args.compare:
        print(json.dumps(compare_reports(args.compare[0], args.compare[1],
                                         args.compare_out or None), indent=2))
        return 0

    if not args.server_bin or not args.client_bin or not args.out_dir:
        ap.error("--server-bin, --client-bin and --out-dir are required")
    if args.max_conn <= 0:
        args.max_conn = args.target + 10000
    os.makedirs(args.out_dir, exist_ok=True)

    rounds = []
    for r in range(args.rounds):
        res = run_round(args, r + 1,
                        os.path.join(args.out_dir, f"round_{r + 1}"))
        rounds.append(res)

    all_auth = len(rounds) >= 2 and all(r["authoritative"] for r in rounds)
    all_ok = all(r["round_verdict"] == "pass" for r in rounds)
    report = {
        "type": "g6_v11_report",
        "backend": args.backend,
        "tier": "4K tier (TCP_SERVER_MAX_FRAME_PAYLOAD=4088, R+W=8 KiB)",
        "target": args.target,
        "warm_conns": args.warm_conns,
        "rounds_requested": args.rounds,
        "round_min_requested": args.round_min,
        "server_cpus": args.server_cpus,
        "client_cpus": args.client_cpus,
        "authoritative": all_auth,
        "computed_verdict": "pass" if all_ok else "fail",
        "gate_verdict": ("pass" if all_ok else "fail") if all_auth
                        else "non_authoritative_smoke",
        "rounds": rounds,
    }
    out_file = os.path.join(args.out_dir, "v11_report.json")
    with open(out_file, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    print(json.dumps({k: report[k] for k in
                      ["backend", "tier", "authoritative", "gate_verdict",
                       "computed_verdict"]}, indent=2))
    print(f"report: {out_file}")
    if not all_auth:
        return 0
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
