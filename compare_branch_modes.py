#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import argparse
import random
import socket
import threading
import time
from collections import defaultdict

EOL = "\n"


def normalize(resp: str) -> str:
    return resp.strip()


def is_ok(resp: str) -> bool:
    return normalize(resp).upper().startswith("OK")


def parse_value(resp: str):
    parts = normalize(resp).split()
    if len(parts) >= 3 and parts[0].upper() == "OK" and parts[1].upper() == "VALUE":
        try:
            return int(parts[2])
        except ValueError:
            return None
    for token in reversed(parts):
        try:
            return int(token)
        except ValueError:
            continue
    return None


def percentile(values, p):
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = int((len(ordered) - 1) * p)
    return ordered[idx]


class SessionClient:
    def __init__(self, host: str, port: int, connect_timeout: float, socket_timeout: float, debug: bool = False):
        self.host = host
        self.port = port
        self.connect_timeout = connect_timeout
        self.socket_timeout = socket_timeout
        self.debug = debug
        self.sock = None
        self.buf = b""

    def _readline(self) -> str:
        while b"\n" not in self.buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("server closed connection")
            self.buf += chunk
        line, self.buf = self.buf.split(b"\n", 1)
        return line.decode("utf-8", errors="replace")

    def connect(self):
        self.sock = socket.create_connection((self.host, self.port), timeout=self.connect_timeout)
        self.sock.settimeout(self.socket_timeout)
        greeting = self._readline().strip()
        if self.debug:
            print("[DBG] <<<", greeting)
        return greeting

    def request(self, command: str) -> str:
        if not self.sock:
            raise RuntimeError("not connected")
        if self.debug:
            print("[DBG] >>>", command.strip())
        self.sock.sendall(command.encode("utf-8"))
        resp = self._readline()
        if self.debug:
            print("[DBG] <<<", resp.strip())
        return resp

    def close(self):
        if self.sock:
            try:
                self.sock.close()
            except Exception:
                pass
            self.sock = None


class BenchStats:
    def __init__(self):
        self.round_success = 0
        self.round_fail = 0
        self.rpc_fail = 0
        self.exceptions = 0
        self.abort_responses = 0
        self.retry_attempts = 0
        self.lat_ms = []
        self.key_commits = defaultdict(int)

    def merge(self, other: "BenchStats"):
        self.round_success += other.round_success
        self.round_fail += other.round_fail
        self.rpc_fail += other.rpc_fail
        self.exceptions += other.exceptions
        self.abort_responses += other.abort_responses
        self.retry_attempts += other.retry_attempts
        self.lat_ms.extend(other.lat_ms)
        for key, value in other.key_commits.items():
            self.key_commits[key] += value


class RoundResult:
    def __init__(self, status: str, committed: bool = False, needs_reset: bool = False):
        self.status = status
        self.committed = committed
        self.needs_reset = needs_reset


def cmd(name: str) -> str:
    return name + EOL


def cmd_get(key: str) -> str:
    return f"GET {key}{EOL}"


def cmd_put(key: str, value: str) -> str:
    return f"PUT {key} {value}{EOL}"


def cmd_bfork(count: int, parent_branch_id: int = 0) -> str:
    if parent_branch_id:
        return f"BFORK {count} {parent_branch_id}{EOL}"
    return f"BFORK {count}{EOL}"


def cmd_bget(branch_id: int, key: str) -> str:
    return f"BGET {branch_id} {key}{EOL}"


def cmd_bput(branch_id: int, key: str, value: str) -> str:
    return f"BPUT {branch_id} {key} {value}{EOL}"


def cmd_bwinner(branch_id: int) -> str:
    return f"BWINNER {branch_id}{EOL}"


def parse_branch_ids(resp: str):
    parts = normalize(resp).split()
    if len(parts) < 3 or parts[0].upper() != "OK" or parts[1].upper() != "BRANCHES":
        return []
    ids = []
    for token in parts[2:]:
        try:
            ids.append(int(token))
        except ValueError:
            return []
    return ids


def preload_keys(host: str, port: int, connect_timeout: float, socket_timeout: float, keys, max_retries: int = 5):
    last_error = None
    for _ in range(max_retries + 1):
        cli = SessionClient(host, port, connect_timeout, socket_timeout)
        cli.connect()
        try:
            if not is_ok(cli.request(cmd("START"))):
                last_error = RuntimeError("preload START failed")
                continue
            failed = False
            for key in keys:
                resp = cli.request(cmd_put(key, "0"))
                if not is_ok(resp):
                    last_error = RuntimeError(f"preload PUT failed for {key}: {resp.strip()}")
                    failed = True
                    break
            if failed:
                safe_abort(cli)
                continue
            resp = cli.request(cmd("COMMIT"))
            if is_ok(resp):
                return
            last_error = RuntimeError(f"preload COMMIT failed: {resp.strip()}")
            safe_abort(cli)
        finally:
            cli.close()
    if last_error:
        raise last_error
    raise RuntimeError("preload failed")


def verify_values(host: str, port: int, connect_timeout: float, socket_timeout: float, expected_map, init_val: int = 0):
    cli = SessionClient(host, port, connect_timeout, socket_timeout)
    cli.connect()
    mismatches = []
    try:
        start_resp = cli.request(cmd("START"))
        if not is_ok(start_resp):
            raise RuntimeError(f"verify START failed: {start_resp.strip()}")
        for key, expected_inc in expected_map.items():
            resp = cli.request(cmd_get(key))
            value = parse_value(resp)
            expected = init_val + expected_inc
            if value != expected:
                mismatches.append((key, expected, value, resp.strip()))
        cli.request(cmd("ABORT"))
    finally:
        cli.close()
    return mismatches


def safe_abort(cli: SessionClient):
    try:
        cli.request(cmd("ABORT"))
    except Exception:
        pass


def reconnect_client(cli: SessionClient, args):
    cli.close()
    new_cli = SessionClient(args.host, args.port, args.connect_timeout, args.socket_timeout, args.debug)
    new_cli.connect()
    return new_cli


def reset_flat_clients(clients, args):
    for idx, cli in enumerate(clients):
        clients[idx] = reconnect_client(cli, args)


def run_flat_round(clients, key: str, branch_count: int, winner_slot: int) -> RoundResult:
    active_slots = []
    saw_abort = False
    cleanup_needed = True

    try:
        for slot in range(branch_count):
            cli = clients[slot]
            resp = cli.request(cmd("START"))
            if not is_ok(resp):
                return RoundResult("error", committed=False, needs_reset=True)
            active_slots.append(slot)

            resp = cli.request(cmd_get(key))
            if normalize(resp).upper().startswith("ERR ABORT"):
                saw_abort = True
                return RoundResult("abort", committed=False, needs_reset=True)
            current = parse_value(resp)
            if current is None:
                return RoundResult("error", committed=False, needs_reset=True)

            resp = cli.request(cmd_put(key, str(current + 1)))
            if is_ok(resp):
                continue
            if normalize(resp).upper().startswith("ERR ABORT"):
                saw_abort = True
                return RoundResult("abort", committed=False, needs_reset=True)
            return RoundResult("error", committed=False, needs_reset=True)

        winner_cli = clients[winner_slot]
        resp = winner_cli.request(cmd("COMMIT"))
        active_slots.remove(winner_slot)
        if is_ok(resp):
            for slot in active_slots:
                abort_resp = clients[slot].request(cmd("ABORT"))
                if not is_ok(abort_resp):
                    return RoundResult("ok", committed=True, needs_reset=True)
            active_slots.clear()
            cleanup_needed = False
            return RoundResult("ok", committed=True, needs_reset=False)
        if normalize(resp).upper().startswith("ERR ABORT"):
            saw_abort = True
            return RoundResult("abort", committed=False, needs_reset=True)
        return RoundResult("error", committed=False, needs_reset=True)
    finally:
        if cleanup_needed:
            for slot in active_slots:
                safe_abort(clients[slot])


def run_tree_round(cli: SessionClient, key: str, branch_count: int, winner_slot: int) -> RoundResult:
    resp = cli.request(cmd("ROOT_START"))
    if not is_ok(resp):
        return RoundResult("error", committed=False)

    resp = cli.request(cmd_bfork(branch_count))
    branch_ids = parse_branch_ids(resp)
    if len(branch_ids) != branch_count:
        cli.request(cmd("ROOT_ABORT"))
        return RoundResult("error", committed=False)

    for branch_id in branch_ids:
        resp = cli.request(cmd_bget(branch_id, key))
        current = parse_value(resp)
        if current is None:
            cli.request(cmd("ROOT_ABORT"))
            return RoundResult("error", committed=False)

        resp = cli.request(cmd_bput(branch_id, key, str(current + 1)))
        if not is_ok(resp):
            cli.request(cmd("ROOT_ABORT"))
            return RoundResult("error", committed=False)

    winner_branch_id = branch_ids[winner_slot]
    resp = cli.request(cmd_bwinner(winner_branch_id))
    if not is_ok(resp):
        cli.request(cmd("ROOT_ABORT"))
        return RoundResult("error", committed=False)

    resp = cli.request(cmd("ROOT_COMMIT"))
    if is_ok(resp):
        return RoundResult("ok", committed=True)
    if normalize(resp).upper().startswith("ERR ABORT"):
        return RoundResult("abort", committed=False)
    return RoundResult("error", committed=False)


def worker(mode: str, tid: int, args, keys, agg_result: BenchStats, lock: threading.Lock):
    rng = random.Random(args.seed + tid)
    stats = BenchStats()
    flat_clients = []
    tree_cli = None

    try:
        if mode == "flat":
            for _ in range(args.branch_count):
                cli = SessionClient(args.host, args.port, args.connect_timeout, args.socket_timeout, args.debug)
                cli.connect()
                flat_clients.append(cli)
        else:
            tree_cli = SessionClient(args.host, args.port, args.connect_timeout, args.socket_timeout, args.debug)
            tree_cli.connect()
    except Exception:
        stats.rpc_fail += 1
        for cli in flat_clients:
            cli.close()
        if tree_cli:
            tree_cli.close()
        with lock:
            agg_result.merge(stats)
        return

    try:
        for _ in range(args.rounds_per_thread):
            key = keys[rng.randrange(len(keys))]
            winner_slot = rng.randrange(args.branch_count)
            t0 = time.perf_counter()
            success = False
            committed = False
            try:
                attempt = 0
                while True:
                    if mode == "flat":
                        round_result = run_flat_round(flat_clients, key, args.branch_count, winner_slot)
                    else:
                        round_result = run_tree_round(tree_cli, key, args.branch_count, winner_slot)

                    if mode == "flat" and round_result.needs_reset:
                        reset_flat_clients(flat_clients, args)

                    committed = committed or round_result.committed

                    if round_result.committed:
                        success = True
                        break
                    if round_result.status == "abort":
                        stats.abort_responses += 1
                        if attempt >= args.max_retries:
                            break
                        attempt += 1
                        stats.retry_attempts += 1
                        if args.retry_backoff_ms > 0:
                            time.sleep(args.retry_backoff_ms / 1000.0)
                        continue
                    break
            except Exception:
                stats.exceptions += 1
            finally:
                stats.lat_ms.append((time.perf_counter() - t0) * 1000.0)

            if committed:
                stats.round_success += 1
                stats.key_commits[key] += 1
            else:
                stats.round_fail += 1
    finally:
        for cli in flat_clients:
            cli.close()
        if tree_cli:
            tree_cli.close()
        with lock:
            agg_result.merge(stats)


def run_mode(mode: str, args, keys):
    stats = BenchStats()
    lock = threading.Lock()
    threads = []

    t0 = time.perf_counter()
    for tid in range(args.threads):
        th = threading.Thread(target=worker, args=(mode, tid, args, keys[tid], stats, lock), daemon=True)
        threads.append(th)
        th.start()
    for th in threads:
        th.join()
    elapsed = time.perf_counter() - t0
    return stats, elapsed


def print_report(mode: str, stats: BenchStats, elapsed: float):
    total_rounds = stats.round_success + stats.round_fail
    rps = total_rounds / elapsed if elapsed > 0 else 0.0
    print(f"\n===== {mode.upper()} =====")
    print(f"total_rounds      : {total_rounds}")
    print(f"elapsed_sec       : {elapsed:.3f}")
    print(f"rounds_per_sec    : {rps:.1f}")
    print(f"round_success/fail: {stats.round_success}/{stats.round_fail}")
    print(f"rpc_fail          : {stats.rpc_fail}")
    print(f"exceptions        : {stats.exceptions}")
    print(f"abort_responses   : {stats.abort_responses}")
    print(f"retry_attempts    : {stats.retry_attempts}")
    print(f"latency_p50_ms    : {percentile(stats.lat_ms, 0.50):.3f}")
    print(f"latency_p95_ms    : {percentile(stats.lat_ms, 0.95):.3f}")
    print(f"latency_p99_ms    : {percentile(stats.lat_ms, 0.99):.3f}")


def parse_args():
    parser = argparse.ArgumentParser(description="Compare flat candidate probing vs tree transaction probing.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=19090)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--rounds-per-thread", type=int, default=100)
    parser.add_argument("--branch-count", type=int, default=4)
    parser.add_argument("--hot-keys", type=int, default=8)
    parser.add_argument("--key-prefix", default="cmpk_")
    parser.add_argument("--key-scope", choices=["isolated", "shared"], default="isolated")
    parser.add_argument("--connect-timeout", type=float, default=3.0)
    parser.add_argument("--socket-timeout", type=float, default=5.0)
    parser.add_argument("--max-retries", type=int, default=3)
    parser.add_argument("--retry-backoff-ms", type=float, default=0.0)
    parser.add_argument("--seed", type=int, default=20260417)
    parser.add_argument("--mode", choices=["flat", "tree", "both"], default="both")
    parser.add_argument("--debug", action="store_true")
    return parser.parse_args()


def main():
    args = parse_args()
    if args.key_scope == "isolated":
        keys_by_thread = [
            [f"{args.key_prefix}t{tid}_{idx}" for idx in range(args.hot_keys)]
            for tid in range(args.threads)
        ]
    else:
        shared_keys = [f"{args.key_prefix}{idx}" for idx in range(args.hot_keys)]
        keys_by_thread = [list(shared_keys) for _ in range(args.threads)]
    all_keys = []
    for key_list in keys_by_thread:
        all_keys.extend(key_list)
    all_keys = list(dict.fromkeys(all_keys))

    print(f"[INFO] target={args.host}:{args.port}")
    print(f"[INFO] threads={args.threads}, rounds/thread={args.rounds_per_thread}")
    print(f"[INFO] branch_count={args.branch_count}, hot_keys={args.hot_keys}")
    print(f"[INFO] key_scope={args.key_scope}")
    print(f"[INFO] max_retries={args.max_retries}, retry_backoff_ms={args.retry_backoff_ms}")

    preload_keys(args.host, args.port, args.connect_timeout, args.socket_timeout, all_keys)
    print(f"[INFO] preload done: {len(all_keys)} keys reset to 0")

    reports = {}
    if args.mode in {"flat", "both"}:
        flat_stats, flat_elapsed = run_mode("flat", args, keys_by_thread)
        reports["flat"] = (flat_stats, flat_elapsed)
        print_report("flat", flat_stats, flat_elapsed)
        mismatches = verify_values(args.host, args.port, args.connect_timeout, args.socket_timeout, flat_stats.key_commits)
        if mismatches:
            print("[FAIL] flat verification mismatches detected")
            for key, expected, actual, raw in mismatches[:10]:
                print(f"  key={key} expected={expected} actual={actual} raw={raw}")
            return
        print("[PASS] flat verification passed")

        preload_keys(args.host, args.port, args.connect_timeout, args.socket_timeout, all_keys)
        print(f"[INFO] keys reset before tree run")

    if args.mode in {"tree", "both"}:
        tree_stats, tree_elapsed = run_mode("tree", args, keys_by_thread)
        reports["tree"] = (tree_stats, tree_elapsed)
        print_report("tree", tree_stats, tree_elapsed)
        mismatches = verify_values(args.host, args.port, args.connect_timeout, args.socket_timeout, tree_stats.key_commits)
        if mismatches:
            print("[FAIL] tree verification mismatches detected")
            for key, expected, actual, raw in mismatches[:10]:
                print(f"  key={key} expected={expected} actual={actual} raw={raw}")
            return
        print("[PASS] tree verification passed")

    if "flat" in reports and "tree" in reports:
        flat_stats, flat_elapsed = reports["flat"]
        tree_stats, tree_elapsed = reports["tree"]
        flat_rps = (flat_stats.round_success + flat_stats.round_fail) / flat_elapsed if flat_elapsed > 0 else 0.0
        tree_rps = (tree_stats.round_success + tree_stats.round_fail) / tree_elapsed if tree_elapsed > 0 else 0.0
        speedup = tree_rps / flat_rps if flat_rps > 0 else 0.0
        print("\n===== SUMMARY =====")
        print(f"flat_rounds_per_sec : {flat_rps:.1f}")
        print(f"tree_rounds_per_sec : {tree_rps:.1f}")
        print(f"tree_vs_flat_speedup: {speedup:.2f}x")


if __name__ == "__main__":
    main()
