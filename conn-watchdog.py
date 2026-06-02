#!/usr/bin/env python3
"""Hermes 连接看门狗 v3 — 多层检测 + 自动切节点 + per-platform 冷却。

设计参考 OpenClaw channel-health-monitor.ts (stale-socket / startup-grace / cooldown-cycles).
由 cronjob (no_agent=True) 每 2 分钟执行。纯 Python，零弹窗。

审查: 2026-06-02 subagent review — 修复 P0/P1 问题 (冷却失效/异常处理/时区/DIRECT移除)
"""
import json
import os
import re
import socket
import time
import subprocess
import sys
import urllib.request
from datetime import datetime, timezone, timedelta

HERMES_HOME = os.path.expanduser("~/AppData/Local/hermes")
GATEWAY_LOG = os.path.join(HERMES_HOME, "logs", "gateway.log")
AGENT_LOG = os.path.join(HERMES_HOME, "logs", "agent.log")
STATE_FILE = os.path.join(HERMES_HOME, ".conn-watchdog.json")
STATE_TMP = STATE_FILE + ".tmp"
GATEWAY_HEALTH = "http://127.0.0.1:8642/health"
PROXY_HOST = "127.0.0.1"
PROXY_PORT = 7890

# ============================================================
# Platform config
# ============================================================
PLATFORM_CONFIG = {
    "discord": {
        "inbound":      r"inbound message: platform=discord",
        "transport":    r"\[Discord\] (?:Connected|Disconnected|RESUMED|HEARTBEAT|WebSocket|gateway)",
        "transport_alt": r"discord\.gateway: Shard ID .* has successfully (?:RESUMED|connected)",  # agent.log
        "zombie_min":   10,
        "stale_min":    30,
        "recency_h":    2,
    },
    "weixin": {
        "inbound":      r"inbound message: platform=weixin",
        "transport":    r"\[Weixin\] (?:Connected|poll|inbound|WebSocket|token)",
        "zombie_min":   30,
        "stale_min":    60,
        "recency_h":    6,
    },
    "telegram": {
        "inbound":      r"inbound message: platform=telegram",
        "transport":    r"\[Telegram\] (?:Connected|poll|WebSocket|update)",
        "zombie_min":   30,
        "stale_min":    60,
        "recency_h":    6,
    },
    "qqbot": {
        "inbound":      r"\[QQBot:\d+\] (?:Ready|inbound|message)",
        "transport":    r"\[QQBot:\d+\] (?:WebSocket|Connected|Reconnected|Session resumed)",
        "zombie_min":   60,
        "stale_min":    120,
        "recency_h":    12,
    },
}

# Proxy group for node switching (Mihomo REST API)
MIHOMO_API = os.environ.get("WATCHDOG_MIHOMO_API", "http://127.0.0.1:9090")
PROXY_GROUP = os.environ.get("WATCHDOG_PROXY_GROUP", "Proxy")  # 你的代理组名
# 备选节点 — 替换为你自己的节点名，看门狗按顺序尝试
FALLBACK_NODES_RAW = os.environ.get("WATCHDOG_FALLBACK_NODES", "")
if FALLBACK_NODES_RAW:
    FALLBACK_NODES = [n.strip() for n in FALLBACK_NODES_RAW.split(",") if n.strip()]
else:
    FALLBACK_NODES = []  # 默认空，请自行填入

# Global limits
MAX_TOTAL_RESTARTS_PER_HOUR = 5
MAX_PER_PLATFORM_EVENTS_PER_HOUR = 3  # Now covers both node-switch and restart
RESTART_GRACE_MINUTES = 10
COOLDOWN_CYCLES = 2
TZ_UTC8 = timezone(timedelta(hours=8))  # All gateway logs are in UTC+8

# ============================================================
# Utility
# ============================================================

def now_utc8():
    return datetime.now(TZ_UTC8)


def parse_log_ts(ts_str):
    """Parse gateway log timestamp (assumed UTC+8)."""
    return datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ_UTC8)


def log_err(msg):
    print(f"[WATCHDOG ERROR] {msg}", flush=True)


# ============================================================
# Health checks
# ============================================================

def check_proxy():
    try:
        s = socket.create_connection((PROXY_HOST, PROXY_PORT), timeout=3)
        s.close()
        return True
    except Exception:
        return False


def get_current_node():
    import urllib.parse
    group_enc = urllib.parse.quote(PROXY_GROUP)
    try:
        req = urllib.request.Request(f"{MIHOMO_API}/proxies/{group_enc}")
        resp = urllib.request.urlopen(req, timeout=5)
        data = json.loads(resp.read())
        return data.get("now")
    except Exception:
        return None


def switch_node(node_name):
    import urllib.parse
    group_enc = urllib.parse.quote(PROXY_GROUP)
    try:
        payload = json.dumps({"name": node_name}).encode()
        req = urllib.request.Request(
            f"{MIHOMO_API}/proxies/{group_enc}",
            data=payload, method="PUT",
            headers={"Content-Type": "application/json"},
        )
        resp = urllib.request.urlopen(req, timeout=5)
        return resp.status in (200, 204)
    except Exception:
        return False


def try_fallback_nodes():
    current = get_current_node()
    for node in FALLBACK_NODES:
        if node == current:
            continue
        if switch_node(node):
            time.sleep(2)
            # Brief connectivity test: just check proxy port is still alive
            if check_proxy():
                return True, node
    return False, None


def check_gateway_http():
    try:
        req = urllib.request.Request(GATEWAY_HEALTH, method="HEAD")
        resp = urllib.request.urlopen(req, timeout=5)
        return resp.status == 200
    except Exception:
        return False


def check_gateway_busy():
    """Check if Gateway has active agent sessions in the last 3 minutes."""
    try:
        if not os.path.exists(AGENT_LOG):
            return False
        with open(AGENT_LOG, "r", encoding="utf-8", errors="replace") as f:
            lines = f.readlines()
        tail = lines[-500:] if len(lines) > 500 else lines
        cutoff = now_utc8() - timedelta(minutes=3)
        for line in tail:
            if "conversation turn:" in line:
                m = re.match(r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", line)
                if m:
                    ts = parse_log_ts(m.group(1))
                    if ts > cutoff:
                        return True
        return False
    except Exception:
        log_err("check_gateway_busy failed")
        return False


# ============================================================
# Platform health (inspired by OpenClaw evaluateChannelHealth)
# ============================================================

def get_platform_health():
    results = {}
    try:
        if not os.path.exists(GATEWAY_LOG):
            return results
        with open(GATEWAY_LOG, "r", encoding="utf-8", errors="replace") as f:
            lines = f.readlines()
        tail = lines[-3000:] if len(lines) > 3000 else lines

        # Also read agent.log for transport events (Discord RESUMED etc.)
        agent_lines = []
        if os.path.exists(AGENT_LOG):
            try:
                with open(AGENT_LOG, "r", encoding="utf-8", errors="replace") as f:
                    al = f.readlines()
                agent_lines = al[-1000:] if len(al) > 1000 else al
            except Exception:
                pass

        for name, cfg in PLATFORM_CONFIG.items():
            inbound_re = re.compile(cfg["inbound"])
            transport_re = re.compile(cfg["transport"])
            safe_name = re.escape(name)
            conn_re = re.compile(rf"✓ {safe_name} (?:connected|reconnected)")
            disc_re = re.compile(rf"✓ {safe_name} disconnected")

            last_inbound = None
            last_transport = None
            connected = None

            for line in tail:
                ts_m = re.match(r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", line)
                ts_str = ts_m.group(1) if ts_m else None
                if ts_str and inbound_re.search(line):
                    last_inbound = ts_str
                if ts_str and transport_re.search(line):
                    last_transport = ts_str
                if conn_re.search(line):
                    connected = True
                if disc_re.search(line):
                    connected = False

            # Also check agent.log for transport-level events (Discord RESUMED etc.)
            alt_pat = cfg.get("transport_alt", "")
            if alt_pat:
                alt_re = re.compile(alt_pat)
                for line in agent_lines:
                    ts_m = re.match(r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", line)
                    ts_str = ts_m.group(1) if ts_m else None
                    if ts_str and alt_re.search(line):
                        alt_dt = parse_log_ts(ts_str)
                        if last_transport is None or alt_dt > parse_log_ts(last_transport):
                            last_transport = ts_str

            now = now_utc8()
            li_dt = parse_log_ts(last_inbound) if last_inbound else None
            lt_dt = parse_log_ts(last_transport) if last_transport else None

            # Classify (priority: disconnected > transport > inbound)
            if connected is False:
                state = "disconnected"
            elif li_dt is None and lt_dt is None and connected is None:
                state = "unknown"
            elif lt_dt and (now - lt_dt).total_seconds() <= cfg["stale_min"] * 60:
                # Transport within stale threshold → healthy (connection alive)
                state = "healthy"
            elif lt_dt and (now - lt_dt).total_seconds() > cfg["stale_min"] * 60:
                # Transport very stale → stale-socket
                state = "stale-socket"
            elif li_dt and (now - li_dt).total_seconds() > cfg["zombie_min"] * 60:
                state = "zombie"
            else:
                state = "healthy"

            results[name] = {
                "state": state,
                "connected": connected,
                "last_inbound": li_dt,
                "last_transport": lt_dt,
                "last_inbound_hours": (now - li_dt).total_seconds() / 3600 if li_dt else float("inf"),
            }
    except Exception:
        log_err("get_platform_health failed")
    return results


# ============================================================
# State (atomic writes)
# ============================================================

def load_state():
    try:
        if os.path.exists(STATE_FILE):
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
    except Exception:
        log_err("load_state failed")
    return {"global_restarts": [], "platform_events": {}, "check_count": 0}


def save_state(state):
    state["last_check"] = now_utc8().isoformat()
    state["check_count"] = state.get("check_count", 0) + 1
    try:
        with open(STATE_TMP, "w", encoding="utf-8") as f:
            json.dump(state, f, indent=2)
        os.replace(STATE_TMP, STATE_FILE)  # Atomic on Windows
    except Exception:
        log_err("save_state failed")


# ============================================================
# Gateway restart
# ============================================================

def restart_gateway():
    pythonw = os.path.join(os.path.dirname(sys.executable), "pythonw.exe")
    if not os.path.exists(pythonw):
        pythonw = sys.executable
    hermes_main = os.path.join(HERMES_HOME, "hermes-agent", "hermes_cli", "main.py")

    try:
        r = subprocess.run(
            [pythonw, hermes_main, "gateway", "stop"],
            capture_output=True, text=True, timeout=30,
            creationflags=0x08000000,
        )
        stopped = "stopped" in (r.stdout + r.stderr).lower()
    except subprocess.TimeoutExpired:
        stopped = False
    except Exception:
        stopped = False

    time.sleep(5)

    try:
        r = subprocess.run(
            [pythonw, hermes_main, "gateway", "start"],
            capture_output=True, text=True, timeout=60,
            creationflags=0x08000000,
        )
        started = "started" in (r.stdout + r.stderr).lower()
    except subprocess.TimeoutExpired:
        started = False
    except Exception:
        started = False

    time.sleep(10)
    ok = check_gateway_http()
    return {"stopped": stopped, "started": started, "verified": ok}


def notify(msg: str):
    hermes_exe = os.path.join(HERMES_HOME, "hermes-agent", "venv", "Scripts", "hermes.exe")
    try:
        subprocess.run(
            [hermes_exe, "send", "--to", "discord:#hermes-notify", "--quiet"],
            input=msg, text=True, timeout=15,
            creationflags=0x08000000,
        )
    except Exception as e:
        log_err(f"notify failed: {e}")


# ============================================================
# Per-platform tracking (used by both node-switch AND restart)
# ============================================================

def record_platform_event(state, platform, event):
    """Record a platform event for cooldown tracking. 'event' is a short label."""
    record = {"ts": now_utc8().timestamp(), "event": event}
    state.setdefault("platform_events", {}).setdefault(platform, []).append(record)


def is_platform_cooling(state, platform):
    """Check if platform is within cooldown period."""
    events = state.get("platform_events", {}).get(platform, [])
    now = now_utc8()

    # Prune old events
    hour_ago = now.timestamp() - 3600
    events[:] = [e for e in events if e.get("ts", 0) > hour_ago]

    # Hourly cap
    if len(events) >= MAX_PER_PLATFORM_EVENTS_PER_HOUR:
        return True

    # Cooldown cycles
    last_ts = max((e.get("ts", 0) for e in events), default=0)
    cycles_since = (now.timestamp() - last_ts) / 120
    if cycles_since < COOLDOWN_CYCLES:
        return True

    return False


# ============================================================
# Main
# ============================================================

def main():
    try:
        _main()
    except Exception as e:
        log_err(f"CRASH: {e}")
        try:
            notify(f"🔴 看门狗崩溃: {e}")
        except Exception:
            pass


def _main():
    now = now_utc8()
    state = load_state()

    # Prune old global records
    hour_ago = now.timestamp() - 3600
    state["global_restarts"] = [r for r in state["global_restarts"]
                                 if r.get("ts", 0) > hour_ago]

    gw_ok = check_gateway_http()
    proxy_ok = check_proxy()
    health = get_platform_health()
    busy = check_gateway_busy()

    # Startup grace
    last_restart_ts = max((r.get("ts", 0) for r in state["global_restarts"]), default=0)
    in_grace = (now.timestamp() - last_restart_ts) < RESTART_GRACE_MINUTES * 60

    need_restart = False
    reasons = []

    # ── P0: Gateway HTTP dead ──
    if not gw_ok:
        need_restart = True
        reasons.append("Gateway HTTP 无响应")

    # ── P1: Platform health → node switching ──
    elif not in_grace:
        for plat, info in health.items():
            cfg = PLATFORM_CONFIG.get(plat, {})
            state_ = info["state"]

            if info["last_inbound_hours"] > cfg.get("recency_h", 24):
                continue
            if state_ == "healthy":
                continue
            if state_ not in ("disconnected", "stale-socket", "zombie"):
                continue

            # Per-platform cooldown
            if is_platform_cooling(state, plat):
                continue

            if not proxy_ok:
                print(f"⚠️ 代理不可达, 跳过 {plat}({state_})")
                continue

            # Node switching
            print(f"🔄 {plat}({state_}), 尝试切换节点...")
            ok, new_node = try_fallback_nodes()
            if ok:
                # Node switch success → silent (normal operation)
                print(f"🔄 节点切换: {new_node} ({plat} {state_})")
                record_platform_event(state, plat, f"node-switch-ok:{new_node}")
            else:
                msg = f"🔴 节点全失败, {plat}({state_}) 需人工介入"
                print(msg)
                notify(msg)
                record_platform_event(state, plat, "node-switch-fail")

    # ── Busy check ──
    if need_restart and busy:
        print(f"⏸️ Gateway 忙碌中, 延迟重启: {'; '.join(reasons)}")
        save_state(state)
        return

    # ── Global rate limit ──
    if need_restart:
        total_hourly = len(state["global_restarts"])
        if total_hourly >= MAX_TOTAL_RESTARTS_PER_HOUR:
            msg = f"⚠️ 看门狗: 1h内已重启 {total_hourly} 次, 跳过 ({'; '.join(reasons)})"
            print(msg)
            notify(msg)
            save_state(state)
            return

        print(f"🔧 看门狗重启: {'; '.join(reasons)}")
        result = restart_gateway()

        record = {"ts": now.timestamp(), "reasons": reasons, "result": result}
        state["global_restarts"].append(record)
        for plat in health:
            if any(plat.lower() in r.lower() for r in reasons):
                record_platform_event(state, plat, "gateway-restart")

        if result["verified"]:
            msg = f"✅ 看门狗恢复: {'; '.join(reasons)} → 重启验证通过"
            print(msg)
            notify(msg)
        else:
            msg = f"🔴 看门狗失败: {'; '.join(reasons)} (s={result['stopped']} S={result['started']} v={result['verified']})"
            print(msg)
            notify(msg)

    save_state(state)


if __name__ == "__main__":
    main()
