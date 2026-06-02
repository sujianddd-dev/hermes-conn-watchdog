# Hermes Connection Watchdog

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/)

External watchdog for [Hermes Agent](https://github.com/NousResearch/hermes-agent) Gateway — detects zombie platform connections and automatically recovers.

## Why

Hermes Gateway has a known issue ([#32574](https://github.com/NousResearch/hermes-agent/issues/32574)): Discord/Telegram/WeChat WebSocket connections can become **zombies** — the process stays alive, but the bot silently stops receiving messages. The Gateway has no built-in mechanism to detect or recover from this state.

This watchdog fills that gap until the official fix lands.

## What It Does

Runs as a cron job every 2 minutes:

```
Gateway HTTP dead?
  ├─ YES → restart Gateway
  └─ NO → check platforms
           ├─ healthy → silent
           ├─ zombie/disconnected?
           │   ├─ VPN off? → skip
           │   ├─ node dead? → auto-switch proxy node (JP→TW→US→DE)
           │   │   ├─ success → notify Discord
           │   │   └─ all fail → alert (needs manual intervention)
           │   └─ proxy OK + end-to-end reachable → restart Gateway
           └─ Gateway busy (active sessions)? → delay
```

**Platforms monitored:** Discord, WeChat, Telegram, QQBot

**Three-layer detection** (inspired by OpenClaw `channel-health-monitor.ts`):
1. Transport activity (WebSocket connect/disconnect/heartbeat)
2. Connection state (connected vs explicitly disconnected)
3. App-level inbound messages

**Smart recovery:**
- Per-platform cooldown (no restart storms)
- Hourly rate limits (max 5 gateway restarts, 3 platform events)
- Startup grace period (10 min after restart)
- Auto node switching via Mihomo/Clash REST API (excludes HK/SG)

## Installation

```bash
# Copy the script to Hermes scripts directory
cp conn-watchdog.py ~/.hermes/scripts/

# Deploy as cronjob
hermes cron create --name "连接看门狗" \
  --schedule "every 2m" \
  --script conn-watchdog.py \
  --no-agent \
  --deliver discord:#hermes-notify
```

## Requirements

- **Hermes Agent** v0.13+ (`cron no_agent` mode)
- **Mihomo/Clash** proxy with external controller on `127.0.0.1:9090` (for node switching)
- **Proxy group name:** `🐟 漏网之鱼` (configurable)
- Python 3.10+ (standard library only — zero dependencies)

## Configuration

Edit `FALLBACK_NODES` in the script to match your available proxy nodes. Default excludes HK/SG:

```python
FALLBACK_NODES = [
    "JP-C10-0.1倍率",
    "JP-C10-1.0倍率",
    "TW-C10-0.5倍率",
    "US-C10-0.7倍率",
    "US-C10-1.0倍率",
    "DE-C10-1.0倍率",
]
```

Adjust platform thresholds in `PLATFORM_CONFIG` as needed.

## How It Works

### Detection Pipeline

```
gateway.log
  ├─ transport events (Connected/Disconnected/WebSocket)
  ├─ connection state (✓ discord connected/disconnected)
  └─ inbound messages (platform=discord user=...)

    ↓ classify per platform

  healthy         — transport active, connected
  disconnected    — explicit disconnect event
  stale-socket    — no transport for >30 min
  zombie          — no app messages, transport aged
```

### Recovery Decision

| Gateway HTTP | Proxy | External | Action |
|---|---|---|---|
| ✗ dead | — | — | Restart Gateway |
| ✓ alive | ✗ dead | — | Skip (VPN off) |
| ✓ alive | ✓ alive | ✗ unreachable | Switch proxy node |
| ✓ alive | ✓ alive | ✓ reachable | Restart Gateway |

## Design References

- OpenClaw [`channel-health-monitor.ts`](https://github.com/openclaw/openclaw/blob/main/src/gateway/channel-health-monitor.ts) — per-channel health evaluation, cooldown cycles, stale-socket detection
- OpenClaw [`channel-health-policy.ts`](https://github.com/openclaw/openclaw/blob/main/src/gateway/channel-health-policy.ts) — health classification states (busy/stuck/stale-socket/gave-up)
- Hermes Agent issue [#32574](https://github.com/NousResearch/hermes-agent/issues/32574) — gateway-level liveness watchdog proposal

## License

MIT — see [LICENSE](LICENSE)
