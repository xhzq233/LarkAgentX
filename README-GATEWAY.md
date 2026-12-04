# Zero-LLM Gateway Mode (`lark gateway`)

This fork adds a **zero-LLM loopback transport gateway mode** (`lark gateway`) on top of upstream [`cv-cat/LarkAgentX`](https://github.com/cv-cat/LarkAgentX), designed for clean decoupling from external agent orchestrators such as `herdr-super`.

## What This Fork Adds

- **`lark gateway` CLI & FastAPI/SSE server (`larkx/gateway_server.py`)**:
  - Loopback-only bind (`127.0.0.1` / `::1`) with mandatory `Authorization: Bearer <token>` (`~/.larkx/gateway.token`, mode `0600`);
  - Zero local LLM calls; credentials (`~/.larkx/credentials.json`) stay strictly on the Bridge host;
  - Read-only safe defaults (`LARKX_MARK_READ=false`, never auto-marks messages read).
- **Bridge HTTP / SSE Endpoints**:
  - `GET /health` — connection state, `boot_id`, `last_seq`, `self_chat_id` (never leaks cookies/credentials);
  - `GET /events?since=<seq>&boot_id=<id>` & `GET /events/poll` — real-time message & reaction stream with cursor resume;
  - `POST /send` — text, Markdown (including inline post images), attachments, `reply_to`, `mentions`, and `target="self_chat"`;
  - `POST /self-chat` — resolve/cache self-chat ID;
  - `GET /history` & `GET /message` — read-only history & message lookup (resolves `reply_to` parent messages);
  - `GET /check-handled` — read-only check for owner read / reply / reaction state;
  - `POST /media/upload` & `GET /media/download` — image upload and read-only media download;
  - `POST /react` — add emoji reaction;
  - `POST /notify/macos` — optional macOS notification via `osascript`.
- **Helper scripts (`bin/start.sh`, `bin/status.sh`, `bin/stop.sh`)**: background process management with optional `--caffeinate` (`caffeinate -i`, allows Mac display sleep while keeping network alive).

## Quick Start

```bash
python3 -m venv .venv
.venv/bin/pip install -e .

# 1. Log in by QR code (credentials stored locally in ~/.larkx/)
.venv/bin/lark auth qr

# 2. Start zero-LLM loopback gateway on 127.0.0.1:8766
./bin/start.sh gateway --caffeinate

# 3. Check health (read-only)
./bin/status.sh
```

For cross-machine split deployment (e.g., Bridge on macOS + orchestrator on Linux), forward `127.0.0.1:18766 -> <bridge-host>:127.0.0.1:8766` over SSH and share only `~/.larkx/gateway.token` (`0600`).
