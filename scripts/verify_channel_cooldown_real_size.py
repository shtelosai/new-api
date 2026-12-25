#!/usr/bin/env python3
"""用发布版二进制 + 真 Redis + 双实例 + 真实大小长对话流式请求验收渠道冷却新规则（完全本机隔离）。"""
import argparse
import concurrent.futures
import hashlib
import http.client
import http.server
import json
import math
import os
from pathlib import Path
import random
import shutil
import socket
import sqlite3
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse

from verify_twork_model_routes import port, request, wait_until

RESPONSES_MODEL = "gpt-6.3-astra-accept"
CHAT_MODEL = "gpt-chat-accept"
CLAUDE_MODEL = "claude-sonnet-4-6-accept"

# 网关按设计会改写/补齐的请求体字段（上游 SHA-256 校验前按协议剥离并列明）
GATEWAY_MODIFIED_FIELDS = {
    "responses": [
        "store (Twork 模型级路由强制改为 false 以保证可移植)",
        "input[].id (剥离渠道专属项 ID)",
        "input[type=reasoning] (剥离上游加密/渠道专属推理项)",
    ],
    "chat": [
        "stream_options (流式请求强制补齐 include_usage=true 以便精准计费)",
    ],
    "claude": [
        "max_tokens (缺失时由网关补默认值；本脚本显式提供)",
    ],
}

SIZE_TIERS_BYTES = {
    "0.5MB": 512 * 1024,
    "1.6MB": int(1.6 * 1024 * 1024),
    "2.1MB": int(2.1 * 1024 * 1024),
    "3.0MB": int(3.0 * 1024 * 1024),
}

INPUT_TOKENS_BY_TIER = {
    "0.5MB": 130_000,
    "1.6MB": 390_000,
    "2.1MB": 500_000,
    "3.0MB": 750_000,
}

OUTPUT_TIERS = (225, 1300, 5800)


# ---------------------------------------------------------------------------
# 轻量纯标准库 Redis RESP 客户端（仅用于本机临时 Redis PING / FLUSHDB / 检查）
# ---------------------------------------------------------------------------
class SimpleRedis:
    def __init__(self, url: str):
        parsed = urllib.parse.urlparse(url)
        self.host = parsed.hostname or "127.0.0.1"
        self.port = parsed.port or 6379
        self.password = parsed.password
        self.db = int((parsed.path or "/0").lstrip("/") or "0")

    def cmd(self, *args, timeout: float = 3.0):
        with socket.create_connection((self.host, self.port), timeout=timeout) as sock:
            sock.settimeout(timeout)
            f = sock.makefile("rb")
            if self.password:
                self._send(sock, ("AUTH", self.password))
                self._read(f)
            if self.db:
                self._send(sock, ("SELECT", str(self.db)))
                self._read(f)
            self._send(sock, args)
            return self._read(f)

    @staticmethod
    def _send(sock, args):
        parts = [f"*{len(args)}\r\n".encode()]
        for a in args:
            b = str(a).encode()
            parts.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
        sock.sendall(b"".join(parts))

    @classmethod
    def _read(cls, f):
        line = f.readline()
        if not line:
            raise ConnectionError("redis EOF")
        prefix, rest = line[:1], line[1:-2]
        if prefix == b"+":
            return rest.decode(errors="replace")
        if prefix == b"-":
            raise RuntimeError(rest.decode(errors="replace"))
        if prefix == b":":
            return int(rest)
        if prefix == b"$":
            n = int(rest)
            if n < 0:
                return None
            data = f.read(n)
            f.read(2)
            return data.decode(errors="replace")
        if prefix == b"*":
            n = int(rest)
            if n < 0:
                return None
            return [cls._read(f) for _ in range(n)]
        raise RuntimeError(f"unexpected redis prefix: {line!r}")


def alloc_ports(count: int) -> list[int]:
    """同时占住多个临时端口后再释放，避免同进程或并发进程拿到重复端口。"""
    sockets = []
    ports = []
    try:
        for _ in range(count):
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.bind(("127.0.0.1", 0))
            sockets.append(s)
            ports.append(s.getsockname()[1])
        return ports
    finally:
        for s in sockets:
            try:
                s.close()
            except OSError:
                pass


# ---------------------------------------------------------------------------
# 可选本机 TCP 代理：未传 --redis-container 时，用于场景 G 精确断连 5 秒再恢复
# ---------------------------------------------------------------------------
class ToggleTCPProxy:
    def __init__(self, target_host: str, target_port: int):
        self.target_host = target_host
        self.target_port = target_port
        self._enabled = True
        self._stop = False
        self._lock = threading.Lock()
        self._active_sockets = []
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", 0))
        self.listen_port = self._srv.getsockname()[1]
        self._srv.listen(128)
        self._srv.settimeout(0.5)
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()

    def set_enabled(self, enabled: bool):
        with self._lock:
            self._enabled = enabled
            if not enabled:
                for s in list(self._active_sockets):
                    try:
                        s.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    try:
                        s.close()
                    except OSError:
                        pass
                self._active_sockets.clear()

    def close(self):
        self._stop = True
        self.set_enabled(False)
        try:
            self._srv.close()
        except OSError:
            pass

    def _accept_loop(self):
        while not self._stop:
            try:
                cli, _ = self._srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            with self._lock:
                if not self._enabled:
                    cli.close()
                    continue
            threading.Thread(target=self._bridge, args=(cli,), daemon=True).start()

    def _bridge(self, cli: socket.socket):
        try:
            up = socket.create_connection((self.target_host, self.target_port), timeout=2.0)
        except OSError:
            cli.close()
            return
        with self._lock:
            if not self._enabled:
                cli.close()
                up.close()
                return
            self._active_sockets.extend([cli, up])

        def pipe(src, dst):
            try:
                while True:
                    buf = src.recv(65536)
                    if not buf:
                        break
                    dst.sendall(buf)
            except OSError:
                pass
            finally:
                try:
                    dst.shutdown(socket.SHUT_WR)
                except OSError:
                    pass

        t1 = threading.Thread(target=pipe, args=(cli, up), daemon=True)
        t2 = threading.Thread(target=pipe, args=(up, cli), daemon=True)
        t1.start()
        t2.start()
        t1.join()
        t2.join()
        for s in (cli, up):
            try:
                s.close()
            except OSError:
                pass
            with self._lock:
                if s in self._active_sockets:
                    self._active_sockets.remove(s)


# ---------------------------------------------------------------------------
# 真实大小请求体构造与规范化 SHA-256 校验
# ---------------------------------------------------------------------------
def build_tools_and_instructions():
    """构造约 300 KiB 的 instructions + tools（含中英文技术说明与 JSON Schema 工具定义）。"""
    instr_unit = (
        "You are an engineering assistant operating inside a multi-service gateway repository. "
        "请严格依据上下文中的代码片段、工具返回结果和架构约束作答，不编造文件路径与指标。"
        "Keep responses grounded, cite exact symbol names, and preserve deterministic formatting.\n"
    )
    # ~100 KiB instructions
    instructions = (instr_unit * ((100 * 1024) // len(instr_unit.encode()) + 1))[: 100 * 1024]
    # ~200 KiB tools (20 tools, ~10 KiB each)
    tools_responses = []
    tools_chat = []
    tools_claude = []
    desc_pad = (
        "Inspect workspace artifacts, query telemetry slices, validate schema contracts, "
        "并核对多实例共享缓存与流式中断边界状态。"
    ) * 35
    for idx in range(20):
        name = f"workspace_tool_{idx:02d}"
        props = {
            f"param_{j}": {
                "type": "string",
                "description": f"Field {j} for {name}: {desc_pad[:280]}",
            }
            for j in range(12)
        }
        schema = {
            "type": "object",
            "properties": props,
            "required": ["param_0", "param_1"],
            "additionalProperties": False,
        }
        desc = f"Tool #{idx:02d} description: {desc_pad[:1200]}"
        tools_responses.append({"type": "function", "name": name, "description": desc, "parameters": schema})
        tools_chat.append({"type": "function", "function": {"name": name, "description": desc, "parameters": schema}})
        tools_claude.append({"name": name, "description": desc, "input_schema": schema})
    return instructions, tools_responses, tools_chat, tools_claude


def canonical_request_hash(protocol: str, body: dict) -> str:
    """按协议排除网关按设计改写的字段后计算确定性 SHA-256。"""
    obj = dict(body)
    if protocol == "responses":
        obj.pop("store", None)
        if isinstance(obj.get("input"), list):
            cleaned = []
            for item in obj["input"]:
                if isinstance(item, dict):
                    if item.get("type") == "reasoning":
                        continue
                    c = dict(item)
                    c.pop("id", None)
                    cleaned.append(c)
                else:
                    cleaned.append(item)
            obj["input"] = cleaned
    elif protocol == "chat":
        obj.pop("stream_options", None)
    elif protocol == "claude":
        pass
    raw = json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


class PayloadFactory:
    """预构造四档真实大小（0.5MB / 1.6MB / 2.1MB / 3.0MB）模板，每次请求只注入唯一 nonce。"""

    def __init__(self):
        self.instructions, self.tools_resp, self.tools_chat, self.tools_claude = build_tools_and_instructions()
        self.resp_templates = {}
        for tier, target_bytes in SIZE_TIERS_BYTES.items():
            self.resp_templates[tier] = self._build_responses_template(tier, target_bytes)
        self.chat_template = self._build_chat_template(SIZE_TIERS_BYTES["0.5MB"])
        self.claude_template = self._build_claude_template(SIZE_TIERS_BYTES["0.5MB"])

    def _turn_text(self, turn_idx: int, char_len: int) -> str:
        base = (
            f"[Turn {turn_idx:03d}] 分析网关路由日志与多实例 Redis 冷却状态：channel=301 priority=100 "
            f"streaming prompt_cache_hit latency analysis, inspecting function call output and SSE frames. "
        )
        reps = max(1, char_len // len(base) + 1)
        return (base * reps)[:char_len]

    def _build_responses_template(self, tier: str, target_bytes: int):
        base_obj = {
            "model": RESPONSES_MODEL,
            "instructions": self.instructions,
            "tools": self.tools_resp,
            "store": False,
            "stream": True,
            "input": [],
        }
        overhead = len(json.dumps(base_obj, ensure_ascii=False).encode("utf-8"))
        remaining = max(32 * 1024, target_bytes - overhead)
        # 约 24 轮（每轮含 user + function_call + function_call_output + assistant）
        num_turns = 24
        per_turn_bytes = remaining // num_turns
        items = []
        for t in range(num_turns):
            u_text = self._turn_text(t, max(512, int(per_turn_bytes * 0.25)))
            out_text = self._turn_text(t + 100, max(512, int(per_turn_bytes * 0.35)))
            a_text = self._turn_text(t + 200, max(512, int(per_turn_bytes * 0.20)))
            call_id = f"call_hist_{tier}_{t:03d}"
            items.append({"type": "message", "role": "user", "content": [{"type": "input_text", "text": u_text}]})
            items.append({
                "type": "function_call",
                "call_id": call_id,
                "name": f"workspace_tool_{t % 20:02d}",
                "arguments": json.dumps({"param_0": f"turn-{t}", "param_1": "inspect-state"}, ensure_ascii=False),
            })
            items.append({"type": "function_call_output", "call_id": call_id, "output": out_text})
            items.append({"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": a_text}]})
        return items

    def _build_chat_template(self, target_bytes: int):
        base_obj = {
            "model": CHAT_MODEL,
            "tools": self.tools_chat,
            "stream": True,
            "messages": [{"role": "system", "content": self.instructions}],
        }
        overhead = len(json.dumps(base_obj, ensure_ascii=False).encode("utf-8"))
        remaining = max(32 * 1024, target_bytes - overhead)
        num_turns = 12
        per_turn = remaining // num_turns
        msgs = [{"role": "system", "content": self.instructions}]
        for t in range(num_turns):
            call_id = f"call_chat_{t:03d}"
            msgs.append({"role": "user", "content": self._turn_text(t, max(512, int(per_turn * 0.3)))})
            msgs.append({
                "role": "assistant",
                "content": None,
                "tool_calls": [{
                    "id": call_id,
                    "type": "function",
                    "function": {
                        "name": f"workspace_tool_{t % 20:02d}",
                        "arguments": json.dumps({"param_0": f"chat-{t}", "param_1": "ok"}),
                    },
                }],
            })
            msgs.append({"role": "tool", "tool_call_id": call_id, "content": self._turn_text(t + 50, max(512, int(per_turn * 0.35)))})
            msgs.append({"role": "assistant", "content": self._turn_text(t + 150, max(512, int(per_turn * 0.2)))})
        return msgs

    def _build_claude_template(self, target_bytes: int):
        base_obj = {
            "model": CLAUDE_MODEL,
            "system": self.instructions,
            "tools": self.tools_claude,
            "max_tokens": 4096,
            "stream": True,
            "messages": [],
        }
        overhead = len(json.dumps(base_obj, ensure_ascii=False).encode("utf-8"))
        remaining = max(32 * 1024, target_bytes - overhead)
        num_turns = 12
        per_turn = remaining // num_turns
        msgs = []
        for t in range(num_turns):
            tid = f"toolu_hist_{t:03d}"
            msgs.append({"role": "user", "content": self._turn_text(t, max(512, int(per_turn * 0.3)))})
            msgs.append({
                "role": "assistant",
                "content": [
                    {"type": "text", "text": self._turn_text(t + 100, max(256, int(per_turn * 0.2)))},
                    {"type": "tool_use", "id": tid, "name": f"workspace_tool_{t % 20:02d}", "input": {"param_0": f"c-{t}", "param_1": "ok"}},
                ],
            })
            msgs.append({
                "role": "user",
                "content": [{"type": "tool_result", "tool_use_id": tid, "content": self._turn_text(t + 200, max(512, int(per_turn * 0.35)))}],
            })
            msgs.append({"role": "assistant", "content": self._turn_text(t + 300, max(256, int(per_turn * 0.15)))})
        return msgs

    def make_request(self, protocol: str, session_id: str, req_nonce: str, size_tier: str, output_chunks: int, behavior: str = "normal"):
        marker = json.dumps({"nonce": req_nonce, "tier": size_tier, "out": output_chunks, "behavior": behavior, "session": session_id}, separators=(",", ":"))
        if protocol == "responses":
            items = list(self.resp_templates[size_tier])
            items.append({"type": "message", "role": "user", "content": [{"type": "input_text", "text": f"ACCEPT_META={marker}"}]})
            body = {
                "model": RESPONSES_MODEL,
                "instructions": self.instructions,
                "tools": self.tools_resp,
                "input": items,
                "store": False,
                "stream": True,
                "prompt_cache_key": session_id,
            }
        elif protocol == "chat":
            msgs = list(self.chat_template)
            msgs.append({"role": "user", "content": f"ACCEPT_META={marker}"})
            body = {
                "model": CHAT_MODEL,
                "tools": self.tools_chat,
                "messages": msgs,
                "stream": True,
            }
        elif protocol == "claude":
            msgs = list(self.claude_template)
            msgs.append({"role": "user", "content": f"ACCEPT_META={marker}"})
            body = {
                "model": CLAUDE_MODEL,
                "system": self.instructions,
                "tools": self.tools_claude,
                "max_tokens": 4096,
                "messages": msgs,
                "stream": True,
            }
        else:
            raise ValueError(protocol)
        raw = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        digest = canonical_request_hash(protocol, body)
        return raw, digest, len(raw)


def generate_stream_segments(req_nonce: str, output_chunks: int):
    """按 225 / 1300 / 5800 增量分块生成确定性 reasoning + text + tool_call 分段及对应 SHA-256。"""
    n_reason = max(10, int(output_chunks * 0.25))
    n_tool = max(10, int(output_chunks * 0.10))
    n_text = max(10, output_chunks - n_reason - n_tool)
    reasoning = [f"[R:{req_nonce}:{i:04d}] 推理步骤与状态检查 " for i in range(n_reason)]
    text = [f"[T:{req_nonce}:{i:04d}] 正文段落输出与校验 " for i in range(n_text)]
    tool_args_chunks = [f'{{"k{i}":"v_{req_nonce}_{i}"}}' if i == 0 else f' /*p{i}*/' for i in range(n_tool)]
    # 合法 JSON 参数分片：首片 '{"nonce":"...","items":['，中间 '"v0",'，尾片 '"end"]}'
    tool_args_chunks = [f'{{"nonce":"{req_nonce}","parts":[']
    for i in range(max(1, n_tool - 2)):
        sep = "," if i > 0 else ""
        tool_args_chunks.append(f'{sep}"p{i:04d}"')
    tool_args_chunks.append("]}")
    expected = {
        "reasoning_sha256": hashlib.sha256("".join(reasoning).encode("utf-8")).hexdigest(),
        "text_sha256": hashlib.sha256("".join(text).encode("utf-8")).hexdigest(),
        "tool_sha256": hashlib.sha256("".join(tool_args_chunks).encode("utf-8")).hexdigest(),
        "chunks_total": len(reasoning) + len(text) + len(tool_args_chunks),
    }
    return reasoning, text, tool_args_chunks, expected


# ---------------------------------------------------------------------------
# 合成上游 HTTP 服务器（支持三协议、心跳排队、偶发 500/RST、持续快/慢故障、断流、真 429）
# ---------------------------------------------------------------------------
class SyntheticUpstream:
    def __init__(self, payload_factory: PayloadFactory):
        self.payload_factory = payload_factory
        self.lock = threading.Lock()
        self.channel_modes = {}  # channel_id -> mode string or callable
        self.request_rules = {}  # req_nonce -> {channel_id: mode}
        self.expected_req_hashes = {}  # req_nonce -> (protocol, sha256)
        self.expected_resp_hashes = {}  # req_nonce -> dict
        self.calls_by_nonce = {}  # req_nonce -> [channel_id, ...]
        self.upstream_hash_mismatches = []
        self.total_upstream_hits = 0
        self.echo_created_bytes = 64 * 1024  # response.created 回显约 64 KiB instructions+tools

        upstream = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_):
                pass

            def _read_body(self) -> bytes:
                if self.headers.get("Transfer-Encoding", "").lower() == "chunked":
                    parts = []
                    while True:
                        line = self.rfile.readline()
                        size = int(line.split(b";", 1)[0], 16)
                        if size == 0:
                            while self.rfile.readline().strip():
                                pass
                            break
                        parts.append(self.rfile.read(size))
                        self.rfile.read(2)
                    return b"".join(parts)
                length = int(self.headers.get("Content-Length", "0"))
                return self.rfile.read(length)

            def _extract_meta(self, protocol: str, body: dict):
                text = ""
                if protocol == "responses":
                    inp = body.get("input")
                    if isinstance(inp, list) and inp:
                        last = inp[-1]
                        if isinstance(last, dict):
                            content = last.get("content")
                            if isinstance(content, list) and content:
                                text = str(content[-1].get("text", ""))
                            elif isinstance(content, str):
                                text = content
                elif protocol in ("chat", "claude"):
                    msgs = body.get("messages")
                    if isinstance(msgs, list) and msgs:
                        last = msgs[-1]
                        if isinstance(last, dict):
                            c = last.get("content", "")
                            if isinstance(c, str):
                                text = c
                            elif isinstance(c, list) and c:
                                text = str(c[-1].get("text", ""))
                idx = text.find("ACCEPT_META=")
                if idx < 0:
                    return {"nonce": "unknown", "tier": "0.5MB", "out": 225, "behavior": "normal", "session": ""}
                return json.loads(text[idx + len("ACCEPT_META="):])

            def _send_json(self, status: int, obj: dict):
                raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(raw)
                self.wfile.flush()

            def _send_rst(self):
                try:
                    self.connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                except OSError:
                    pass
                self.close_connection = True
                try:
                    self.connection.close()
                except OSError:
                    pass

            def do_POST(self):
                try:
                    raw = self._read_body()
                    body = json.loads(raw)
                except Exception as exc:
                    self._send_json(400, {"error": {"type": "invalid_request_error", "message": str(exc)}})
                    return

                parts = [p for p in self.path.split("/") if p]
                channel_id = int(parts[0])
                if self.path.endswith("/responses"):
                    protocol = "responses"
                elif self.path.endswith("/chat/completions"):
                    protocol = "chat"
                elif self.path.endswith("/messages"):
                    protocol = "claude"
                else:
                    protocol = "responses"

                meta = self._extract_meta(protocol, body)
                nonce = meta["nonce"]
                tier = meta.get("tier", "0.5MB")
                out_chunks = int(meta.get("out", 225))
                in_tokens = INPUT_TOKENS_BY_TIER.get(tier, 130_000)

                with upstream.lock:
                    upstream.total_upstream_hits += 1
                    upstream.calls_by_nonce.setdefault(nonce, []).append(channel_id)
                    exp = upstream.expected_req_hashes.get(nonce)
                    mode = upstream.request_rules.get(nonce, {}).get(channel_id)
                    if mode is None:
                        mode = upstream.channel_modes.get(channel_id, "ok")
                if callable(mode):  # 可能要等并行的另一条请求，不能拿着锁
                    mode = mode(channel_id, meta)

                if exp is not None:
                    exp_proto, exp_hash = exp
                    got_hash = canonical_request_hash(exp_proto, body)
                    if got_hash != exp_hash:
                        with upstream.lock:
                            upstream.upstream_hash_mismatches.append({
                                "nonce": nonce, "channel": channel_id, "protocol": exp_proto,
                                "expected": exp_hash, "got": got_hash,
                            })

                # 模式分发
                if mode == "rst":
                    self._send_rst()
                    return
                if mode == "http_500":
                    self._send_json(500, {"error": {"type": "server_error", "code": "server_error", "message": "synthetic transient 500"}})
                    return
                if mode == "slow_8s_500":
                    time.sleep(8.0)
                    self._send_json(500, {"error": {"type": "server_error", "code": "server_error", "message": "synthetic slow 8s 500"}})
                    return
                if mode == "queue_full_429":
                    self._send_json(429, {"error": {"type": "gateway_queue_full", "code": "gateway_queue_full", "message": "Queue full for account, please retry later"}})
                    return
                if mode == "true_429":
                    self._send_json(429, {"error": {"type": "rate_limit_error", "code": "rate_limit_exceeded", "message": "Rate limit reached for model"}})
                    return
                if mode == "heartbeat_concurrency_limit":
                    # 停留约 2.4 秒，确保网关先向客户端吐出真实 SSE 心跳（ping_interval=1s），再返回流内排队超限
                    time.sleep(2.4)
                    events = [
                        {"type": "response.created", "response": {"id": f"discard_{nonce}", "object": "response", "status": "in_progress", "model": RESPONSES_MODEL, "instructions": upstream.payload_factory.instructions[:8192]}},
                        {"type": "response.failed", "response": {"id": f"discard_{nonce}", "object": "response", "status": "failed", "model": RESPONSES_MODEL, "error": {"type": "gateway_concurrency_limit", "code": "gateway_concurrency_limit", "message": "Concurrency limit exceeded for account, please retry later"}}},
                    ]
                    payload = "".join("data: " + json.dumps(e, ensure_ascii=False) + "\n\n" for e in events).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Content-Length", str(len(payload)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(payload)
                    self.wfile.flush()
                    return

                # 正常流式 或 输出一半断流（half_drop_error / half_drop_eof）
                reasoning, text, tool_chunks, expected_out = generate_stream_segments(nonce, out_chunks)
                with upstream.lock:
                    upstream.expected_resp_hashes[nonce] = expected_out

                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "close")
                self.end_headers()

                try:
                    if protocol == "responses":
                        self._stream_responses(nonce, mode, in_tokens, reasoning, text, tool_chunks)
                    elif protocol == "chat":
                        self._stream_chat(nonce, mode, in_tokens, reasoning, text, tool_chunks)
                    elif protocol == "claude":
                        self._stream_claude(nonce, mode, in_tokens, reasoning, text, tool_chunks)
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass

            def _write_sse_batch(self, frames: list[str]):
                if not frames:
                    return
                self.wfile.write("".join(frames).encode("utf-8"))
                self.wfile.flush()

            def _stream_responses(self, nonce, mode, in_tokens, reasoning, text, tool_chunks):
                out_tokens = len(reasoning) + len(text) + len(tool_chunks)
                created = {
                    "type": "response.created",
                    "response": {
                        "id": f"resp_{nonce}",
                        "object": "response",
                        "status": "in_progress",
                        "model": RESPONSES_MODEL,
                        "instructions": upstream.payload_factory.instructions[: upstream.echo_created_bytes],
                    },
                }
                self._write_sse_batch([f"data: {json.dumps(created, ensure_ascii=False)}\n\n"])
                if mode == "slow_stream_for_client_abort":
                    initial = min(8, len(text))
                    self._write_sse_batch([
                        f'data: {json.dumps({"type": "response.output_text.delta", "delta": d}, ensure_ascii=False)}\n\n'
                        for d in text[:initial]
                    ])
                    for d in text[initial:initial + 60]:
                        time.sleep(0.15)
                        self._write_sse_batch([
                            f'data: {json.dumps({"type": "response.output_text.delta", "delta": d}, ensure_ascii=False)}\n\n'
                        ])
                    return
                if mode in ("half_drop_error", "half_drop_eof", "half_drop_rate_limit"):
                    half = max(2, len(text) // 2)
                    frames = [f'data: {json.dumps({"type": "response.output_text.delta", "delta": d}, ensure_ascii=False)}\n\n' for d in text[:half]]
                    self._write_sse_batch(frames)
                    if mode in ("half_drop_error", "half_drop_rate_limit"):
                        err_obj = (
                            {"code": "rate_limit_exceeded", "type": "rate_limit_error", "message": "Rate limit reached mid-stream"}
                            if mode == "half_drop_rate_limit"
                            else {"code": "server_error", "type": "server_error", "message": "upstream stream dropped mid-output"}
                        )
                        failed_ev = {
                            "type": "response.failed",
                            "response": {
                                "id": f"resp_{nonce}",
                                "object": "response",
                                "status": "failed",
                                "model": RESPONSES_MODEL,
                                "error": err_obj,
                                "usage": {"input_tokens": in_tokens, "output_tokens": half, "total_tokens": in_tokens + half},
                            },
                        }
                        self._write_sse_batch([f"data: {json.dumps(failed_ev, ensure_ascii=False)}\n\n"])
                    return

                batch = []
                for d in reasoning:
                    batch.append(f'data: {json.dumps({"type": "response.reasoning_summary_text.delta", "delta": d}, ensure_ascii=False)}\n\n')
                    if len(batch) >= 32:
                        self._write_sse_batch(batch)
                        batch = []
                for d in text:
                    batch.append(f'data: {json.dumps({"type": "response.output_text.delta", "delta": d}, ensure_ascii=False)}\n\n')
                    if len(batch) >= 32:
                        self._write_sse_batch(batch)
                        batch = []
                batch.append(f'data: {json.dumps({"type": "response.output_item.added", "output_index": 1, "item": {"type": "function_call", "id": f"fc_{nonce}", "call_id": f"call_{nonce}", "name": "workspace_tool_00", "arguments": ""}}, ensure_ascii=False)}\n\n')
                for d in tool_chunks:
                    batch.append(f'data: {json.dumps({"type": "response.function_call_arguments.delta", "item_id": f"fc_{nonce}", "output_index": 1, "delta": d}, ensure_ascii=False)}\n\n')
                    if len(batch) >= 32:
                        self._write_sse_batch(batch)
                        batch = []
                full_args = "".join(tool_chunks)
                batch.append(f'data: {json.dumps({"type": "response.output_item.done", "output_index": 1, "item": {"type": "function_call", "id": f"fc_{nonce}", "call_id": f"call_{nonce}", "name": "workspace_tool_00", "arguments": full_args}}, ensure_ascii=False)}\n\n')
                completed = {
                    "type": "response.completed",
                    "response": {
                        "id": f"resp_{nonce}",
                        "object": "response",
                        "status": "completed",
                        "model": RESPONSES_MODEL,
                        "output": [{"type": "message", "role": "assistant", "status": "completed", "content": [{"type": "output_text", "text": "done", "annotations": []}]}],
                        "usage": {"input_tokens": in_tokens, "output_tokens": out_tokens, "total_tokens": in_tokens + out_tokens},
                    },
                }
                batch.append(f"data: {json.dumps(completed, ensure_ascii=False)}\n\n")
                self._write_sse_batch(batch)

            def _stream_chat(self, nonce, mode, in_tokens, reasoning, text, tool_chunks):
                out_tokens = len(reasoning) + len(text) + len(tool_chunks)
                cid = f"chatcmpl_{nonce}"
                first = {"id": cid, "object": "chat.completion.chunk", "created": 1700000000, "model": CHAT_MODEL,
                         "choices": [{"index": 0, "delta": {"role": "assistant", "content": ""}, "finish_reason": None}]}
                self._write_sse_batch([f"data: {json.dumps(first, ensure_ascii=False)}\n\n"])
                if mode == "slow_stream_for_client_abort":
                    initial = min(8, len(text))
                    self._write_sse_batch([
                        f'data: {json.dumps({"id": cid, "object": "chat.completion.chunk", "created": 1700000000, "model": CHAT_MODEL, "choices": [{"index": 0, "delta": {"content": d}, "finish_reason": None}]}, ensure_ascii=False)}\n\n'
                        for d in text[:initial]
                    ])
                    for d in text[initial:initial + 60]:
                        time.sleep(0.15)
                        self._write_sse_batch([
                            f'data: {json.dumps({"id": cid, "object": "chat.completion.chunk", "created": 1700000000, "model": CHAT_MODEL, "choices": [{"index": 0, "delta": {"content": d}, "finish_reason": None}]}, ensure_ascii=False)}\n\n'
                        ])
                    return
                if mode in ("half_drop_error", "half_drop_eof", "half_drop_rate_limit"):
                    half = max(2, len(text) // 2)
                    frames = [
                        f'data: {json.dumps({"id": cid, "object": "chat.completion.chunk", "created": 1700000000, "model": CHAT_MODEL, "choices": [{"index": 0, "delta": {"content": d}, "finish_reason": None}]}, ensure_ascii=False)}\n\n'
                        for d in text[:half]
                    ]
                    self._write_sse_batch(frames)
                    if mode in ("half_drop_error", "half_drop_rate_limit"):
                        err_frame = (
                            'data: {"error":{"message":"Rate limit reached mid-stream","type":"rate_limit_error","code":"rate_limit_exceeded"}}\n\n'
                            if mode == "half_drop_rate_limit"
                            else 'data: {"error":{"message":"upstream chat stream dropped","type":"server_error"}}\n\n'
                        )
                        self._write_sse_batch([
                            f'data: {json.dumps({"id": cid, "object": "chat.completion.chunk", "created": 1700000000, "model": CHAT_MODEL, "choices": [], "usage": {"prompt_tokens": in_tokens, "completion_tokens": half, "total_tokens": in_tokens + half}})}\n\n',
                            err_frame,
                        ])
                    return

                batch = []
                for d in reasoning:
                    batch.append(f'data: {json.dumps({"id": cid, "object": "chat.completion.chunk", "created": 1700000000, "model": CHAT_MODEL, "choices": [{"index": 0, "delta": {"reasoning_content": d}, "finish_reason": None}]}, ensure_ascii=False)}\n\n')
                    if len(batch) >= 32:
                        self._write_sse_batch(batch)
                        batch = []
                for d in text:
                    batch.append(f'data: {json.dumps({"id": cid, "object": "chat.completion.chunk", "created": 1700000000, "model": CHAT_MODEL, "choices": [{"index": 0, "delta": {"content": d}, "finish_reason": None}]}, ensure_ascii=False)}\n\n')
                    if len(batch) >= 32:
                        self._write_sse_batch(batch)
                        batch = []
                for idx, d in enumerate(tool_chunks):
                    tc = {"index": 0, "function": {"arguments": d}}
                    if idx == 0:
                        tc["id"] = f"call_{nonce}"
                        tc["type"] = "function"
                        tc["function"]["name"] = "workspace_tool_00"
                    batch.append(f'data: {json.dumps({"id": cid, "object": "chat.completion.chunk", "created": 1700000000, "model": CHAT_MODEL, "choices": [{"index": 0, "delta": {"tool_calls": [tc]}, "finish_reason": None}]}, ensure_ascii=False)}\n\n')
                    if len(batch) >= 32:
                        self._write_sse_batch(batch)
                        batch = []
                batch.append(f'data: {json.dumps({"id": cid, "object": "chat.completion.chunk", "created": 1700000000, "model": CHAT_MODEL, "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}], "usage": {"prompt_tokens": in_tokens, "completion_tokens": out_tokens, "total_tokens": in_tokens + out_tokens}}, ensure_ascii=False)}\n\n')
                batch.append("data: [DONE]\n\n")
                self._write_sse_batch(batch)

            def _stream_claude(self, nonce, mode, in_tokens, reasoning, text, tool_chunks):
                out_tokens = len(reasoning) + len(text) + len(tool_chunks)
                mid = f"msg_{nonce}"
                start = {
                    "type": "message_start",
                    "message": {
                        "id": mid, "type": "message", "role": "assistant", "model": CLAUDE_MODEL,
                        "content": [], "stop_reason": None, "stop_sequence": None,
                        "usage": {"input_tokens": in_tokens, "output_tokens": 1},
                    },
                }
                self._write_sse_batch([f"event: message_start\ndata: {json.dumps(start, ensure_ascii=False)}\n\n"])
                if mode == "slow_stream_for_client_abort":
                    initial = min(8, len(text))
                    frames = ['event: content_block_start\ndata: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}\n\n']
                    for d in text[:initial]:
                        frames.append(f'event: content_block_delta\ndata: {json.dumps({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": d}}, ensure_ascii=False)}\n\n')
                    self._write_sse_batch(frames)
                    for d in text[initial:initial + 60]:
                        time.sleep(0.15)
                        self._write_sse_batch([
                            f'event: content_block_delta\ndata: {json.dumps({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": d}}, ensure_ascii=False)}\n\n'
                        ])
                    return
                if mode in ("half_drop_error", "half_drop_eof", "half_drop_rate_limit"):
                    half = max(2, len(text) // 2)
                    frames = [
                        'event: content_block_start\ndata: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}\n\n'
                    ]
                    for d in text[:half]:
                        frames.append(f'event: content_block_delta\ndata: {json.dumps({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": d}}, ensure_ascii=False)}\n\n')
                    self._write_sse_batch(frames)
                    if mode in ("half_drop_error", "half_drop_rate_limit"):
                        err_frame = (
                            'event: error\ndata: {"type":"error","error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"Rate limit reached mid-stream"}}\n\n'
                            if mode == "half_drop_rate_limit"
                            else 'event: error\ndata: {"type":"error","error":{"type":"api_error","message":"upstream claude stream dropped"}}\n\n'
                        )
                        self._write_sse_batch([err_frame])
                    return

                batch = ['event: content_block_start\ndata: {"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}\n\n']
                for d in reasoning:
                    batch.append(f'event: content_block_delta\ndata: {json.dumps({"type": "content_block_delta", "index": 0, "delta": {"type": "thinking_delta", "thinking": d}}, ensure_ascii=False)}\n\n')
                    if len(batch) >= 32:
                        self._write_sse_batch(batch)
                        batch = []
                batch.append('event: content_block_stop\ndata: {"type":"content_block_stop","index":0}\n\n')
                batch.append('event: content_block_start\ndata: {"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}\n\n')
                for d in text:
                    batch.append(f'event: content_block_delta\ndata: {json.dumps({"type": "content_block_delta", "index": 1, "delta": {"type": "text_delta", "text": d}}, ensure_ascii=False)}\n\n')
                    if len(batch) >= 32:
                        self._write_sse_batch(batch)
                        batch = []
                batch.append('event: content_block_stop\ndata: {"type":"content_block_stop","index":1}\n\n')
                batch.append(f'event: content_block_start\ndata: {json.dumps({"type": "content_block_start", "index": 2, "content_block": {"type": "tool_use", "id": f"toolu_{nonce}", "name": "workspace_tool_00", "input": {}}}, ensure_ascii=False)}\n\n')
                for d in tool_chunks:
                    batch.append(f'event: content_block_delta\ndata: {json.dumps({"type": "content_block_delta", "index": 2, "delta": {"type": "input_json_delta", "partial_json": d}}, ensure_ascii=False)}\n\n')
                    if len(batch) >= 32:
                        self._write_sse_batch(batch)
                        batch = []
                batch.append('event: content_block_stop\ndata: {"type":"content_block_stop","index":2}\n\n')
                batch.append(f'event: message_delta\ndata: {json.dumps({"type": "message_delta", "delta": {"stop_reason": "tool_use", "stop_sequence": None}, "usage": {"output_tokens": out_tokens}}, ensure_ascii=False)}\n\n')
                batch.append('event: message_stop\ndata: {"type":"message_stop"}\n\n')
                self._write_sse_batch(batch)

        class Server(http.server.ThreadingHTTPServer):
            allow_reuse_address = True
            daemon_threads = True
            request_queue_size = 256

        self.server = Server(("127.0.0.1", 0), Handler)
        self.port = self.server.server_port
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def reset_modes(self):
        with self.lock:
            self.channel_modes.clear()
            self.request_rules.clear()

    def set_channel_mode(self, channel_id: int, mode):
        with self.lock:
            if mode is None:
                self.channel_modes.pop(channel_id, None)
            else:
                self.channel_modes[channel_id] = mode

    def set_request_rule(self, nonce: str, channel_id: int, mode: str):
        with self.lock:
            self.request_rules.setdefault(nonce, {})[channel_id] = mode

    def register_expected(self, nonce: str, protocol: str, req_hash: str):
        with self.lock:
            self.expected_req_hashes[nonce] = (protocol, req_hash)

    def get_calls(self, nonce: str):
        with self.lock:
            return list(self.calls_by_nonce.get(nonce, []))

    def get_expected_resp(self, nonce: str):
        with self.lock:
            return self.expected_resp_hashes.get(nonce)

    def close(self):
        self.server.shutdown()
        self.server.server_close()


# ---------------------------------------------------------------------------
# 双实例网关集群管理（共享同一 Redis + 同一 WAL SQLite）
# ---------------------------------------------------------------------------
class GatewayCluster:
    def __init__(self, binary: Path, redis_url: str, upstream_port: int, log_dir: Path, tag: str):
        self.binary = binary
        self.redis_url = redis_url
        self.upstream_port = upstream_port
        self.log_dir = log_dir
        self.tag = tag
        self.root = Path(tempfile.mkdtemp(prefix=f"cooldown-accept-{tag}-{os.getpid()}-"))
        self.dbpath = self.root / "accept.db"
        self.ports = alloc_ports(2)
        self.procs = []
        self.logfiles = []
        self._rr_lock = threading.Lock()
        self._rr_idx = 0
        self.version = ""

    def next_port(self):
        with self._rr_lock:
            p = self.ports[self._rr_idx % len(self.ports)]
            self._rr_idx += 1
            return p

    def _base_env(self, listen_port: int, node_type: str, skip_migrate: bool, sqlite_uri: str):
        return {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(self.root),
            "TMPDIR": str(self.root),
            "PORT": str(listen_port),
            "NODE_TYPE": node_type,
            "SKIP_AUTO_MIGRATE": "true" if skip_migrate else "false",
            "SQLITE_PATH": sqlite_uri,
            "SQL_DSN": "",
            "LOG_SQL_DSN": "",
            "SQL_MAX_OPEN_CONNS": "1",
            "SQL_MAX_IDLE_CONNS": "1",
            "REDIS_CONN_STRING": self.redis_url,
            "REDIS_POOL_SIZE": "32",
            "MEMORY_CACHE_ENABLED": "true",
            "SYNC_FREQUENCY": "60",
            "BATCH_UPDATE_ENABLED": "false",
            "GLOBAL_API_RATE_LIMIT_ENABLE": "false",
            "SESSION_SECRET": f"isolated-cooldown-accept-{self.tag}-{os.getpid()}",
            "GIN_MODE": "release",
        }

    def start(self):
        # 第一步：单实例启动一次建表
        init_log = (self.log_dir / f"{self.tag}-init.log").open("w")
        p0 = subprocess.Popen(
            [str(self.binary)], cwd=self.root,
            env=self._base_env(self.ports[0], "master", False, str(self.dbpath)),
            stdout=init_log, stderr=subprocess.STDOUT,
        )
        try:
            wait_until(lambda: request(f"http://127.0.0.1:{self.ports[0]}/api/status")[0] == 200, 45)
        finally:
            p0.terminate()
            try:
                p0.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p0.kill()
                p0.wait()
            init_log.close()

        # 第二步：开启 SQLite WAL + busy_timeout=30000 并写入测试数据与贴近生产的网关配置
        with sqlite3.connect(self.dbpath, timeout=30) as db:
            db.execute("PRAGMA journal_mode=WAL;")
            db.execute("PRAGMA synchronous=NORMAL;")
            db.execute("PRAGMA busy_timeout=30000;")
            db.execute(
                'INSERT INTO users (id,username,password,display_name,role,status,quota,"group",aff_code,setting) VALUES (101,?,?,?,?,?,?,?,?,?)',
                ("syntheticaccept", "unused", "syntheticaccept", 1, 1, 10_000_000_000, "default", "synthacc", "{}"),
            )
            db.execute(
                'INSERT INTO tokens (id,user_id,key,status,name,expired_time,remain_quota,unlimited_quota,model_limits_enabled,model_limits,"group") VALUES (201,101,?,1,?,-1,10000000000,1,0,?,?)',
                ("syntheticaccept201", "synthetic-accept", "", "default"),
            )
            # Responses 3 渠道（主/备一/备二：301/302/303，优先级 100/90/80）
            for cid, prio in ((301, 100), (302, 90), (303, 80)):
                settings = json.dumps({"twork_runtime": "pi", "twork_wire_api": "responses", "pass_through_body_enabled": False})
                db.execute(
                    'INSERT INTO channels (id,type,key,status,name,models,"group",base_url,priority,weight,auto_ban,ratio,setting,settings,channel_info) VALUES (?,1,?,1,?,?,?,?,?,1,1,1,?,?,?)',
                    (cid, "synthetic-upstream-key", f"resp-{cid}", RESPONSES_MODEL, "default", f"http://127.0.0.1:{self.upstream_port}/{cid}", prio, settings, "{}", sqlite3.Binary(b"{}")),
                )
                db.execute('INSERT INTO abilities ("group",model,channel_id,enabled,priority,weight) VALUES (?,?,?,1,?,1)', ("default", RESPONSES_MODEL, cid, prio))
                db.execute('INSERT INTO token_model_channels (token_id,model_id,channel_id) VALUES (201,?,?)', (RESPONSES_MODEL, cid))
            # Chat 2 渠道（主/备：311/312，优先级 100/90）
            for cid, prio in ((311, 100), (312, 90)):
                db.execute(
                    'INSERT INTO channels (id,type,key,status,name,models,"group",base_url,priority,weight,auto_ban,ratio,setting,settings,channel_info) VALUES (?,1,?,1,?,?,?,?,?,1,1,1,?,?,?)',
                    (cid, "synthetic-upstream-key", f"chat-{cid}", CHAT_MODEL, "default", f"http://127.0.0.1:{self.upstream_port}/{cid}", prio, "{}", "{}", sqlite3.Binary(b"{}")),
                )
                db.execute('INSERT INTO abilities ("group",model,channel_id,enabled,priority,weight) VALUES (?,?,?,1,?,1)', ("default", CHAT_MODEL, cid, prio))
            # Claude 2 渠道（主/备：321/322，Anthropic type=14，优先级 100/90）
            for cid, prio in ((321, 100), (322, 90)):
                db.execute(
                    'INSERT INTO channels (id,type,key,status,name,models,"group",base_url,priority,weight,auto_ban,ratio,setting,settings,channel_info) VALUES (?,14,?,1,?,?,?,?,?,1,1,1,?,?,?)',
                    (cid, "synthetic-upstream-key", f"claude-{cid}", CLAUDE_MODEL, "default", f"http://127.0.0.1:{self.upstream_port}/{cid}", prio, "{}", "{}", sqlite3.Binary(b"{}")),
                )
                db.execute('INSERT INTO abilities ("group",model,channel_id,enabled,priority,weight) VALUES (?,?,?,1,?,1)', ("default", CLAUDE_MODEL, cid, prio))

            affinity = {
                "enabled": True,
                "switch_on_success": True,
                "keep_on_channel_disabled": False,
                "max_entries": 100000,
                "default_ttl_seconds": 3600,
                "rules": [
                    {
                        "name": "twork session",
                        "model_regex": ["^.+$"],
                        "path_regex": ["^/v1/(messages|responses|chat/completions)$"],
                        "key_sources": [
                            {"type": "request_header", "key": "X-Twork-Session"},
                            {"type": "gjson", "path": "prompt_cache_key"},
                        ],
                        "ttl_seconds": 3600,
                        "skip_retry_on_failure": False,
                        "include_using_group": True,
                        "include_model_name": True,
                        "include_rule_name": True,
                    },
                ],
            }
            options = {
                "RetryTimes": "3",
                "channel_health_setting.soft_failure_cooldown_enabled": "true",
                "channel_health_setting.soft_failure_cooldown_seconds": "60",
                "channel_health_setting.soft_failure_max_attempts": "5",
                "general_setting.ping_interval_enabled": "true",
                "general_setting.ping_interval_seconds": "1",
                "performance_setting.monitor_enabled": "false",
                "channel_affinity_setting": json.dumps(affinity),
                "ModelRatio": json.dumps({RESPONSES_MODEL: 0.01, CHAT_MODEL: 0.01, CLAUDE_MODEL: 0.01}),
                "CompletionRatio": json.dumps({RESPONSES_MODEL: 1, CHAT_MODEL: 1, CLAUDE_MODEL: 1}),
                "GroupRatio": json.dumps({"default": 1}),
            }
            for k, v in affinity.items():
                options["channel_affinity_setting." + k] = json.dumps(v)
            for k, v in options.items():
                db.execute("INSERT OR REPLACE INTO options (key,value) VALUES (?,?)", (k, v))

        # 第三步：并行启动双网关实例（master + slave，跳过二次迁移，共享 WAL SQLite + 同一 Redis）
        sqlite_uri = f"file:{self.dbpath}?_pragma=journal_mode(WAL)&_pragma=busy_timeout(30000)&_pragma=synchronous(NORMAL)"
        for idx, (listen_port, node_type) in enumerate([(self.ports[0], "master"), (self.ports[1], "slave")]):
            lf = (self.log_dir / f"{self.tag}-gw{idx + 1}.log").open("w")
            self.logfiles.append(lf)
            proc = subprocess.Popen(
                [str(self.binary)], cwd=self.root,
                env=self._base_env(listen_port, node_type, True, sqlite_uri),
                stdout=lf, stderr=subprocess.STDOUT,
            )
            self.procs.append(proc)
        for listen_port in self.ports:
            wait_until(lambda p=listen_port: request(f"http://127.0.0.1:{p}/api/status")[0] == 200, 45)
        self.version = json.loads(request(f"http://127.0.0.1:{self.ports[0]}/api/status")[1])["data"].get("version", "")

    def rss_mb(self):
        pids = [str(p.pid) for p in self.procs if p.poll() is None]
        if not pids:
            return {"gw1": 0.0, "gw2": 0.0, "total": 0.0}
        out = subprocess.check_output(["ps", "-o", "pid=,rss=", "-p", ",".join(pids)], text=True)
        rss_map = {}
        for line in out.strip().splitlines():
            parts = line.split()
            if len(parts) == 2:
                rss_map[int(parts[0])] = int(parts[1]) / 1024.0
        g1 = round(rss_map.get(self.procs[0].pid, 0.0), 2)
        g2 = round(rss_map.get(self.procs[1].pid, 0.0), 2)
        return {"gw1": g1, "gw2": g2, "total": round(g1 + g2, 2)}

    def query_logs(self, log_type: int = 2, model_name: str | None = None):
        with sqlite3.connect(self.dbpath, timeout=30) as db:
            if model_name:
                return db.execute(
                    "SELECT id,channel_id,model_name,quota,prompt_tokens,completion_tokens,other,request_id FROM logs WHERE token_id=201 AND type=? AND model_name=? ORDER BY id",
                    (log_type, model_name),
                ).fetchall()
            return db.execute(
                "SELECT id,channel_id,model_name,quota,prompt_tokens,completion_tokens,other,request_id FROM logs WHERE token_id=201 AND type=? ORDER BY id",
                (log_type,),
            ).fetchall()

    def disabled_count(self) -> int:
        with sqlite3.connect(self.dbpath, timeout=30) as db:
            return db.execute("SELECT COUNT(*) FROM channel_model_disabled").fetchone()[0]

    def check_sqlite_lock_errors(self):
        hits = []
        for idx in (1, 2):
            p = self.log_dir / f"{self.tag}-gw{idx}.log"
            if p.exists():
                txt = p.read_text(errors="replace")
                for needle in ("database is locked", "SQLITE_BUSY"):
                    cnt = txt.count(needle)
                    if cnt:
                        hits.append({"instance": f"gw{idx}", "pattern": needle, "count": cnt})
        return hits

    def stop(self):
        for p in self.procs:
            if p.poll() is None:
                p.terminate()
        for p in self.procs:
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
        self.procs.clear()
        for lf in self.logfiles:
            lf.close()
        self.logfiles.clear()
        shutil.rmtree(self.root, ignore_errors=True)


# ---------------------------------------------------------------------------
# 客户端流式请求与正文完整性/无重复段落/单一结束事件校验
# ---------------------------------------------------------------------------
def send_stream_request(
    cluster: GatewayCluster,
    upstream: SyntheticUpstream,
    factory: PayloadFactory,
    protocol: str,
    session_id: str,
    req_nonce: str,
    size_tier: str = "0.5MB",
    output_chunks: int = 225,
    gw_port: int | None = None,
    timeout: float = 45.0,
    expect_complete: bool = True,
    abort_after_text_chunks: int | None = None,
    close_on_error_event: bool = False,
):
    raw, req_hash, req_bytes = factory.make_request(protocol, session_id, req_nonce, size_tier, output_chunks)
    upstream.register_expected(req_nonce, protocol, req_hash)

    headers = {
        "Authorization": "Bearer sk-syntheticaccept201",
        "Content-Type": "application/json",
        "X-Twork-Session": session_id,
    }
    if protocol == "responses":
        path = "/v1/responses"
        headers.update({
            "X-Twork-Client-Version": "4.0.0",
            "X-Twork-Client-Capabilities": "model-routes-v3",
            "X-Twork-Route-Mode": "model",
            "X-Twork-Agent-Runtime": "pi",
            "X-Twork-Wire-Api": "responses",
        })
    elif protocol == "chat":
        path = "/v1/chat/completions"
    elif protocol == "claude":
        path = "/v1/messages"
        headers["anthropic-version"] = "2023-06-01"
    else:
        raise ValueError(protocol)

    listen_port = gw_port or cluster.next_port()
    t0 = time.monotonic()
    ttft_ms = None
    ping_count = 0
    reasoning_parts = []
    text_parts = []
    tool_parts = []
    terminal_count = 0
    error_events = []
    status = 0
    raw_err = ""
    request_id = ""
    aborted_by_client = False

    conn = http.client.HTTPConnection("127.0.0.1", listen_port, timeout=timeout)
    try:
        conn.request("POST", path, body=raw, headers=headers)
        resp = conn.getresponse()
        status = resp.status
        request_id = resp.getheader("X-Oneapi-Request-Id", "") or ""
        if status != 200:
            raw_err = resp.read().decode("utf-8", errors="replace")[:500]
        else:
            while True:
                line_b = resp.readline()
                if not line_b:
                    break
                line = line_b.decode("utf-8", errors="replace").rstrip("\r\n")
                if not line:
                    continue
                if line.startswith(":"):
                    ping_count += 1
                    continue
                if not line.startswith("data:"):
                    continue
                data_str = line[5:].strip()
                if data_str == "[DONE]":
                    if protocol == "chat":
                        terminal_count += 1
                    continue
                try:
                    ev = json.loads(data_str)
                except json.JSONDecodeError:
                    continue

                if protocol == "responses":
                    ev_type = ev.get("type", "")
                    if ev_type == "response.reasoning_summary_text.delta":
                        if ttft_ms is None:
                            ttft_ms = (time.monotonic() - t0) * 1000.0
                        reasoning_parts.append(ev.get("delta", ""))
                    elif ev_type == "response.output_text.delta":
                        if ttft_ms is None:
                            ttft_ms = (time.monotonic() - t0) * 1000.0
                        text_parts.append(ev.get("delta", ""))
                    elif ev_type == "response.function_call_arguments.delta":
                        tool_parts.append(ev.get("delta", ""))
                    elif ev_type == "response.completed":
                        terminal_count += 1
                    elif ev_type in ("error", "response.failed"):
                        error_events.append(ev)
                        if close_on_error_event:
                            break
                elif protocol == "chat":
                    if "error" in ev:
                        error_events.append(ev)
                        if close_on_error_event:
                            break
                        continue
                    choices = ev.get("choices") or []
                    if choices:
                        delta = choices[0].get("delta") or {}
                        if delta.get("reasoning_content"):
                            if ttft_ms is None:
                                ttft_ms = (time.monotonic() - t0) * 1000.0
                            reasoning_parts.append(delta["reasoning_content"])
                        if delta.get("content"):
                            if ttft_ms is None:
                                ttft_ms = (time.monotonic() - t0) * 1000.0
                            text_parts.append(delta["content"])
                        for tc in delta.get("tool_calls") or []:
                            fn = tc.get("function") or {}
                            if fn.get("arguments"):
                                tool_parts.append(fn["arguments"])
                elif protocol == "claude":
                    ev_type = ev.get("type", "")
                    if ev_type == "content_block_delta":
                        delta = ev.get("delta") or {}
                        dt = delta.get("type", "")
                        if dt == "thinking_delta":
                            if ttft_ms is None:
                                ttft_ms = (time.monotonic() - t0) * 1000.0
                            reasoning_parts.append(delta.get("thinking", ""))
                        elif dt == "text_delta":
                            if ttft_ms is None:
                                ttft_ms = (time.monotonic() - t0) * 1000.0
                            text_parts.append(delta.get("text", ""))
                        elif dt == "input_json_delta":
                            tool_parts.append(delta.get("partial_json", ""))
                    elif ev_type == "message_stop":
                        terminal_count += 1
                    elif ev_type == "error":
                        error_events.append(ev)
                        if close_on_error_event:
                            break

                if abort_after_text_chunks is not None and len(text_parts) >= abort_after_text_chunks:
                    aborted_by_client = True
                    break
    except Exception as exc:
        raw_err = f"client_exception: {exc}"
    finally:
        conn.close()

    total_ms = (time.monotonic() - t0) * 1000.0
    integrity_ok = True
    integrity_detail = ""
    if expect_complete and abort_after_text_chunks is None and status == 200:
        exp_out = upstream.get_expected_resp(req_nonce)
        got_r = hashlib.sha256("".join(reasoning_parts).encode("utf-8")).hexdigest()
        got_t = hashlib.sha256("".join(text_parts).encode("utf-8")).hexdigest()
        got_tool = hashlib.sha256("".join(tool_parts).encode("utf-8")).hexdigest()
        if not exp_out:
            integrity_ok = False
            integrity_detail = "missing upstream expected response"
        elif got_r != exp_out["reasoning_sha256"] or got_t != exp_out["text_sha256"] or got_tool != exp_out["tool_sha256"]:
            integrity_ok = False
            integrity_detail = "sha256 mismatch (missing or duplicated segments)"
        elif terminal_count != 1:
            integrity_ok = False
            integrity_detail = f"terminal_count={terminal_count} != 1"
        elif error_events:
            integrity_ok = False
            integrity_detail = f"unexpected error events: {error_events[:1]}"

    return {
        "nonce": req_nonce,
        "request_id": request_id,
        "protocol": protocol,
        "session": session_id,
        "gw_port": listen_port,
        "size_tier": size_tier,
        "req_bytes": req_bytes,
        "output_chunks": output_chunks,
        "status": status,
        "calls": upstream.get_calls(req_nonce),
        "ping_count": ping_count,
        "ttft_ms": round(ttft_ms if ttft_ms is not None else total_ms, 2),
        "total_ms": round(total_ms, 2),
        "terminal_count": terminal_count,
        "text_chunks_received": len(text_parts),
        "aborted_by_client": aborted_by_client,
        "error_events": error_events,
        "raw_err": raw_err,
        "integrity_ok": integrity_ok,
        "integrity_detail": integrity_detail,
    }


def percentile(values, p: float):
    if not values:
        return 0.0
    s = sorted(values)
    k = (len(s) - 1) * (p / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return round(s[int(k)], 2)
    return round(s[f] * (c - k) + s[c] * (k - f), 2)


# ---------------------------------------------------------------------------
# 场景执行（新二进制严格断言 / 旧二进制基线只记录不断言）
# ---------------------------------------------------------------------------
def run_suite(
    binary: Path,
    redis_url: str,
    output_dir: Path,
    tag: str,
    scenarios: list[str],
    assert_mode: bool,
    redis_container: str | None = None,
):
    print(f"\n=== [{tag}] 启动验收套件 (scenarios={scenarios}, assert={assert_mode}) ===", flush=True)
    factory = PayloadFactory()
    upstream = SyntheticUpstream(factory)
    rcli = SimpleRedis(redis_url)
    rcli.cmd("FLUSHDB")

    # 若未指定容器名且要跑场景 G，使用透明 TCP 代理以支持精确停 5 秒再恢复
    proxy = None
    gw_redis_url = redis_url
    if "G" in scenarios and not redis_container:
        parsed = urllib.parse.urlparse(redis_url)
        proxy = ToggleTCPProxy(parsed.hostname or "127.0.0.1", parsed.port or 6379)
        gw_redis_url = f"redis://127.0.0.1:{proxy.listen_port}/{rcli.db}"

    cluster = GatewayCluster(binary, gw_redis_url, upstream.port, output_dir, tag)
    cluster.start()
    nonce_seq = [0]
    nonce_lock = threading.Lock()

    def next_nonce(prefix: str) -> str:
        with nonce_lock:
            nonce_seq[0] += 1
            return f"{tag}_{os.getpid()}_{prefix}_{nonce_seq[0]:05d}"

    def wait_logs_delta(before_count: int, expected_delta: int, model_name: str | None = None, timeout_s: float = 15.0):
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            cur = len(cluster.query_logs(2, model_name))
            if cur >= before_count + expected_delta:
                return cluster.query_logs(2, model_name)[before_count:]
            time.sleep(0.1)
        return cluster.query_logs(2, model_name)[before_count:]

    results = {}
    product_findings = []
    known_issues = []

    try:
        # ------------------------------------------------------------------
        # 场景 A：20 个长对话并发流式，全部粘在主渠道
        # ------------------------------------------------------------------
        if "A" in scenarios:
            print(f"[{tag}] 运行场景 A: 20 并发长对话流式（四档请求体 + 三档输出）...", flush=True)
            upstream.reset_modes()
            logs_before = len(cluster.query_logs(2, RESPONSES_MODEL))
            tiers = ["0.5MB", "0.5MB", "1.6MB", "2.1MB", "3.0MB"]
            outs = [225, 225, 1300, 1300, 5800]

            def job_a(i):
                sess = f"sess-a-{i:02d}"
                tier = tiers[i % len(tiers)]
                out_c = outs[i % len(outs)]
                r1 = send_stream_request(cluster, upstream, factory, "responses", sess, next_nonce("a1"), tier, out_c, gw_port=cluster.ports[i % 2])
                r2 = send_stream_request(cluster, upstream, factory, "responses", sess, next_nonce("a2"), "0.5MB", 225, gw_port=cluster.ports[(i + 1) % 2])
                return r1, r2

            with concurrent.futures.ThreadPoolExecutor(max_workers=20) as pool:
                pairs = list(pool.map(job_a, range(20)))
            all_a = [r for pair in pairs for r in pair]
            new_logs = wait_logs_delta(logs_before, len(all_a), RESPONSES_MODEL)
            displaced = sum(1 for r in all_a if r["calls"] != [301])
            failures = sum(1 for r in all_a if r["status"] != 200 or not r["integrity_ok"])
            ok = failures == 0 and displaced == 0 and len(new_logs) == len(all_a)
            results["A"] = {
                "passed": ok if assert_mode else None,
                "expected": "20 个长对话（两轮共 40 次跨双实例流式）全部 200、内容与 SHA-256 一致、全粘主渠道 301、结算 40 次",
                "actual": {
                    "requests": len(all_a),
                    "failures": failures,
                    "other_conv_displaced": displaced,
                    "consume_logs": len(new_logs),
                    "ttft_p50_ms": percentile([r["ttft_ms"] for r in all_a], 50),
                    "ttft_p95_ms": percentile([r["ttft_ms"] for r in all_a], 95),
                    "total_p50_ms": percentile([r["total_ms"] for r in all_a], 50),
                    "total_p95_ms": percentile([r["total_ms"] for r in all_a], 95),
                    "tiers_covered": sorted({r["size_tier"] for r in all_a}),
                    "output_tiers_covered": sorted({r["output_chunks"] for r in all_a}),
                },
            }
            print(f"[{tag}] 场景 A 完成: ok={ok}, displaced={displaced}, failures={failures}", flush=True)

        # ------------------------------------------------------------------
        # 场景 B：排队超限两种（先发心跳再流内 gateway_concurrency_limit；立即 429 gateway_queue_full）
        # ------------------------------------------------------------------
        if "B" in scenarios:
            print(f"[{tag}] 运行场景 B: 两种排队超限 + 真实 60 秒降级回归...", flush=True)
            upstream.reset_modes()
            rcli.cmd("FLUSHDB")
            # 先把 3 条会话粘在主渠道 301
            for s in ("sess-b-hb", "sess-b-qf", "sess-b-other"):
                send_stream_request(cluster, upstream, factory, "responses", s, next_nonce("b_init"), "0.5MB", 225)
            logs_before = len(cluster.query_logs(2, RESPONSES_MODEL))

            # B1：心跳 + 流内 gateway_concurrency_limit
            n_hb = next_nonce("b_hb")
            upstream.set_request_rule(n_hb, 301, "heartbeat_concurrency_limit")
            r_hb = send_stream_request(cluster, upstream, factory, "responses", "sess-b-hb", n_hb, "1.6MB", 1300)
            t_b1_done = time.monotonic()

            # 立刻用另一条会话验证仍在主渠道 301
            r_other_1 = send_stream_request(cluster, upstream, factory, "responses", "sess-b-other", next_nonce("b_other1"), "0.5MB", 225)

            # B2：立即 429 gateway_queue_full
            n_qf = next_nonce("b_qf")
            upstream.set_request_rule(n_qf, 301, "queue_full_429")
            r_qf = send_stream_request(cluster, upstream, factory, "responses", "sess-b-qf", n_qf, "1.6MB", 225)
            t_b2_done = time.monotonic()

            # 立刻用另一条会话验证仍在主渠道 301
            r_other_2 = send_stream_request(cluster, upstream, factory, "responses", "sess-b-other", next_nonce("b_other2"), "0.5MB", 225)

            # 60 秒内：两条排队对话仍走备用 302，别的对话一直在主渠道 301
            time.sleep(10.0)
            r_hb_in60 = send_stream_request(cluster, upstream, factory, "responses", "sess-b-hb", next_nonce("b_hb_in60"), "0.5MB", 225)
            r_qf_in60 = send_stream_request(cluster, upstream, factory, "responses", "sess-b-qf", next_nonce("b_qf_in60"), "0.5MB", 225)
            r_other_in60 = send_stream_request(cluster, upstream, factory, "responses", "sess-b-other", next_nonce("b_other_in60"), "0.5MB", 225)

            # 真实等待满 61 秒（自 B2 成功后）验证两条对话均回主渠道 301
            if assert_mode:
                wait_remain = max(0.0, (t_b2_done + 62.0) - time.monotonic())
                print(f"[{tag}] 场景 B 等待真实 60s 降级窗口到期（剩余 {wait_remain:.1f}s）...", flush=True)
                time.sleep(wait_remain)
                r_hb_after60 = send_stream_request(cluster, upstream, factory, "responses", "sess-b-hb", next_nonce("b_hb_after60"), "0.5MB", 225)
                r_qf_after60 = send_stream_request(cluster, upstream, factory, "responses", "sess-b-qf", next_nonce("b_qf_after60"), "0.5MB", 225)
                expected_log_cnt = 9
            else:
                r_hb_after60 = None
                r_qf_after60 = None
                expected_log_cnt = 7

            new_logs = wait_logs_delta(logs_before, expected_log_cnt, RESPONSES_MODEL)
            disabled = cluster.disabled_count()
            other_displaced = sum(1 for r in (r_other_1, r_other_2, r_other_in60) if r["calls"] != [301])

            b_ok = (
                r_hb["status"] == 200 and r_hb["integrity_ok"] and r_hb["calls"] == [301, 302] and r_hb["ping_count"] >= 1
                and r_qf["status"] == 200 and r_qf["integrity_ok"] and r_qf["calls"] == [301, 302]
                and other_displaced == 0
                and r_hb_in60["calls"] == [302] and r_qf_in60["calls"] == [302]
                and (r_hb_after60 is not None and r_hb_after60["calls"] == [301])
                and (r_qf_after60 is not None and r_qf_after60["calls"] == [301])
                and len(new_logs) == expected_log_cnt
                and disabled == 0
            )
            results["B"] = {
                "passed": b_ok if assert_mode else None,
                "expected": "两种排队均换备 302 成功且各结算 1 次、收到真实心跳、其他对话一直在 301、60s 内走 302、60s 后回 301、无冷却无禁用",
                "actual": {
                    "b1_heartbeat_calls": r_hb["calls"],
                    "b1_ping_count": r_hb["ping_count"],
                    "b1_integrity_ok": r_hb["integrity_ok"],
                    "b2_queue_full_calls": r_qf["calls"],
                    "b2_integrity_ok": r_qf["integrity_ok"],
                    "other_conv_calls": [r_other_1["calls"], r_other_2["calls"], r_other_in60["calls"]],
                    "other_conv_displaced": other_displaced,
                    "in_60s_calls": {"hb": r_hb_in60["calls"], "qf": r_qf_in60["calls"]},
                    "after_60s_calls": {"hb": r_hb_after60["calls"], "qf": r_qf_after60["calls"]} if r_hb_after60 else None,
                    "consume_logs": len(new_logs),
                    "expected_consume_logs": expected_log_cnt,
                    "disabled_count": disabled,
                },
            }
            print(f"[{tag}] 场景 B 完成: ok={b_ok}, other_displaced={other_displaced}", flush=True)

        # ------------------------------------------------------------------
        # 场景 C：偶发（单条 500、连接被重置 RST、同一秒 5 条失败），断言别的对话不受影响
        # ------------------------------------------------------------------
        if "C" in scenarios:
            print(f"[{tag}] 运行场景 C: 单条 500 / 连接被重置 / 同 1 秒 5 条失败...", flush=True)
            upstream.reset_modes()
            rcli.cmd("FLUSHDB")
            send_stream_request(cluster, upstream, factory, "responses", "sess-c-other", next_nonce("c_init"), "0.5MB", 225)

            # C1: 单条 500
            n_500 = next_nonce("c_500")
            upstream.set_request_rule(n_500, 301, "http_500")
            r_500 = send_stream_request(cluster, upstream, factory, "responses", "sess-c-500", n_500, "1.6MB", 225)
            r_other_after_500 = send_stream_request(cluster, upstream, factory, "responses", "sess-c-other", next_nonce("c_o1"), "0.5MB", 225)

            # C2: 单条 TCP RST
            n_rst = next_nonce("c_rst")
            upstream.set_request_rule(n_rst, 301, "rst")
            r_rst = send_stream_request(cluster, upstream, factory, "responses", "sess-c-rst", n_rst, "0.5MB", 225)
            r_other_after_rst = send_stream_request(cluster, upstream, factory, "responses", "sess-c-other", next_nonce("c_o2"), "0.5MB", 225)

            # C3: 同一秒内 5 条并发 500（跨双实例共享 Redis 计数，时间跨度 < 3s 不触发整体冷却）
            burst_nonces = [next_nonce(f"c_burst_{i}") for i in range(5)]
            for bn in burst_nonces:
                upstream.set_request_rule(bn, 301, "http_500")
            t_burst_start = time.monotonic()

            def burst_job(idx):
                return send_stream_request(
                    cluster, upstream, factory, "responses", f"sess-c-burst-{idx}", burst_nonces[idx],
                    "0.5MB", 225, gw_port=cluster.ports[idx % 2],
                )

            with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
                burst_res = list(pool.map(burst_job, range(5)))
            burst_span_s = round(time.monotonic() - t_burst_start, 3)
            r_other_after_burst = send_stream_request(cluster, upstream, factory, "responses", "sess-c-other", next_nonce("c_o3"), "0.5MB", 225)
            # 再发 4 条成功请求彻底清零观测计数，免得影响后续场景
            for k in range(4):
                send_stream_request(cluster, upstream, factory, "responses", "sess-c-other", next_nonce(f"c_clr{k}"), "0.5MB", 225)

            other_displaced = sum(1 for r in (r_other_after_500, r_other_after_rst, r_other_after_burst) if r["calls"] != [301])
            c_ok = (
                r_500["status"] == 200 and r_500["calls"] == [301, 302] and r_500["integrity_ok"]
                and r_rst["status"] == 200 and r_rst["calls"] == [301, 302] and r_rst["integrity_ok"]
                and all(r["status"] == 200 and r["calls"] == [301, 302] and r["integrity_ok"] for r in burst_res)
                and other_displaced == 0
                and cluster.disabled_count() == 0
            )
            results["C"] = {
                "passed": c_ok if assert_mode else None,
                "expected": "单条 500、单条 RST、同 1 秒 5 条并发 500 均切换成功，主渠道不冷却，其他对话始终走 301",
                "actual": {
                    "single_500_calls": r_500["calls"],
                    "single_rst_calls": r_rst["calls"],
                    "burst5_span_s": burst_span_s,
                    "burst5_calls": [r["calls"] for r in burst_res],
                    "other_conv_calls": [r_other_after_500["calls"], r_other_after_rst["calls"], r_other_after_burst["calls"]],
                    "other_conv_displaced": other_displaced,
                    "disabled_count": cluster.disabled_count(),
                },
            }
            print(f"[{tag}] 场景 C 完成: ok={c_ok}, burst_span={burst_span_s}s, other_displaced={other_displaced}", flush=True)

        # ------------------------------------------------------------------
        # 场景 D：渠道真坏（快失败 + 每条 8 秒慢失败），记录首次失败到整体冷却秒数、冷却后不打主渠道、60 秒后试探回主、用户侧失败 0
        # ------------------------------------------------------------------
        if "D" in scenarios:
            print(f"[{tag}] 运行场景 D: 渠道真坏（D1 快失败 + D2 慢 8s 失败 + 各真实 60s 恢复）...", flush=True)
            d_sub = {}
            for sub_name, fail_mode, step_sleep in (("fast_500", "http_500", 1.0), ("slow_8s_500", "slow_8s_500", 0.5)):
                upstream.reset_modes()
                rcli.cmd("FLUSHDB")
                send_stream_request(cluster, upstream, factory, "responses", f"sess-d-{sub_name}-base", next_nonce("d_init"), "0.5MB", 225)
                upstream.set_channel_mode(301, fail_mode)
                user_failures = 0
                t_first_fail = None
                t_cooled = None
                trigger_trace = []
                # 轮询双实例持续触发，直到某请求不再打 301（说明整体冷却生效）
                for idx in range(15):
                    r = send_stream_request(cluster, upstream, factory, "responses", f"sess-d-{sub_name}-{idx}", next_nonce(f"d_{sub_name}_{idx}"), "0.5MB", 225)
                    now = time.monotonic()
                    if r["status"] != 200 or not r["integrity_ok"]:
                        user_failures += 1
                    trigger_trace.append({"idx": idx, "calls": r["calls"], "t_rel": round(now - (t_first_fail or now), 2)})
                    if 301 in r["calls"] and t_first_fail is None:
                        t_first_fail = now
                    elif 301 not in r["calls"] and t_first_fail is not None:
                        # 上一次请求刚触发了冷却（本次直接绕开 301 走 302）
                        t_cooled = trigger_trace[-2]["t_rel"] if len(trigger_trace) >= 2 else round(now - t_first_fail, 2)
                        cool_wall_t = now
                        break
                    time.sleep(step_sleep)

                # 确认冷却期间后续请求均不再打 301
                during_cool = []
                for k in range(3):
                    r = send_stream_request(cluster, upstream, factory, "responses", f"sess-d-{sub_name}-during-{k}", next_nonce(f"d_dur_{k}"), "0.5MB", 225)
                    if r["status"] != 200 or not r["integrity_ok"]:
                        user_failures += 1
                    during_cool.append(r["calls"])

                # 恢复 301，等待真实 60 秒冷却到期后试探回主
                upstream.set_channel_mode(301, "ok")
                wait_s = max(0.0, 58.0 - (time.monotonic() - (t_first_fail + (t_cooled or 0))))
                print(f"[{tag}] 场景 D ({sub_name}) 已冷却(耗时 {t_cooled}s)，等待真实 60s 恢复（{wait_s:.1f}s）...", flush=True)
                time.sleep(wait_s)
                t_probe_ok = None
                probe_calls = None
                for p_idx in range(12):
                    r = send_stream_request(cluster, upstream, factory, "responses", f"sess-d-{sub_name}-probe-{p_idx}", next_nonce(f"d_prb_{p_idx}"), "0.5MB", 225)
                    if r["status"] != 200 or not r["integrity_ok"]:
                        user_failures += 1
                    if r["calls"] == [301]:
                        t_probe_ok = round(time.monotonic() - (t_first_fail + (t_cooled or 0)), 2)
                        probe_calls = r["calls"]
                        break
                    time.sleep(1.5)
                r_after = send_stream_request(cluster, upstream, factory, "responses", f"sess-d-{sub_name}-after", next_nonce("d_after"), "0.5MB", 225)
                if r_after["status"] != 200 or not r_after["integrity_ok"]:
                    user_failures += 1

                sub_ok = (
                    t_cooled is not None
                    and t_cooled >= 2.8
                    and all(c == [302] for c in during_cool)
                    and probe_calls == [301]
                    and t_probe_ok is not None and 58.0 <= t_probe_ok <= 72.0
                    and r_after["calls"] == [301]
                    and user_failures == 0
                )
                d_sub[sub_name] = {
                    "passed": sub_ok,
                    "seconds_first_fail_to_cooldown": t_cooled,
                    "during_cooldown_calls": during_cool,
                    "seconds_cooldown_to_probe_recovery": t_probe_ok,
                    "after_recovery_calls": r_after["calls"],
                    "user_failures": user_failures,
                    "trigger_trace": trigger_trace,
                }
                print(f"[{tag}] 场景 D ({sub_name}) 完成: ok={sub_ok}, to_cool={t_cooled}s, to_recover={t_probe_ok}s, user_failures={user_failures}", flush=True)

            d_ok = all(v["passed"] for v in d_sub.values())
            results["D"] = {
                "passed": d_ok if assert_mode else None,
                "expected": "快失败与 8s 慢失败均在 >=3s 后整体冷却、冷却期不再打 301、恢复后约 60s 试探回 301、用户侧失败数为 0",
                "actual": d_sub,
            }

        # ------------------------------------------------------------------
        # 场景 E：单次断流（输出一半断开）—— Responses、Chat、Claude 各一次
        # 新规则：单次偶发断流不冷却渠道，且同一对话下一轮仍留在主渠道复用缓存，另一对话也走主渠道，断流那条仍只结算一次；不再需要 60 秒等待。
        # Claude 已知旧问题（报错不结算、EOF 认不出）记入 known_issue 诊断，不计入 passed。
        # ------------------------------------------------------------------
        if "E" in scenarios:
            print(f"[{tag}] 运行场景 E: Responses / Chat / Claude 单次断流留原渠道且不冷却...", flush=True)
            upstream.reset_modes()
            rcli.cmd("FLUSHDB")
            proto_specs = [
                ("responses", RESPONSES_MODEL, 301, 302, "half_drop_error"),
                ("chat", CHAT_MODEL, 311, 312, "half_drop_eof"),
                ("claude", CLAUDE_MODEL, 321, 322, "half_drop_error"),
            ]
            e_data = {}
            for proto, model_name, pri, bak, drop_mode in proto_specs:
                # 预热粘性
                r_init = send_stream_request(cluster, upstream, factory, proto, f"sess-e-{proto}", next_nonce(f"e_init_{proto}"), "0.5MB", 225)
                r_oinit = send_stream_request(cluster, upstream, factory, proto, f"sess-e-{proto}-other", next_nonce(f"e_oinit_{proto}"), "0.5MB", 225)
                logs_before = len(cluster.query_logs(2, model_name))

                n_drop = next_nonce(f"e_drop_{proto}")
                upstream.set_request_rule(n_drop, pri, drop_mode)
                # 读到错误事件即立刻关闭连接并续发同一对话，不等 EOF
                r_drop = send_stream_request(
                    cluster, upstream, factory, proto, f"sess-e-{proto}", n_drop,
                    "0.5MB", 225, expect_complete=False, close_on_error_event=True,
                )

                # 首断后立即续发：同一对话下一轮仍留在主渠道，另一对话也走主渠道（无渠道冷却，且成功抵消观测计数）
                r_next_same = send_stream_request(cluster, upstream, factory, proto, f"sess-e-{proto}", next_nonce(f"e_next_{proto}"), "0.5MB", 225)
                r_next_other = send_stream_request(cluster, upstream, factory, proto, f"sess-e-{proto}-other", next_nonce(f"e_onext_{proto}"), "0.5MB", 225)

                # 消费日志在续发之后再轮询核对，按请求号（回退按渠道排除续发请求号）区分断流那条
                required_req_ids = {r_next_same.get("request_id", ""), r_next_other.get("request_id", "")} - {""}
                if proto != "claude" and r_drop.get("request_id"):
                    required_req_ids.add(r_drop["request_id"])
                log_deadline = time.monotonic() + 10.0
                while time.monotonic() < log_deadline:
                    all_logs = cluster.query_logs(2, model_name)
                    seen_ids = {row[7] for row in all_logs if len(row) > 7 and row[7]}
                    if required_req_ids and required_req_ids.issubset(seen_ids):
                        break
                    if not required_req_ids and len(all_logs) >= logs_before + (2 if proto == "claude" else 3):
                        break
                    time.sleep(0.1)
                if proto == "claude":
                    # 给极短额外窗口，确保若发生异步结算或重复结算也能被观测到
                    time.sleep(0.3)
                all_logs = cluster.query_logs(2, model_name)
                drop_req_id = r_drop.get("request_id", "")
                if drop_req_id:
                    drop_consume_logs = [row for row in all_logs if len(row) > 7 and row[7] == drop_req_id]
                else:
                    other_req_ids = {r_next_same.get("request_id", ""), r_next_other.get("request_id", "")} - {""}
                    drop_consume_logs = [
                        row for row in all_logs[logs_before:]
                        if row[1] == pri and (len(row) <= 7 or row[7] not in other_req_ids)
                    ]

                e_data[proto] = {
                    "drop_mode": drop_mode,
                    "init_ok": (
                        r_init["status"] == 200 and r_init["integrity_ok"]
                        and r_oinit["status"] == 200 and r_oinit["integrity_ok"]
                    ),
                    "drop_request_id": drop_req_id,
                    "drop_calls": r_drop["calls"],
                    "drop_text_chunks_received": r_drop["text_chunks_received"],
                    "drop_error_events_count": len(r_drop["error_events"]),
                    "drop_consume_logs_count": len(drop_consume_logs),
                    "drop_consume_logs": [row[1:6] for row in drop_consume_logs],
                    "next_same_calls": r_next_same["calls"],
                    "next_same_status": r_next_same["status"],
                    "next_same_integrity_ok": r_next_same["integrity_ok"],
                    "next_other_calls": r_next_other["calls"],
                    "next_other_status": r_next_other["status"],
                    "next_other_integrity_ok": r_next_other["integrity_ok"],
                    "primary": pri,
                    "backup": bak,
                }

            for proto, model_name, pri, bak, _ in proto_specs:
                d = e_data[proto]
                no_retry = d["drop_calls"] == [pri]
                got_partial = d["drop_text_chunks_received"] > 0
                saw_error_event = d["drop_error_events_count"] >= 1
                billed_once = d["drop_consume_logs_count"] == 1 and d["drop_consume_logs"][0][0] == pri and d["drop_consume_logs"][0][2] > 0
                same_stayed_primary = d["next_same_calls"] == [pri] and d["next_same_status"] == 200 and d["next_same_integrity_ok"]
                other_stayed_primary = d["next_other_calls"] == [pri] and d["next_other_status"] == 200 and d["next_other_integrity_ok"]
                d["billed_once"] = billed_once
                d["known_issue"] = None

                if proto == "claude":
                    # Claude 断流结算次数断言不超过 1：0 次仍记 known_issue，1 次须渠道与额度正确，>=2 次算失败。
                    claude_billing_ok = (d["drop_consume_logs_count"] == 0) or billed_once
                    d["passed"] = (d["init_ok"] and no_retry and got_partial and saw_error_event and claude_billing_ok and same_stayed_primary and other_stayed_primary) if assert_mode else None
                    if d["drop_consume_logs_count"] == 0:
                        issue_msg = "Claude 已输出正文后流内报错断流未按实际用量写入消费日志（consume_logs=0；已知旧问题，不计入 passed）"
                        d["known_issue"] = issue_msg
                        known_issues.append({"scenario": "E (claude)", "issue": issue_msg, "evidence": dict(d)})
                    elif assert_mode and not claude_billing_ok:
                        product_findings.append({
                            "scenario": "E (claude)",
                            "issue": f"Claude 断流结算异常（consume_logs={d['drop_consume_logs_count']}，不得超过 1）",
                            "evidence": dict(d),
                        })
                else:
                    d["passed"] = (d["init_ok"] and no_retry and got_partial and saw_error_event and billed_once and same_stayed_primary and other_stayed_primary) if assert_mode else None
                    if assert_mode and not billed_once:
                        product_findings.append({
                            "scenario": f"E ({proto})",
                            "issue": f"{proto} 已输出正文后断流未按实际用量写入消费日志（consume_logs={d['drop_consume_logs_count']}）",
                            "evidence": dict(d),
                        })

            # 补充诊断：Claude 输出一半直接 EOF（无 event: error 且无 message_stop）连断两次仍认不出，记入 known_issue，不计入 passed
            n_ceof1 = next_nonce("e_claude_eof_1")
            upstream.set_request_rule(n_ceof1, 321, "half_drop_eof")
            r_ceof1 = send_stream_request(cluster, upstream, factory, "claude", "sess-e-claude-eof", n_ceof1, "0.5MB", 225, expect_complete=False)
            r_ceof_mid = send_stream_request(cluster, upstream, factory, "claude", "sess-e-claude-eof-other", next_nonce("e_claude_eof_mid"), "0.5MB", 225)
            n_ceof2 = next_nonce("e_claude_eof_2")
            upstream.set_request_rule(n_ceof2, 321, "half_drop_eof")
            r_ceof2 = send_stream_request(cluster, upstream, factory, "claude", "sess-e-claude-eof", n_ceof2, "0.5MB", 225, expect_complete=False)
            r_ceof_same = send_stream_request(cluster, upstream, factory, "claude", "sess-e-claude-eof", next_nonce("e_claude_eof_same"), "0.5MB", 225)
            r_ceof_other = send_stream_request(cluster, upstream, factory, "claude", "sess-e-claude-eof-other", next_nonce("e_claude_eof_other"), "0.5MB", 225)
            ceof_recognized = r_ceof_same["calls"] == [322]
            ceof_diag = {
                "drop1_calls": r_ceof1["calls"],
                "mid_other_calls": r_ceof_mid["calls"],
                "drop2_calls": r_ceof2["calls"],
                "next_same_calls": r_ceof_same["calls"],
                "next_other_calls": r_ceof_other["calls"],
                "degraded_same_on_premature_eof": ceof_recognized,
                "known_issue": None,
            }
            if not ceof_recognized:
                ceof_msg = "Claude 上游输出一半直接 EOF（无 message_stop 且无 error 事件）连断两次时网关仍未判定断流，同一对话未切备用 322（已知旧问题，不计入 passed）"
                ceof_diag["known_issue"] = ceof_msg
                known_issues.append({"scenario": "E (claude premature EOF diagnostic)", "issue": ceof_msg, "evidence": dict(ceof_diag)})
            e_data["claude_eof_diagnostic"] = ceof_diag

            e_other_displaced = sum(1 for p in ("responses", "chat", "claude") if e_data[p]["next_other_calls"] != [e_data[p]["primary"]])
            e_same_stayed_primary = all(e_data[p]["next_same_calls"] == [e_data[p]["primary"]] for p in ("responses", "chat", "claude"))
            e_data["other_conv_displaced"] = e_other_displaced
            e_data["same_conv_stayed_primary"] = e_same_stayed_primary
            e_ok = all(e_data[p]["passed"] is True for p in ("responses", "chat", "claude")) and cluster.disabled_count() == 0
            results["E"] = {
                "passed": e_ok if assert_mode else None,
                "expected": "Responses/Chat/Claude 单次断流：本次不重发、Responses/Chat 结算 1 次、同一对话下一轮仍留主渠道、另一对话也走主渠道无冷却；Claude 旧问题仅记 known_issue",
                "actual": e_data,
            }
            print(
                f"[{tag}] 场景 E 完成: ok={results['E']['passed']} (resp={e_data['responses']['passed']}, "
                f"chat={e_data['chat']['passed']}, claude={e_data['claude']['passed']}, same_stay={e_same_stayed_primary}, displaced={e_other_displaced})",
                flush=True,
            )

        # ------------------------------------------------------------------
        # 场景 F：混合（主排队 + 备一真 429 + 备二成功，下一轮仍走备二）
        # ------------------------------------------------------------------
        if "F" in scenarios:
            print(f"[{tag}] 运行场景 F: 主排队 + 备一真 429 + 备二成功，下一轮仍走备二...", flush=True)
            upstream.reset_modes()
            rcli.cmd("FLUSHDB")
            send_stream_request(cluster, upstream, factory, "responses", "sess-f-main", next_nonce("f_init"), "0.5MB", 225)
            logs_before = len(cluster.query_logs(2, RESPONSES_MODEL))

            n_f = next_nonce("f_mix")
            upstream.set_request_rule(n_f, 301, "queue_full_429")
            upstream.set_request_rule(n_f, 302, "true_429")
            r_f = send_stream_request(cluster, upstream, factory, "responses", "sess-f-main", n_f, "1.6MB", 225)
            # 下一轮应仍走备二 303
            r_f_next = send_stream_request(cluster, upstream, factory, "responses", "sess-f-main", next_nonce("f_next"), "0.5MB", 225)
            # 另一会话仍走主 301（证明 301 未被排队冷却）
            r_f_other = send_stream_request(cluster, upstream, factory, "responses", "sess-f-other", next_nonce("f_other"), "0.5MB", 225)
            # 若另一会话在 301 再遇排队，应跳过已真 429 冷却的 302 直接走 303
            n_f_skip = next_nonce("f_skip302")
            upstream.set_request_rule(n_f_skip, 301, "queue_full_429")
            r_f_skip = send_stream_request(cluster, upstream, factory, "responses", "sess-f-other2", n_f_skip, "0.5MB", 225)
            new_logs = wait_logs_delta(logs_before, 4, RESPONSES_MODEL)

            f_ok = (
                r_f["status"] == 200 and r_f["integrity_ok"] and r_f["calls"] == [301, 302, 303]
                and r_f_next["calls"] == [303]
                and r_f_other["calls"] == [301]
                and r_f_skip["calls"] == [301, 303]
                and len(new_logs) == 4
            )
            results["F"] = {
                "passed": f_ok if assert_mode else None,
                "expected": "主排队+备一真429+备二成功（[301,302,303]），下一轮仍走备二[303]，301未冷却，302已冷却被跳过",
                "actual": {
                    "mix_calls": r_f["calls"],
                    "next_turn_calls": r_f_next["calls"],
                    "other_session_calls": r_f_other["calls"],
                    "backup1_cooled_skip_calls": r_f_skip["calls"],
                    "consume_logs": len(new_logs),
                },
            }
            print(f"[{tag}] 场景 F 完成: ok={f_ok}", flush=True)

        # ------------------------------------------------------------------
        # 场景 G：Redis 中途停 5 秒再恢复：请求不失败、不卡住（记录最慢耗时），61 秒后粘性能回主
        # ------------------------------------------------------------------
        if "G" in scenarios:
            print(f"[{tag}] 运行场景 G: Redis 停 5 秒再恢复 + 真实 61 秒回主...", flush=True)
            upstream.reset_modes()
            rcli.cmd("FLUSHDB")
            # 先建立一条降级会话（走 302），用于验证 Redis 停 5 秒恢复后 61 秒能回主
            n_g_pre = next_nonce("g_pre")
            upstream.set_request_rule(n_g_pre, 301, "queue_full_429")
            r_g_pre = send_stream_request(cluster, upstream, factory, "responses", "sess-g-fb", n_g_pre, "0.5MB", 225)
            t_g_fb = time.monotonic()

            # 停止 Redis 5 秒
            if redis_container:
                subprocess.run(["docker", "stop", "-t", "1", redis_container], check=True, stdout=subprocess.DEVNULL)
                stop_method = f"docker stop {redis_container}"
            else:
                proxy.set_enabled(False)
                stop_method = "local tcp proxy disconnect"

            t_down_start = time.monotonic()
            down_results = []
            idx_g = 0
            while time.monotonic() - t_down_start < 5.0:
                idx_g += 1
                n_g = next_nonce(f"g_down_{idx_g}")
                if idx_g == 2:
                    # 停 Redis 期间夹一条 500 故障切换，测试熔断后不卡住
                    upstream.set_request_rule(n_g, 301, "http_500")
                r = send_stream_request(cluster, upstream, factory, "responses", f"sess-g-down-{idx_g}", n_g, "0.5MB", 225, timeout=20.0)
                down_results.append(r)

            # 恢复 Redis
            if redis_container:
                subprocess.run(["docker", "start", redis_container], check=True, stdout=subprocess.DEVNULL)
            else:
                proxy.set_enabled(True)
            wait_until(lambda: rcli.cmd("PING") == "PONG", 15)

            # 恢复后再建一条降级会话，同时检查原本的 sess-g-fb，61 秒后均应能回主 301
            n_g_post = next_nonce("g_post")
            upstream.set_request_rule(n_g_post, 301, "queue_full_429")
            r_g_post = send_stream_request(cluster, upstream, factory, "responses", "sess-g-post-fb", n_g_post, "0.5MB", 225)
            t_g_post = time.monotonic()
            r_g_post_in60 = send_stream_request(cluster, upstream, factory, "responses", "sess-g-post-fb", next_nonce("g_post_in60"), "0.5MB", 225)

            wait_s = max(0.0, (t_g_post + 62.0) - time.monotonic())
            print(f"[{tag}] 场景 G Redis 已恢复（停机期间 {len(down_results)} 条请求，最慢 {max(r['total_ms'] for r in down_results):.1f}ms），等待 61s 回主（{wait_s:.1f}s）...", flush=True)
            time.sleep(wait_s)
            r_g_pre_after = send_stream_request(cluster, upstream, factory, "responses", "sess-g-fb", next_nonce("g_pre_after"), "0.5MB", 225)
            r_g_post_after = send_stream_request(cluster, upstream, factory, "responses", "sess-g-post-fb", next_nonce("g_post_after"), "0.5MB", 225)

            down_failures = sum(1 for r in down_results if r["status"] != 200 or not r["integrity_ok"])
            slowest_ms = round(max((r["total_ms"] for r in down_results), default=0.0), 2)
            g_ok = (
                len(down_results) >= 3
                and down_failures == 0
                and slowest_ms < 8000.0
                and r_g_post["calls"] == [301, 302]
                and r_g_post_in60["calls"] == [302]
                and r_g_pre_after["calls"] == [301]
                and r_g_post_after["calls"] == [301]
            )
            results["G"] = {
                "passed": g_ok if assert_mode else None,
                "expected": "Redis 停 5 秒期间请求 0 失败、不卡住，恢复后降级粘性生效且 61 秒后回主 301",
                "actual": {
                    "stop_method": stop_method,
                    "requests_during_outage": len(down_results),
                    "failures_during_outage": down_failures,
                    "slowest_request_ms": slowest_ms,
                    "median_request_ms": percentile([r["total_ms"] for r in down_results], 50),
                    "post_recover_fallback_in60_calls": r_g_post_in60["calls"],
                    "pre_outage_session_after61_calls": r_g_pre_after["calls"],
                    "post_recover_session_after61_calls": r_g_post_after["calls"],
                },
            }
            print(f"[{tag}] 场景 G 完成: ok={g_ok}, down_reqs={len(down_results)}, slowest={slowest_ms}ms", flush=True)

        # ------------------------------------------------------------------
        # 场景 H：40 并发混合 A/B/C/断流（Responses）持续 90 秒（不含 Claude）
        # ------------------------------------------------------------------
        if "H" in scenarios:
            print(f"[{tag}] 运行场景 H: 40 并发混合 A/B/C/half_drop 持续 90 秒（真实大小请求 + 内存峰值监控）...", flush=True)
            upstream.reset_modes()
            rcli.cmd("FLUSHDB")
            logs_before = len(cluster.query_logs(2, RESPONSES_MODEL))
            stop_at = time.monotonic() + 90.0
            mem_samples = []
            mem_stop = threading.Event()

            def monitor_rss():
                while not mem_stop.is_set():
                    mem_samples.append(cluster.rss_mb())
                    mem_stop.wait(0.5)

            mon_thread = threading.Thread(target=monitor_rss, daemon=True)
            mon_thread.start()

            # 40 个并发工作线程：28 个正常长对话（A），6 个偶遇排队超限（B），3 个偶遇单次 500/RST（C），3 个偶遇单次断流（E）
            # Claude 因已知报错不结算旧问题不放进 H；C 与 half_drop 共用节流闸门，保证主渠道持续成功抵消计数而不整渠道冷却。
            h_results = []
            h_lock = threading.Lock()
            size_choices = ["0.5MB"] * 50 + ["1.6MB"] * 35 + ["2.1MB"] * 10 + ["3.0MB"] * 5
            out_choices = [225] * 60 + [1300] * 30 + [5800] * 10
            transient_fault_gate = threading.Lock()
            last_transient_ts = [0.0]

            def worker_h(wid: int):
                rng = random.Random(20261221 + wid)
                kind = "A" if wid < 28 else ("B" if wid < 34 else ("C" if wid < 37 else "E"))
                sess_epoch = 0
                sess = f"sess-h-{wid:02d}"
                turn = 0
                fallback_turns_after_drop = 0
                last_calls = []
                while time.monotonic() < stop_at:
                    turn += 1
                    if kind == "E" and fallback_turns_after_drop >= 2:
                        sess_epoch += 1
                        sess = f"sess-h-{wid:02d}-{sess_epoch}"
                        fallback_turns_after_drop = 0
                        last_calls = []
                    nonce = next_nonce(f"h{wid:02d}_{turn}")
                    size_tier = rng.choice(size_choices)
                    out_c = rng.choice(out_choices)
                    injected = None
                    if kind == "B" and turn % 4 == 2:
                        injected = "queue_full_429" if turn % 8 == 2 else "heartbeat_concurrency_limit"
                        upstream.set_request_rule(nonce, 301, injected)
                    elif kind == "C" and turn % 5 == 3:
                        with transient_fault_gate:
                            now = time.monotonic()
                            if now - last_transient_ts[0] >= 3.5:
                                last_transient_ts[0] = now
                                injected = "http_500" if turn % 10 == 3 else "rst"
                                upstream.set_request_rule(nonce, 301, injected)
                    elif kind == "E" and last_calls == [301]:
                        with transient_fault_gate:
                            now = time.monotonic()
                            if now - last_transient_ts[0] >= 3.5:
                                last_transient_ts[0] = now
                                injected = "half_drop_error"
                                upstream.set_request_rule(nonce, 301, injected)
                    expect_ok = injected != "half_drop_error"
                    r = send_stream_request(cluster, upstream, factory, "responses", sess, nonce, size_tier, out_c, expect_complete=expect_ok)
                    r["worker_kind"] = kind
                    r["injected_fault"] = injected
                    last_calls = r["calls"]
                    if kind == "E" and injected is None and last_calls == [302]:
                        fallback_turns_after_drop += 1
                    with h_lock:
                        h_results.append(r)

            with concurrent.futures.ThreadPoolExecutor(max_workers=40) as pool:
                futs = [pool.submit(worker_h, i) for i in range(40)]
                for f in futs:
                    f.result()

            mem_stop.set()
            mon_thread.join(timeout=3)
            # 等待后台日志落库完成
            new_logs = wait_logs_delta(logs_before, len(h_results), RESPONSES_MODEL, timeout_s=20.0)
            time.sleep(1.0)
            new_logs = cluster.query_logs(2, RESPONSES_MODEL)[logs_before:]

            # 断流对话单独统计，不算用户失败；但逐条按 request_id 核对每次断流恰好结算一次。
            half_drop_reqs = [r for r in h_results if r["injected_fault"] == "half_drop_error"]
            non_drop_reqs = [r for r in h_results if r["injected_fault"] != "half_drop_error"]
            user_failures = sum(1 for r in non_drop_reqs if r["status"] != 200 or not r["integrity_ok"])

            logs_by_req_id = {}
            for row in new_logs:
                rid = row[7] if len(row) > 7 else ""
                if rid:
                    logs_by_req_id.setdefault(rid, []).append(row)

            half_drop_retried = sum(1 for r in half_drop_reqs if r["calls"] != [301])
            half_drop_no_partial = sum(1 for r in half_drop_reqs if r["text_chunks_received"] <= 0)
            half_drop_billed_once = 0
            half_drop_billing_mismatches = 0
            for r in half_drop_reqs:
                matched = logs_by_req_id.get(r.get("request_id", ""), [])
                if len(matched) == 1 and matched[0][1] == 301 and matched[0][3] > 0:
                    half_drop_billed_once += 1
                else:
                    half_drop_billing_mismatches += 1

            # A 类正常长对话从未注入故障：被换出主渠道 301 的次数即「其他对话被换走次数」
            a_reqs = [r for r in h_results if r["worker_kind"] == "A"]
            other_displaced = sum(1 for r in a_reqs if r["calls"] != [301])
            injected_cnt = sum(1 for r in h_results if r["injected_fault"] is not None)
            expected_billed_total = (len(non_drop_reqs) - user_failures) + len(half_drop_reqs)
            dup_billing = max(0, len(new_logs) - expected_billed_total)
            missing_billing = max(0, expected_billed_total - len(new_logs))
            peak_gw1 = max((m["gw1"] for m in mem_samples), default=0.0)
            peak_gw2 = max((m["gw2"] for m in mem_samples), default=0.0)
            peak_total = max((m["total"] for m in mem_samples), default=0.0)

            h_ok = (
                len(h_results) > 0
                and len(half_drop_reqs) > 0
                and user_failures == 0
                and half_drop_retried == 0
                and half_drop_no_partial == 0
                and half_drop_billing_mismatches == 0
                and dup_billing == 0
                and missing_billing == 0
                and other_displaced == 0
                and cluster.disabled_count() == 0
            )
            results["H"] = {
                "passed": h_ok if assert_mode else None,
                "expected": "40 并发混合 A/B/C/half_drop 持续 90s（不含 Claude）：正常对话被换走 0 次、用户侧失败 0、每次断流不重发且恰好结算 1 次、重复/漏结算 0、无禁用",
                "actual": {
                    "total_requests": len(h_results),
                    "normal_A_requests": len(a_reqs),
                    "injected_faults": injected_cnt,
                    "half_drop_requests": len(half_drop_reqs),
                    "half_drop_billed_once": half_drop_billed_once,
                    "half_drop_billing_mismatches": half_drop_billing_mismatches,
                    "half_drop_retried": half_drop_retried,
                    "user_failures": user_failures,
                    "other_conv_displaced": other_displaced,
                    "consume_logs": len(new_logs),
                    "duplicate_billing": dup_billing,
                    "missing_billing": missing_billing,
                    "ttft_p50_ms": percentile([r["ttft_ms"] for r in non_drop_reqs], 50),
                    "ttft_p95_ms": percentile([r["ttft_ms"] for r in non_drop_reqs], 95),
                    "total_p50_ms": percentile([r["total_ms"] for r in non_drop_reqs], 50),
                    "total_p95_ms": percentile([r["total_ms"] for r in non_drop_reqs], 95),
                    "gateway_peak_rss_mb": {"gw1": peak_gw1, "gw2": peak_gw2, "total": peak_total},
                    "disabled_count": cluster.disabled_count(),
                },
            }
            print(
                f"[{tag}] 场景 H 完成: reqs={len(h_results)}, half_drop={len(half_drop_reqs)} "
                f"(billed_once={half_drop_billed_once}, mismatch={half_drop_billing_mismatches}), "
                f"fail={user_failures}, displaced={other_displaced}, peak_rss={peak_total}MB",
                flush=True,
            )

        # ------------------------------------------------------------------
        # 场景 I：断流与冷却新规则专项 8 子项（I1 与 I6 合并同一次 60 秒等待）
        # ① 三接口反复断流（间隔 >3s、期间无成功）-> 整渠道冷却、别对话走备、约 60s 恢复
        # ② 断流与成功交错多次 -> 不冷却、别对话不被换走
        # ③ 客户端读到一半主动断开 3 次（间隔 >3s）-> 不冷却、同一对话下一轮仍走主渠道
        # ④ 流内真限流（写出一半后报 rate_limit_exceeded）-> 一次即冷却
        # ⑤ 同一对话连断两次、备用在真 429 冷却中 -> 下一轮仍放开避让用主渠道成功
        # ⑥ 同一对话连断两次（中间另一对话成功一次抵消计数）-> 第二次后走备用、约 60s 后回主（与 I1 合并等待）
        # ⑦ 第一次断后把 Redis 断流记录时刻改成 601 秒前再断 -> 仍留主渠道
        # ⑧ 同一对话并行两条先后断 -> 算同一次首断，下一轮仍走主渠道
        # ------------------------------------------------------------------
        if "I" in scenarios:
            print(f"[{tag}] 运行场景 I: 断流新规则专项 8 子项（I2/I3/I4/I5/I7/I8 + I6/I1 合并 60s 等待）...", flush=True)
            i_proto_specs = [
                ("responses", RESPONSES_MODEL, 301, [302, 303], "half_drop_error"),
                ("chat", CHAT_MODEL, 311, [312], "half_drop_eof"),
                ("claude", CLAUDE_MODEL, 321, [322], "half_drop_error"),
            ]
            i_data = {}

            # --- I2：断流与成功交错多次 -> 不冷却、别的对话不被换走 ---
            upstream.reset_modes()
            rcli.cmd("FLUSHDB")
            i2_init_ok = True
            for proto, _, pri, _, _ in i_proto_specs:
                r_init = send_stream_request(cluster, upstream, factory, proto, f"sess-i2-{proto}-other", next_nonce(f"i2_init_{proto}"), "0.5MB", 225)
                if r_init["status"] != 200 or not r_init["integrity_ok"]:
                    i2_init_ok = False
            i2_rounds = {p: [] for p, *_ in i_proto_specs}
            for rnd in range(4):
                for proto, _, pri, _, drop_mode in i_proto_specs:
                    n_d = next_nonce(f"i2_drop_{proto}_{rnd}")
                    upstream.set_request_rule(n_d, pri, drop_mode)
                    r_d = send_stream_request(cluster, upstream, factory, proto, f"sess-i2-{proto}-d{rnd}", n_d, "0.5MB", 225, expect_complete=False)
                    r_o = send_stream_request(cluster, upstream, factory, proto, f"sess-i2-{proto}-other", next_nonce(f"i2_ok_{proto}_{rnd}"), "0.5MB", 225)
                    i2_rounds[proto].append({
                        "round": rnd,
                        "drop_calls": r_d["calls"],
                        "drop_partial": r_d["text_chunks_received"] > 0,
                        "other_calls": r_o["calls"],
                        "other_ok": r_o["status"] == 200 and r_o["integrity_ok"],
                    })
                if rnd < 3:
                    time.sleep(3.3)
            i2_other_displaced = sum(
                1
                for proto, _, pri, _, _ in i_proto_specs
                for item in i2_rounds[proto]
                if item["other_calls"] != [pri]
            )
            i2_ok = (
                i2_init_ok
                and i2_other_displaced == 0
                and all(
                    item["drop_calls"] == [pri] and item["drop_partial"] and item["other_ok"]
                    for proto, _, pri, _, _ in i_proto_specs
                    for item in i2_rounds[proto]
                )
                and cluster.disabled_count() == 0
            )
            i_data["I2_interleaved_drop_and_success"] = {
                "passed": i2_ok if assert_mode else None,
                "other_conv_displaced": i2_other_displaced,
                "rounds": i2_rounds,
            }
            print(f"[{tag}]   I2 完成: ok={i_data['I2_interleaved_drop_and_success']['passed']}, displaced={i2_other_displaced}", flush=True)

            # --- I3：客户端读到一半主动断开 3 次（间隔 >3s）-> 不冷却、同一对话下一轮仍走主渠道 ---
            upstream.reset_modes()
            rcli.cmd("FLUSHDB")
            i3_init_ok = {}
            for proto, _, pri, _, _ in i_proto_specs:
                r1 = send_stream_request(cluster, upstream, factory, proto, f"sess-i3-{proto}-same", next_nonce(f"i3_init_{proto}"), "0.5MB", 225)
                r2 = send_stream_request(cluster, upstream, factory, proto, f"sess-i3-{proto}-other", next_nonce(f"i3_oinit_{proto}"), "0.5MB", 225)
                i3_init_ok[proto] = r1["status"] == 200 and r1["integrity_ok"] and r2["status"] == 200 and r2["integrity_ok"]
            i3_aborts = {p: [] for p, *_ in i_proto_specs}
            for rnd in range(3):
                for proto, _, pri, _, _ in i_proto_specs:
                    n_ab = next_nonce(f"i3_abort_{proto}_{rnd}")
                    upstream.set_request_rule(n_ab, pri, "slow_stream_for_client_abort")
                    r_ab = send_stream_request(
                        cluster, upstream, factory, proto, f"sess-i3-{proto}-same", n_ab,
                        "0.5MB", 225, expect_complete=False, abort_after_text_chunks=5,
                    )
                    i3_aborts[proto].append({
                        "round": rnd,
                        "calls": r_ab["calls"],
                        "text_chunks_received": r_ab["text_chunks_received"],
                        "aborted_by_client": r_ab["aborted_by_client"],
                    })
                time.sleep(3.3 if rnd < 2 else 0.8)
            i3_after = {}
            for proto, _, pri, _, _ in i_proto_specs:
                r_same = send_stream_request(cluster, upstream, factory, proto, f"sess-i3-{proto}-same", next_nonce(f"i3_same_{proto}"), "0.5MB", 225)
                r_other = send_stream_request(cluster, upstream, factory, proto, f"sess-i3-{proto}-other", next_nonce(f"i3_other_{proto}"), "0.5MB", 225)
                i3_after[proto] = {
                    "aborts": i3_aborts[proto],
                    "next_same_calls": r_same["calls"],
                    "next_same_ok": r_same["status"] == 200 and r_same["integrity_ok"],
                    "next_other_calls": r_other["calls"],
                    "next_other_ok": r_other["status"] == 200 and r_other["integrity_ok"],
                    "passed": (
                        i3_init_ok[proto]
                        and all(a["calls"] == [pri] and a["aborted_by_client"] and a["text_chunks_received"] >= 5 for a in i3_aborts[proto])
                        and r_same["calls"] == [pri] and r_same["status"] == 200 and r_same["integrity_ok"]
                        and r_other["calls"] == [pri] and r_other["status"] == 200 and r_other["integrity_ok"]
                    ) if assert_mode else None,
                }
            i3_ok = all(i3_after[p]["passed"] is True for p, *_ in i_proto_specs) and cluster.disabled_count() == 0
            i_data["I3_client_midstream_abort"] = {
                "passed": i3_ok if assert_mode else None,
                "protocols": i3_after,
            }
            print(f"[{tag}]   I3 完成: ok={i_data['I3_client_midstream_abort']['passed']}", flush=True)

            # --- I4：流内真限流（写出一半后报 rate_limit_exceeded）-> 一次即冷却 ---
            upstream.reset_modes()
            rcli.cmd("FLUSHDB")
            i4_protos = {}
            for proto, _, pri, baks, _ in i_proto_specs:
                bak = baks[0]
                r_init = send_stream_request(cluster, upstream, factory, proto, f"sess-i4-{proto}-other", next_nonce(f"i4_init_{proto}"), "0.5MB", 225)
                n_rl = next_nonce(f"i4_rl_{proto}")
                upstream.set_request_rule(n_rl, pri, "half_drop_rate_limit")
                r_rl = send_stream_request(cluster, upstream, factory, proto, f"sess-i4-{proto}-rl", n_rl, "0.5MB", 225, expect_complete=False)
                r_other = send_stream_request(cluster, upstream, factory, proto, f"sess-i4-{proto}-other", next_nonce(f"i4_other_{proto}"), "0.5MB", 225)
                i4_protos[proto] = {
                    "drop_calls": r_rl["calls"],
                    "drop_text_chunks_received": r_rl["text_chunks_received"],
                    "next_other_calls": r_other["calls"],
                    "next_other_ok": r_other["status"] == 200 and r_other["integrity_ok"],
                    "passed": (
                        r_init["status"] == 200 and r_init["integrity_ok"]
                        and r_rl["calls"] == [pri]
                        and r_rl["text_chunks_received"] > 0
                        and r_other["calls"] == [bak]
                        and r_other["status"] == 200 and r_other["integrity_ok"]
                    ) if assert_mode else None,
                }
            i4_ok = all(i4_protos[p]["passed"] is True for p, *_ in i_proto_specs)
            i_data["I4_midstream_true_rate_limit"] = {
                "passed": i4_ok if assert_mode else None,
                "protocols": i4_protos,
            }
            print(f"[{tag}]   I4 完成: ok={i_data['I4_midstream_true_rate_limit']['passed']}", flush=True)

            # --- I5：同一对话连断两次、备用渠道在真 429 冷却中 -> 下一轮仍放开避让用主渠道成功 ---
            upstream.reset_modes()
            rcli.cmd("FLUSHDB")
            i5_protos = {}
            for proto, _, pri, baks, drop_mode in i_proto_specs:
                r_init = send_stream_request(cluster, upstream, factory, proto, f"sess-i5-{proto}-same", next_nonce(f"i5_init_{proto}"), "0.5MB", 225)
                # 让全部备用渠道返回真 429 进入冷却（主渠道仅返 queue_full_429 不冷却、不计次）
                for b in baks:
                    upstream.set_channel_mode(b, "true_429")
                n_cool_b = next_nonce(f"i5_coolbak_{proto}")
                upstream.set_request_rule(n_cool_b, pri, "queue_full_429")
                r_cool_b = send_stream_request(cluster, upstream, factory, proto, f"sess-i5-{proto}-coolbak", n_cool_b, "0.5MB", 225, expect_complete=False)
                # 同一对话在主渠道连断两次（中间另一对话成功一次抵消全局失败计数），第二次写入避让标记
                n_drop1 = next_nonce(f"i5_drop1_{proto}")
                upstream.set_request_rule(n_drop1, pri, drop_mode)
                r_drop1 = send_stream_request(cluster, upstream, factory, proto, f"sess-i5-{proto}-same", n_drop1, "0.5MB", 225, expect_complete=False)
                r_mid_ok = send_stream_request(cluster, upstream, factory, proto, f"sess-i5-{proto}-other", next_nonce(f"i5_midok_{proto}"), "0.5MB", 225)
                n_drop2 = next_nonce(f"i5_drop2_{proto}")
                upstream.set_request_rule(n_drop2, pri, drop_mode)
                r_drop2 = send_stream_request(cluster, upstream, factory, proto, f"sess-i5-{proto}-same", n_drop2, "0.5MB", 225, expect_complete=False)
                # 备用仍在真 429 冷却中，同一对话下一轮应放开避让回落主渠道并成功
                r_next = send_stream_request(cluster, upstream, factory, proto, f"sess-i5-{proto}-same", next_nonce(f"i5_next_{proto}"), "0.5MB", 225)
                for b in baks:
                    upstream.set_channel_mode(b, None)
                i5_protos[proto] = {
                    "cool_backups_calls": r_cool_b["calls"],
                    "drop1_calls": r_drop1["calls"],
                    "drop1_text_chunks_received": r_drop1["text_chunks_received"],
                    "mid_other_calls": r_mid_ok["calls"],
                    "drop2_calls": r_drop2["calls"],
                    "drop2_text_chunks_received": r_drop2["text_chunks_received"],
                    "next_same_calls": r_next["calls"],
                    "next_same_status": r_next["status"],
                    "next_same_integrity_ok": r_next["integrity_ok"],
                    "passed": (
                        r_init["status"] == 200 and r_init["integrity_ok"]
                        and all(b in r_cool_b["calls"] for b in baks)
                        and r_drop1["calls"] == [pri]
                        and r_drop1["text_chunks_received"] > 0
                        and r_mid_ok["calls"] == [pri] and r_mid_ok["status"] == 200 and r_mid_ok["integrity_ok"]
                        and r_drop2["calls"] == [pri]
                        and r_drop2["text_chunks_received"] > 0
                        and r_next["calls"] == [pri]
                        and r_next["status"] == 200
                        and r_next["integrity_ok"]
                    ) if assert_mode else None,
                }
            i5_ok = all(i5_protos[p]["passed"] is True for p, *_ in i_proto_specs)
            i_data["I5_backup_cooling_primary_fallback"] = {
                "passed": i5_ok if assert_mode else None,
                "protocols": i5_protos,
            }
            print(f"[{tag}]   I5 完成: ok={i_data['I5_backup_cooling_primary_fallback']['passed']}", flush=True)

            # --- I7：第一次断后把 Redis 里该断流记录的时刻改成 601 秒前，再断，仍留主渠道 ---
            upstream.reset_modes()
            rcli.cmd("FLUSHDB")
            i7_protos = {}
            for proto, _, pri, _, drop_mode in i_proto_specs:
                sess = f"sess-i7-{proto}-same"
                r_init = send_stream_request(cluster, upstream, factory, proto, sess, next_nonce(f"i7_init_{proto}"), "0.5MB", 225)
                n_d1 = next_nonce(f"i7_d1_{proto}")
                upstream.set_request_rule(n_d1, pri, drop_mode)
                r_d1 = send_stream_request(cluster, upstream, factory, proto, sess, n_d1, "0.5MB", 225, expect_complete=False)
                r_mid = send_stream_request(cluster, upstream, factory, proto, f"sess-i7-{proto}-other", next_nonce(f"i7_mid_{proto}"), "0.5MB", 225)

                sb_keys = rcli.cmd("KEYS", f"new-api:channel_stream_break:v1:*{sess}:{pri}") or []
                rewritten_keys = []
                backdated_ms = str(int(time.time() * 1000) - 601_000)
                for k in sb_keys:
                    # 记录格式「毫秒:编号:结果」，只改时间
                    rcli.cmd("SET", k, ":".join([backdated_ms, *rcli.cmd("GET", k).split(":")[1:]]), "PX", "600000")
                    rewritten_keys.append(k)

                n_d2 = next_nonce(f"i7_d2_{proto}")
                upstream.set_request_rule(n_d2, pri, drop_mode)
                r_d2 = send_stream_request(cluster, upstream, factory, proto, sess, n_d2, "0.5MB", 225, expect_complete=False)
                r_next = send_stream_request(cluster, upstream, factory, proto, sess, next_nonce(f"i7_next_{proto}"), "0.5MB", 225)
                i7_protos[proto] = {
                    "drop1_calls": r_d1["calls"],
                    "rewritten_redis_keys": rewritten_keys,
                    "drop2_calls": r_d2["calls"],
                    "next_same_calls": r_next["calls"],
                    "next_same_status": r_next["status"],
                    "next_same_integrity_ok": r_next["integrity_ok"],
                    "passed": (
                        r_init["status"] == 200 and r_init["integrity_ok"]
                        and r_d1["calls"] == [pri] and r_d1["text_chunks_received"] > 0
                        and r_mid["calls"] == [pri] and r_mid["status"] == 200 and r_mid["integrity_ok"]
                        and len(rewritten_keys) == 1
                        and r_d2["calls"] == [pri] and r_d2["text_chunks_received"] > 0
                        and r_next["calls"] == [pri] and r_next["status"] == 200 and r_next["integrity_ok"]
                    ) if assert_mode else None,
                }
            i7_ok = all(i7_protos[p]["passed"] is True for p, *_ in i_proto_specs) and cluster.disabled_count() == 0
            i_data["I7_window_expired_stays_primary"] = {
                "passed": i7_ok if assert_mode else None,
                "protocols": i7_protos,
            }
            print(f"[{tag}]   I7 完成: ok={i_data['I7_window_expired_stays_primary']['passed']}", flush=True)

            # --- I8：同一对话并行两条先后断，算同一次首断，下一轮仍走主渠道 ---
            upstream.reset_modes()
            rcli.cmd("FLUSHDB")
            i8_protos = {}
            for proto, _, pri, _, drop_mode in i_proto_specs:
                sess = f"sess-i8-{proto}-par"
                r_init = send_stream_request(cluster, upstream, factory, proto, sess, next_nonce(f"i8_init_{proto}"), "0.5MB", 225)
                n_p1 = next_nonce(f"i8_p1_{proto}")
                n_p2 = next_nonce(f"i8_p2_{proto}")
                barrier = threading.Barrier(2, timeout=15.0)
                seq_lock = threading.Lock()
                seq_num = [0]

                def par_mode_fn(_cid, _meta, _bar=barrier, _sl=seq_lock, _sn=seq_num, _dm=drop_mode):
                    _bar.wait()
                    with _sl:
                        _sn[0] += 1
                        my_idx = _sn[0]
                    if my_idx == 2:
                        time.sleep(0.8)
                    return _dm

                upstream.set_channel_mode(pri, par_mode_fn)
                with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                    f1 = pool.submit(send_stream_request, cluster, upstream, factory, proto, sess, n_p1, "0.5MB", 225, cluster.ports[0], 45.0, False)
                    f2 = pool.submit(send_stream_request, cluster, upstream, factory, proto, sess, n_p2, "0.5MB", 225, cluster.ports[1], 45.0, False)
                    r_p1, r_p2 = f1.result(), f2.result()
                upstream.set_channel_mode(pri, None)

                r_next = send_stream_request(cluster, upstream, factory, proto, sess, next_nonce(f"i8_next_{proto}"), "0.5MB", 225)
                i8_protos[proto] = {
                    "par1_calls": r_p1["calls"],
                    "par1_partial": r_p1["text_chunks_received"] > 0,
                    "par2_calls": r_p2["calls"],
                    "par2_partial": r_p2["text_chunks_received"] > 0,
                    "next_same_calls": r_next["calls"],
                    "next_same_status": r_next["status"],
                    "next_same_integrity_ok": r_next["integrity_ok"],
                    "passed": (
                        r_init["status"] == 200 and r_init["integrity_ok"]
                        and r_p1["calls"] == [pri] and r_p1["text_chunks_received"] > 0
                        and r_p2["calls"] == [pri] and r_p2["text_chunks_received"] > 0
                        and r_next["calls"] == [pri] and r_next["status"] == 200 and r_next["integrity_ok"]
                    ) if assert_mode else None,
                }
            i8_ok = all(i8_protos[p]["passed"] is True for p, *_ in i_proto_specs) and cluster.disabled_count() == 0
            i_data["I8_parallel_drops_stay_primary"] = {
                "passed": i8_ok if assert_mode else None,
                "protocols": i8_protos,
            }
            print(f"[{tag}]   I8 完成: ok={i_data['I8_parallel_drops_stay_primary']['passed']}", flush=True)

            # --- I6：连断两次（中间另一对话成功一次）；第二次后走备用，约 60 秒后回主（与 I1 合并同一次 60s 等待） ---
            upstream.reset_modes()
            rcli.cmd("FLUSHDB")
            i6_stage = {}
            t_i6_last_fallback = None
            for proto, _, pri, baks, drop_mode in i_proto_specs:
                bak = baks[0]
                sess_same = f"sess-i6-{proto}-same"
                sess_other = f"sess-i6-{proto}-other"
                r_init1 = send_stream_request(cluster, upstream, factory, proto, sess_same, next_nonce(f"i6_init1_{proto}"), "0.5MB", 225)
                r_init2 = send_stream_request(cluster, upstream, factory, proto, sess_other, next_nonce(f"i6_init2_{proto}"), "0.5MB", 225)

                # 第一次断流 -> 另一对话在主渠道成功一次抵消全局失败计数 -> 第二次断流写避让
                n_d1 = next_nonce(f"i6_d1_{proto}")
                upstream.set_request_rule(n_d1, pri, drop_mode)
                r_d1 = send_stream_request(cluster, upstream, factory, proto, sess_same, n_d1, "0.5MB", 225, expect_complete=False, close_on_error_event=True)
                r_mid_ok = send_stream_request(cluster, upstream, factory, proto, sess_other, next_nonce(f"i6_midok_{proto}"), "0.5MB", 225)
                n_d2 = next_nonce(f"i6_d2_{proto}")
                upstream.set_request_rule(n_d2, pri, drop_mode)
                r_d2 = send_stream_request(cluster, upstream, factory, proto, sess_same, n_d2, "0.5MB", 225, expect_complete=False, close_on_error_event=True)

                # 第二次断流后：同一对话下一轮走备用（写 60s 降级绑定）；另一对话仍走主渠道（同时抵消观测计数，不影响紧接着的 I1）
                r_next_same = send_stream_request(cluster, upstream, factory, proto, sess_same, next_nonce(f"i6_next_{proto}"), "0.5MB", 225)
                t_i6_last_fallback = time.monotonic()
                r_next_other = send_stream_request(cluster, upstream, factory, proto, sess_other, next_nonce(f"i6_onext_{proto}"), "0.5MB", 225)
                i6_stage[proto] = {
                    "init_ok": (
                        r_init1["status"] == 200 and r_init1["integrity_ok"]
                        and r_init2["status"] == 200 and r_init2["integrity_ok"]
                    ),
                    "drop1_calls": r_d1["calls"],
                    "drop1_partial": r_d1["text_chunks_received"] > 0,
                    "mid_other_calls": r_mid_ok["calls"],
                    "mid_other_ok": r_mid_ok["status"] == 200 and r_mid_ok["integrity_ok"],
                    "drop2_calls": r_d2["calls"],
                    "drop2_partial": r_d2["text_chunks_received"] > 0,
                    "next_same_calls": r_next_same["calls"],
                    "next_same_ok": r_next_same["status"] == 200 and r_next_same["integrity_ok"],
                    "next_other_calls": r_next_other["calls"],
                    "next_other_ok": r_next_other["status"] == 200 and r_next_other["integrity_ok"],
                    "primary": pri,
                    "backup": bak,
                }

            # --- I1：每种接口反复断流（间隔 >3s、期间无成功）-> 整渠道冷却、别的对话走备用、与 I6 合并同一次约 60s 恢复 ---
            # 注意：不 FLUSHDB，保留 I6 的 60 秒降级绑定在同一轮等待中一起验证回主；上面 I6 的 r_next_other 已把主渠道观测计数归零。
            upstream.reset_modes()
            i1_init_ok = {}
            for proto, _, pri, _, _ in i_proto_specs:
                r_init = send_stream_request(cluster, upstream, factory, proto, f"sess-i1-{proto}-other", next_nonce(f"i1_init_{proto}"), "0.5MB", 225)
                i1_init_ok[proto] = r_init["status"] == 200 and r_init["integrity_ok"]
            i1_d1 = {}
            for proto, _, pri, _, drop_mode in i_proto_specs:
                n_d1 = next_nonce(f"i1_d1_{proto}")
                upstream.set_request_rule(n_d1, pri, drop_mode)
                i1_d1[proto] = send_stream_request(cluster, upstream, factory, proto, f"sess-i1-{proto}-d1", n_d1, "0.5MB", 225, expect_complete=False)
            # 合并等待 >3 秒（期间对三条主渠道均无任何成功请求）
            time.sleep(3.3)
            i1_d2 = {}
            i1_t_cooled = {}
            for proto, _, pri, _, drop_mode in i_proto_specs:
                n_d2 = next_nonce(f"i1_d2_{proto}")
                upstream.set_request_rule(n_d2, pri, drop_mode)
                i1_d2[proto] = send_stream_request(cluster, upstream, factory, proto, f"sess-i1-{proto}-d2", n_d2, "0.5MB", 225, expect_complete=False)
                i1_t_cooled[proto] = time.monotonic()
            i1_during = {}
            t_last_other = None
            for proto, _, pri, baks, _ in i_proto_specs:
                r_o = send_stream_request(cluster, upstream, factory, proto, f"sess-i1-{proto}-other", next_nonce(f"i1_other_{proto}"), "0.5MB", 225)
                r_n = send_stream_request(cluster, upstream, factory, proto, f"sess-i1-{proto}-new", next_nonce(f"i1_new_{proto}"), "0.5MB", 225)
                t_last_other = time.monotonic()
                i1_during[proto] = (r_o, r_n)

            # 三种协议的 I1 冷却恢复与 I6 降级回主合并在同一次 60 秒等待里
            if assert_mode and (t_last_other is not None or t_i6_last_fallback is not None):
                target_t = max(
                    (t_last_other + 61.5) if t_last_other is not None else 0.0,
                    (t_i6_last_fallback + 62.0) if t_i6_last_fallback is not None else 0.0,
                )
                wait_s = max(0.0, target_t - time.monotonic())
                print(f"[{tag}]   I1+I6 合并等待约 60s 恢复与回主（{wait_s:.1f}s）...", flush=True)
                time.sleep(wait_s)

            i1_protos = {}
            for proto, _, pri, baks, _ in i_proto_specs:
                bak = baks[0]
                r_o, r_n = i1_during[proto]
                if assert_mode:
                    r_probe = send_stream_request(cluster, upstream, factory, proto, f"sess-i1-{proto}-probe", next_nonce(f"i1_probe_{proto}"), "0.5MB", 225)
                    sec_rec = round(time.monotonic() - i1_t_cooled[proto], 2)
                    r_o_after = send_stream_request(cluster, upstream, factory, proto, f"sess-i1-{proto}-other", next_nonce(f"i1_oafter_{proto}"), "0.5MB", 225)
                    rec_calls = [r_probe["calls"], r_o_after["calls"]]
                    rec_statuses = [r_probe["status"], r_o_after["status"]]
                    rec_errors = [r_probe["raw_err"], r_o_after["raw_err"]]
                    recovered = (
                        r_probe["calls"] == [pri] and r_probe["status"] == 200 and r_probe["integrity_ok"]
                        and r_o_after["calls"] == [pri] and r_o_after["status"] == 200 and r_o_after["integrity_ok"]
                        and 58.0 <= sec_rec <= 75.0
                    )
                else:
                    sec_rec = None
                    rec_calls = None
                    rec_statuses = None
                    rec_errors = None
                    recovered = None
                i1_protos[proto] = {
                    "drop1_calls": i1_d1[proto]["calls"],
                    "drop1_partial": i1_d1[proto]["text_chunks_received"] > 0,
                    "drop2_calls": i1_d2[proto]["calls"],
                    "drop2_partial": i1_d2[proto]["text_chunks_received"] > 0,
                    "during_cool_other_calls": r_o["calls"],
                    "during_cool_new_calls": r_n["calls"],
                    "seconds_to_recover": sec_rec,
                    "after_60s_calls": rec_calls,
                    "after_60s_statuses": rec_statuses,
                    "after_60s_errors": rec_errors,
                    "passed": (
                        i1_init_ok[proto]
                        and i1_d1[proto]["calls"] == [pri] and i1_d1[proto]["text_chunks_received"] > 0
                        and i1_d2[proto]["calls"] == [pri] and i1_d2[proto]["text_chunks_received"] > 0
                        and r_o["calls"] == [bak] and r_o["status"] == 200 and r_o["integrity_ok"]
                        and r_n["calls"] == [bak] and r_n["status"] == 200 and r_n["integrity_ok"]
                        and recovered is True
                    ) if assert_mode else None,
                }
            i1_ok = all(i1_protos[p]["passed"] is True for p, *_ in i_proto_specs) and cluster.disabled_count() == 0
            i_data["I1_repeated_drop_cooldown_and_recovery"] = {
                "passed": i1_ok if assert_mode else None,
                "protocols": i1_protos,
            }
            print(f"[{tag}]   I1 完成: ok={i_data['I1_repeated_drop_cooldown_and_recovery']['passed']}", flush=True)

            # I1 试探恢复主渠道后，核对 I6 的同对话也已到期回主渠道
            i6_protos = {}
            for proto, _, pri, baks, _ in i_proto_specs:
                st = i6_stage[proto]
                bak = baks[0]
                if assert_mode:
                    r_back = send_stream_request(cluster, upstream, factory, proto, f"sess-i6-{proto}-same", next_nonce(f"i6_back_{proto}"), "0.5MB", 225)
                    st["after_60s_calls"] = r_back["calls"]
                    st["after_60s_ok"] = r_back["status"] == 200 and r_back["integrity_ok"]
                    i6_rec = r_back["calls"] == [pri] and r_back["status"] == 200 and r_back["integrity_ok"]
                else:
                    st["after_60s_calls"] = None
                    st["after_60s_ok"] = None
                    i6_rec = None
                st["passed"] = (
                    st["init_ok"]
                    and st["drop1_calls"] == [pri] and st["drop1_partial"]
                    and st["mid_other_calls"] == [pri] and st["mid_other_ok"]
                    and st["drop2_calls"] == [pri] and st["drop2_partial"]
                    and st["next_same_calls"] == [bak] and st["next_same_ok"]
                    and st["next_other_calls"] == [pri] and st["next_other_ok"]
                    and i6_rec is True
                ) if assert_mode else None
                i6_protos[proto] = st
            i6_ok = all(i6_protos[p]["passed"] is True for p, *_ in i_proto_specs) and cluster.disabled_count() == 0
            i_data["I6_repeat_drop_switch_and_return"] = {
                "passed": i6_ok if assert_mode else None,
                "protocols": i6_protos,
            }
            print(f"[{tag}]   I6 完成: ok={i_data['I6_repeat_drop_switch_and_return']['passed']}", flush=True)

            i_ok = i1_ok and i2_ok and i3_ok and i4_ok and i5_ok and i6_ok and i7_ok and i8_ok
            i_data["other_conv_displaced"] = i2_other_displaced
            i_data["i5_primary_fallback_ok"] = all(
                i5_protos[p]["next_same_calls"] == [pri]
                and i5_protos[p]["next_same_status"] == 200
                and i5_protos[p]["next_same_integrity_ok"]
                for p, _, pri, _, _ in i_proto_specs
            )
            i_data["i6_repeat_switch_and_return_ok"] = i6_ok
            i_data["i7_window_expired_stay_ok"] = i7_ok
            i_data["i8_parallel_stay_ok"] = i8_ok
            results["I"] = {
                "passed": i_ok if assert_mode else None,
                "expected": "①三接口反复断流(>3s无成功)整渠道冷却且约60s恢复；②断流与成功交错不冷却；③客户端主动断开3次(>3s)不冷却且同会话仍走主；④流内rate_limit_exceeded一次即冷却；⑤同对话连断两次且备用真429冷却中下一轮仍用主渠道成功；⑥同对话连断两次(中间别对话成功一次)走备用且约60s回主；⑦断流记录改到601s后再断仍留主渠道；⑧同对话并行两条先后断下一轮仍走主渠道",
                "actual": i_data,
            }
            print(
                f"[{tag}] 场景 I 完成: ok={results['I']['passed']} "
                f"(I1={i1_ok}, I2={i2_ok}, I3={i3_ok}, I4={i4_ok}, I5={i5_ok}, I6={i6_ok}, I7={i7_ok}, I8={i8_ok})",
                flush=True,
            )

        sqlite_lock_errors = cluster.check_sqlite_lock_errors()
        with upstream.lock:
            up_mismatches = list(upstream.upstream_hash_mismatches)
            up_hits = upstream.total_upstream_hits

        return {
            "tag": tag,
            "binary": str(binary),
            "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
            "version": cluster.version,
            "multi_instance": {
                "instances": 2,
                "roles": ["master (SKIP_AUTO_MIGRATE=true)", "slave (SKIP_AUTO_MIGRATE=true)"],
                "shared_redis": True,
                "shared_db": "SQLite WAL + busy_timeout=30000 + SQL_MAX_OPEN_CONNS=1",
                "sqlite_lock_errors": sqlite_lock_errors,
            },
            "integrity": {
                "total_upstream_hits": up_hits,
                "upstream_req_sha256_mismatches": len(up_mismatches),
                "upstream_mismatch_samples": up_mismatches[:5],
                "gateway_modified_fields": GATEWAY_MODIFIED_FIELDS,
            },
            "scenarios": results,
            "product_findings": product_findings,
            "known_issues": known_issues,
        }
    finally:
        cluster.stop()
        upstream.close()
        if proxy is not None:
            proxy.close()


def write_summary_md(output_dir: Path, report: dict):
    lines = [
        "# new-api 渠道冷却新规则真实大小验收报告",
        "",
        f"- **新版本二进制**：`{report['new']['binary']}` (`sha256={report['new']['binary_sha256'][:12]}...`)",
        f"- **双实例共享配置**：2 个网关实例（master + slave）共用同一本机临时 Redis (`redis:7-alpine`) 与同一 WAL 模式 SQLite（`busy_timeout=30000`, `SQL_MAX_OPEN_CONNS=1`，锁冲突报错数：`{len(report['new']['multi_instance']['sqlite_lock_errors'])}`）",
        f"- **请求体完整性**：上游共收 `{report['new']['integrity']['total_upstream_hits']}` 次，规范化 SHA-256 不一致 `{report['new']['integrity']['upstream_req_sha256_mismatches']}` 次",
        "",
        "### 网关按设计改写的请求字段（上游 SHA-256 校验前剥离）",
    ]
    for proto, fields in GATEWAY_MODIFIED_FIELDS.items():
        lines.append(f"- **{proto}**: " + "；".join(fields))

    lines += ["", "## 一、新版本各场景结果", "", "| 场景 | 状态 | 预期 | 实际关键结果 |", "|---|---|---|---|"]
    for name in ("A", "B", "C", "D", "E", "F", "G", "H", "I"):
        sc = report["new"]["scenarios"].get(name)
        if not sc:
            continue
        st = "PASS" if sc["passed"] else "FAIL"
        act = json.dumps(sc["actual"], ensure_ascii=False)
        if len(act) > 220:
            act = act[:217] + "..."
        lines.append(f"| {name} | {st} | {sc['expected']} | `{act}` |")

    if report.get("baseline"):
        lines += [
            "",
            "## 二、新旧二进制对照（A / B / C / E / H / I，旧版仅记录不断言）",
            "",
            "| 场景 | 指标 | 旧版 (baseline) | 新版 (new) |",
            "|---|---|---|---|",
        ]
        for name in ("A", "B", "C", "E", "H", "I"):
            old_sc = report["baseline"]["scenarios"].get(name, {}).get("actual", {})
            new_sc = report["new"]["scenarios"].get(name, {}).get("actual", {})
            if not old_sc and not new_sc:
                continue
            lines.append(f"| {name} | 其他对话被换走次数 | {old_sc.get('other_conv_displaced', '-')} | {new_sc.get('other_conv_displaced', '-')} |")
            if name in ("A", "H"):
                lines.append(f"| {name} | TTFT p50 / p95 (ms) | {old_sc.get('ttft_p50_ms', '-')} / {old_sc.get('ttft_p95_ms', '-')} | {new_sc.get('ttft_p50_ms', '-')} / {new_sc.get('ttft_p95_ms', '-')} |")
                lines.append(f"| {name} | 总耗时 p50 / p95 (ms) | {old_sc.get('total_p50_ms', '-')} / {old_sc.get('total_p95_ms', '-')} | {new_sc.get('total_p50_ms', '-')} / {new_sc.get('total_p95_ms', '-')} |")
            if name == "H":
                old_rss = old_sc.get("gateway_peak_rss_mb", {})
                new_rss = new_sc.get("gateway_peak_rss_mb", {})
                lines.append(f"| H | 网关双实例内存峰值 (MB) | {old_rss.get('total', '-')} ({old_rss.get('gw1', '-')}+{old_rss.get('gw2', '-')}) | {new_rss.get('total', '-')} ({new_rss.get('gw1', '-')}+{new_rss.get('gw2', '-')}) |")
                lines.append(f"| H | 总请求数 / 断流数 / 用户失败 / 重复结算 | {old_sc.get('total_requests', '-')} / {old_sc.get('half_drop_requests', '-')} / {old_sc.get('user_failures', '-')} / {old_sc.get('duplicate_billing', '-')} | {new_sc.get('total_requests', '-')} / {new_sc.get('half_drop_requests', '-')} / {new_sc.get('user_failures', '-')} / {new_sc.get('duplicate_billing', '-')} |")
            if name == "E":
                lines.append(f"| E | 单次断流后同对话仍留主渠道 | {old_sc.get('same_conv_stayed_primary', '-')} | {new_sc.get('same_conv_stayed_primary', '-')} |")
            if name == "I":
                lines.append(f"| I | 连断两次且备用冷却中同对话回主成功 (I5) | {old_sc.get('i5_primary_fallback_ok', '-')} | {new_sc.get('i5_primary_fallback_ok', '-')} |")
                lines.append(f"| I | 连断两次切备且约 60s 回主 (I6) / 超 10m 留主 (I7) / 并行断留主 (I8) | {old_sc.get('i6_repeat_switch_and_return_ok', '-')} / {old_sc.get('i7_window_expired_stay_ok', '-')} / {old_sc.get('i8_parallel_stay_ok', '-')} | {new_sc.get('i6_repeat_switch_and_return_ok', '-')} / {new_sc.get('i7_window_expired_stay_ok', '-')} / {new_sc.get('i8_parallel_stay_ok', '-')} |")

    findings = report["new"].get("product_findings") or []
    lines += ["", "## 三、发现的产品代码问题"]
    if not findings:
        lines.append("- 无。")
    else:
        for idx, item in enumerate(findings, 1):
            lines.append(f"{idx}. **[{item['scenario']}]** {item['issue']}")
            lines.append(f"   - 证据：`{json.dumps(item['evidence'], ensure_ascii=False)}`")

    k_issues = report["new"].get("known_issues") or []
    lines += ["", "## 四、已知旧问题诊断（不计入 passed）"]
    if not k_issues:
        lines.append("- 无。")
    else:
        for idx, item in enumerate(k_issues, 1):
            lines.append(f"{idx}. **[{item['scenario']}]** {item['issue']}")
            lines.append(f"   - 证据：`{json.dumps(item['evidence'], ensure_ascii=False)}`")

    (output_dir / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True, help="待验收新版 new-api 二进制路径")
    parser.add_argument("--output", type=Path, required=True, help="验收结果输出目录")
    parser.add_argument("--redis-url", type=str, required=True, help="本机隔离 Redis 连接串，如 redis://127.0.0.1:<port>/0")
    parser.add_argument("--baseline-binary", type=Path, default=None, help="可选旧版对比二进制（仅跑 A/B/C/E/H/I 并记录指标，不断言）")
    parser.add_argument("--redis-container", type=str, default=None, help="可选临时 Redis 容器名，用于场景 G 真实停启 5 秒")
    parser.add_argument("--scenarios", type=str, default="A,B,C,D,E,F,G,H,I", help="逗号分隔的场景列表（支持多进程按场景并行运行，各自使用独立输出目录与 Redis）")
    args = parser.parse_args()

    output_dir = args.output.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    scenarios = [s.strip().upper() for s in args.scenarios.split(",") if s.strip()]

    new_res = run_suite(
        binary=args.binary.resolve(),
        redis_url=args.redis_url,
        output_dir=output_dir,
        tag="new",
        scenarios=scenarios,
        assert_mode=True,
        redis_container=args.redis_container,
    )

    baseline_res = None
    if args.baseline_binary is not None:
        base_scenarios = [s for s in ("A", "B", "C", "E", "H", "I") if s in scenarios]
        baseline_res = run_suite(
            binary=args.baseline_binary.resolve(),
            redis_url=args.redis_url,
            output_dir=output_dir,
            tag="baseline",
            scenarios=base_scenarios,
            assert_mode=False,
            redis_container=None,
        )

    all_passed = (
        all(sc.get("passed") is True for sc in new_res["scenarios"].values())
        and new_res["integrity"]["upstream_req_sha256_mismatches"] == 0
        and len(new_res["multi_instance"]["sqlite_lock_errors"]) == 0
    )
    report = {
        "result": "PASS" if all_passed else "FAIL",
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S %z"),
        "new": new_res,
        "baseline": baseline_res,
    }
    (output_dir / "result.json").write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    write_summary_md(output_dir, report)
    print(f"\n=== 总结: result={report['result']}, output={output_dir} ===", flush=True)
    sys.exit(0 if all_passed else 1)


if __name__ == "__main__":
    main()
