#!/usr/bin/env python3
"""用发布二进制、临时 SQLite 和合成上游验证 Responses 切换，完全隔离生产数据。"""
import argparse
import hashlib
import http.server
import http.client
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import time
from verify_twork_model_routes import port, request, wait_until

MODEL = 'gpt-synthetic-failover'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    binary = args.binary.resolve()
    args.output.mkdir(parents=True, exist_ok=True)
    calls, failed = [], set()
    calls_lock = threading.Lock()
    heartbeat_release = threading.Event()
    cooling_hold_entered = threading.Event()
    cooling_hold_release = threading.Event()

    class Upstream(http.server.BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            if self.headers.get('Transfer-Encoding', '').lower() == 'chunked':
                chunks = []
                while True:
                    size = int(self.rfile.readline().split(b';', 1)[0], 16)
                    if size == 0:
                        while self.rfile.readline().strip():
                            pass
                        break
                    chunks.append(self.rfile.read(size))
                    assert self.rfile.read(2) == b'\r\n'
                raw = b''.join(chunks)
            else:
                raw = self.rfile.read(int(self.headers['Content-Length']))
            body = json.loads(raw)
            channel = int(self.path.split('/')[1])
            with calls_lock:
                calls.append(channel)
            tag = body.get('input')
            if tag == 'all-cooling-hold' and channel == 301:
                cooling_hold_entered.set()
                assert cooling_hold_release.wait(timeout=8), '并发全部冷却检查超时'
            heartbeat = str(tag).startswith('heartbeat-') and channel == 301
            if heartbeat:
                # 发布制品必须先向客户端发送真实保活，才允许上游返回并发错误。
                assert heartbeat_release.wait(timeout=8), '客户端未收到保活'
            partial = tag in ('partial', 'heartbeat-text', 'heartbeat-tool') and channel == 301
            status = 503 if channel in failed and not partial else 200
            usage = {'input_tokens': 10, 'output_tokens': 5, 'total_tokens': 15}
            result = {'id': 'synthetic', 'object': 'response', 'status': 'completed', 'model': MODEL,
                      'output': [{'type': 'message', 'role': 'assistant', 'status': 'completed',
                                  'content': [{'type': 'output_text', 'text': 'OK', 'annotations': []}]}],
                      'usage': usage}
            content_type = 'application/json'
            if status == 503:
                result = {'error': {'type': 'server_error', 'message': 'synthetic unavailable'}}
            if status == 200 and body.get('stream'):
                content_type = 'text/event-stream'
                terminal = 'response.completed'
                if partial or heartbeat:
                    code = 'gateway_concurrency_limit' if heartbeat else 'server_error'
                    result.update(status='failed', error={'code': code, 'message': 'Concurrency limit exceeded for user, please retry later' if heartbeat else 'synthetic failure'})
                    terminal = 'response.failed'
                events = []
                if tag in ('heartbeat-message', 'heartbeat-reasoning') and channel == 301:
                    item = {'type': 'message', 'id': 'discard-control', 'role': 'assistant', 'content': []}
                    part_type = 'output_text'
                    part_event = 'response.content_part.added'
                    if tag == 'heartbeat-reasoning':
                        item = {'type': 'reasoning', 'id': 'discard-control', 'summary': []}
                        part_type = 'summary_text'
                        part_event = 'response.reasoning_summary_part.added'
                    events.extend([
                        {'type': 'response.created', 'response': {'id': 'discard-start'}},
                        {'type': 'response.output_item.added', 'item': item},
                        {'type': part_event, 'part': {'type': part_type, 'text': ''}},
                    ])
                if not heartbeat or partial:
                    events.append({'type': 'response.output_text.delta', 'delta': 'partial' if partial else 'OK'})
                if tag == 'heartbeat-tool' and channel == 301:
                    events = [{'type': 'response.output_item.added', 'item': {'type': 'function_call', 'id': 'fc_heartbeat', 'call_id': 'call_heartbeat', 'name': 'read_note', 'arguments': '{}'}}]
                events.append({'type': terminal, 'response': result})
                payload = ''.join('data: ' + json.dumps(event) + '\n\n' for event in events).encode()
            else:
                payload = json.dumps(result).encode()
            self.send_response(status)
            self.send_header('Content-Type', content_type)
            self.send_header('Content-Length', str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Upstream)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    root = Path(tempfile.mkdtemp(prefix='responses-acceptance-'))
    dbpath = root / 'test.db'
    base = f'http://127.0.0.1:{port()}'
    env = {'PATH': os.environ.get('PATH', '/usr/bin:/bin'), 'HOME': str(root),
           'PORT': base.rsplit(':', 1)[1], 'SQLITE_PATH': str(dbpath), 'SQL_DSN': '', 'LOG_SQL_DSN': '',
           'REDIS_CONN_STRING': '', 'MEMORY_CACHE_ENABLED': 'true', 'SYNC_FREQUENCY': '1',
           'BATCH_UPDATE_ENABLED': 'false', 'GLOBAL_API_RATE_LIMIT_ENABLE': 'false',
           'SESSION_SECRET': 'isolated-responses-acceptance', 'GIN_MODE': 'release'}
    process = None
    connection = http.client.HTTPConnection("127.0.0.1", int(base.rsplit(":",1)[1]), timeout=20)
    logfile = (args.output / 'gateway.log').open('w')

    def start():
        nonlocal process
        process = subprocess.Popen([str(binary)], cwd=root, env=env, stdout=logfile, stderr=subprocess.STDOUT)
        wait_until(lambda: request(base + '/api/status')[0] == 200, 45)

    def stop():
        nonlocal process
        if process is not None:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            process = None

    def relay(session, tag='normal', stream=False, fixed=False):
        calls.clear()
        heartbeat_release.clear()
        headers = {'Authorization': 'Bearer sk-syntheticresponses', 'Content-Type': 'application/json',
                   'X-Twork-Client-Version': '4.0.0', 'X-Twork-Client-Capabilities': 'model-routes-v3',
                   'X-Twork-Route-Mode': 'model', 'X-Twork-Agent-Runtime': 'pi', 'X-Twork-Wire-Api': 'responses'}
        if fixed:
            headers.pop('X-Twork-Route-Mode')
            headers['X-Twork-Channel-Id'] = '301'
            headers['X-Twork-Client-Capabilities'] = 'model-routes-v2'
        # 与桌面 SDK 一样复用连接，避免 urllib 的 Connection: close 在结算前取消服务端上下文。
        connection.request('POST', '/v1/responses', json.dumps({'model': MODEL, 'input': tag, 'store': False,
                                                               'prompt_cache_key': session, 'stream': stream}), headers)
        response = connection.getresponse()
        prefix = b''
        if str(tag).startswith('heartbeat-'):
            prefix = response.readline()
            assert prefix == b': PING\n', (prefix, calls)
            heartbeat_release.set()
        return response.status, prefix + response.read()

    try:
        start()
        stop()
        with sqlite3.connect(dbpath) as db:
            db.execute('INSERT INTO users (id,username,password,display_name,role,status,quota,"group",aff_code,setting) VALUES (101,?,?,?,?,?,?,?,?,?)',
                       ('syntheticresponses', 'unused', 'synthetic', 1, 1, 1000000, 'default', 'synthetic', '{}'))
            db.execute('INSERT INTO tokens (id,user_id,key,status,name,expired_time,remain_quota,unlimited_quota,model_limits_enabled,model_limits,"group") VALUES (201,101,?,1,?,-1,1000000,0,0,?,?)',
                       ('syntheticresponses', 'synthetic', '', 'default'))
            for channel in (301, 302):
                settings = json.dumps({'twork_runtime': 'pi', 'twork_wire_api': 'responses', 'pass_through_body_enabled': True})
                db.execute('INSERT INTO channels (id,type,key,status,name,models,"group",base_url,priority,weight,auto_ban,ratio,setting,settings,channel_info) VALUES (?,1,?,1,?,?,?,?,?,1,1,1,?,?,?)',
                           (channel, 'synthetic', str(channel), MODEL, 'default', f'http://127.0.0.1:{server.server_port}/{channel}', 603-channel, settings, '{}', sqlite3.Binary(b'{}')))
                db.execute('INSERT INTO abilities ("group",model,channel_id,enabled,priority,weight) VALUES (?,?,?,1,?,1)', ('default', MODEL, channel, 603-channel))
                db.execute('INSERT INTO token_model_channels (token_id,model_id,channel_id) VALUES (201,?,?)', (MODEL, channel))
            affinity = {'enabled': True, 'switch_on_success': True, 'rules': [{'name': 'synthetic responses', 'model_regex': ['^gpt-.*$'],
                        'path_regex': ['/v1/responses'], 'key_sources': [{'type': 'gjson', 'path': 'prompt_cache_key'}],
                        'include_model_name': True, 'ttl_seconds': 3600, 'skip_retry_on_failure': True}]}
            # 新规则的降级绑定存在 minFallbackBindingTTL=3s 保护，冷却时长设为 5 秒以便真实检验降级绑定与 5 秒到期回主语义。
            cooldown_seconds = 5
            options = {'RetryTimes': '2', 'channel_health_setting.soft_failure_cooldown_enabled': 'true',
                       'channel_health_setting.soft_failure_cooldown_seconds': str(cooldown_seconds),
                       'channel_health_setting.soft_failure_max_attempts': '3',
                       'general_setting.ping_interval_enabled': 'true', 'general_setting.ping_interval_seconds': '1',
                       'performance_setting.monitor_enabled': 'false',
                       'channel_affinity_setting': json.dumps(affinity)}
            for key, value in affinity.items():
                options['channel_affinity_setting.'+key] = json.dumps(value)
            for key in ('ModelRatio', 'CompletionRatio'):
                options[key] = json.dumps({MODEL: 1})
            options['GroupRatio'] = json.dumps({'default': 1})
            for key, value in options.items():
                db.execute('INSERT OR REPLACE INTO options (key,value) VALUES (?,?)', (key, value))
        start()
        version = json.loads(request(base + '/api/status')[1])['data']['version']

        # 1. 基线：两个对话正常粘在主渠道 301。
        assert relay('session-a')[0] == 200 and calls == [301], calls
        assert relay('session-other')[0] == 200 and calls == [301], calls

        # 2. 单次偶发 503（第 2 类）：只切换当前会话并写降级绑定，不冷却渠道 301。
        #    改动原因：旧规则单条 503 立即冷却 301，导致 session-b 立刻绕开 301 走 302；
        #    新规则对未写出内容的偶发 503 仅记观测计数，别的会话仍应继续走主渠道 301。
        failed.add(301)
        status, body = relay('session-a')
        assert status == 200 and calls == [301, 302], (status, calls, body)
        failed.clear()
        # 301 恢复后，已有会话 session-other 与新会话 session-b 均直接命中主渠道 301（且后续成功抵消观测计数）。
        assert relay('session-other')[0] == 200 and calls == [301], calls
        assert relay('session-b')[0] == 200 and calls == [301], calls
        # 同时 session-a 处于 5 秒降级绑定窗口内，下一轮仍走备用 302。
        assert relay('session-a')[0] == 200 and calls == [302], calls

        # 3. 持续偶发 >=3 秒才整体冷却渠道：
        #    改动原因：新规则要求距首次偶发失败 >=3 秒仍失败且观测记录仍在，才冷却整个渠道。
        failed.add(301)
        status, body = relay('session-s1')
        assert status == 200 and calls == [301, 302], (status, calls, body)
        # 未满 3 秒再次请求，301 仍未整体冷却，新会话仍会先尝试 301 再切 302。
        status, body = relay('session-s2')
        assert status == 200 and calls == [301, 302], (status, calls, body)
        # 真正等待 >=3 秒确认窗口后再次失败，触发 301 整体冷却（5 秒）。
        time.sleep(3.2)
        status, body = relay('session-s3')
        assert status == 200 and calls == [301, 302], (status, calls, body)
        # 整体冷却生效后，原本粘 301 的 session-b 与新会话 session-c 均直接绕开 301 走 302。
        assert relay('session-b')[0] == 200 and calls == [302], calls
        assert relay('session-c')[0] == 200 and calls == [302], calls

        # 4. 冷却与降级绑定到期后试探恢复并回主渠道：
        #    改动原因：旧规则下 session-a 改粘 302 后不再回主，只能靠新会话 session-c 试探 301；
        #    新规则采用限时降级绑定，冷却与降级期限（5 秒）到期后，原会话本身即可重新按优先级试探并回到主渠道 301。
        failed.clear()
        time.sleep(cooldown_seconds + 0.3)
        assert relay('session-a')[0] == 200 and calls == [301], calls
        assert relay('session-c')[0] == 200 and calls == [301], calls

        # 5. 已写出内容后断流（partial）：
        #    断流一次不冷却主渠道 301，断流会话 session-c 也先留在 301（换渠道会丢提示词缓存）；10 分钟内在 301 再断，
        #    才让它降级走备用 302（最多 cooldown_seconds，备用成功后重新起算），别的会话 session-a 仍走 301；到期后 session-c 回到 301。
        #    若反复断流（间隔 >=3 秒且期间无成功），则整渠道冷却 301，别的会话也走 302，到期后恢复。
        status, body = relay('session-c', 'partial', stream=True)
        assert status == 200 and calls == [301] and b'partial' in body and b'"type":"error"' in body, (status, calls, body)
        # 单次断流：两个会话都仍走主渠道 301（成功会抵消观测计数）。
        assert relay('session-c')[0] == 200 and calls == [301], calls
        assert relay('session-a')[0] == 200 and calls == [301], calls
        # 同一会话再断：仅 session-c 下一轮走 302，session-a 仍走 301。
        status, body = relay('session-c', 'partial', stream=True)
        assert status == 200 and calls == [301] and b'partial' in body and b'"type":"error"' in body, (status, calls, body)
        assert relay('session-c')[0] == 200 and calls == [302], calls
        assert relay('session-a')[0] == 200 and calls == [301], calls
        # 等待降级期限到期，session-c 回到主渠道 301。
        time.sleep(cooldown_seconds + 0.3)
        assert relay('session-c')[0] == 200 and calls == [301], calls

        # 反复断流：断流一次，等 3.2 秒（期间无成功请求），再断流一次 -> 301 整渠道冷却，别的对话也走 302；到期后恢复。
        status, body = relay('session-p1', 'partial', stream=True)
        assert status == 200 and calls == [301] and b'partial' in body and b'"type":"error"' in body, (status, calls, body)
        time.sleep(3.2)
        status, body = relay('session-p2', 'partial', stream=True)
        assert status == 200 and calls == [301] and b'partial' in body and b'"type":"error"' in body, (status, calls, body)
        assert relay('session-a')[0] == 200 and calls == [302], calls
        time.sleep(cooldown_seconds + 0.3)
        assert relay('session-a')[0] == 200 and calls == [301], calls

        # 6. 固定渠道不重试；双渠道持续 >=3 秒故障后进入全部冷却：
        #    改动原因：
        #    - 新规则下双渠道首次 503 只记观测计数不立即冷却，需 >=3 秒仍失败才双双进入冷却；
        #    - 全部冷却时网关通过 claimCoolingFallback 仅放行单个并发请求试探最早到期的渠道（301），
        #      同一时刻其余请求不得再打上游（直接 503）。
        failed.add(301)
        status, body = relay('fixed', fixed=True)
        assert status == 503 and calls == [301], (status, calls, body)
        failed.add(302)
        status, body = relay('all-failed-1')
        assert status == 503 and calls == [301, 302], (status, calls, body)
        time.sleep(3.2)
        status, body = relay('all-failed-2')
        assert status == 503 and calls == [301, 302], (status, calls, body)

        # 验证全部冷却时的单试探名额与并发短路：首个请求独占 301 试探名额，并发第二条直接 503 且不打上游。
        calls.clear()
        cooling_hold_entered.clear()
        cooling_hold_release.clear()
        probe_result = {}

        def run_cooling_probe():
            conn = http.client.HTTPConnection("127.0.0.1", int(base.rsplit(":", 1)[1]), timeout=20)
            try:
                headers = {'Authorization': 'Bearer sk-syntheticresponses', 'Content-Type': 'application/json',
                           'X-Twork-Client-Version': '4.0.0', 'X-Twork-Client-Capabilities': 'model-routes-v3',
                           'X-Twork-Route-Mode': 'model', 'X-Twork-Agent-Runtime': 'pi', 'X-Twork-Wire-Api': 'responses'}
                conn.request('POST', '/v1/responses', json.dumps({'model': MODEL, 'input': 'all-cooling-hold', 'store': False,
                                                                  'prompt_cache_key': 'all-cooling-probe', 'stream': False}), headers)
                resp = conn.getresponse()
                probe_result['status'] = resp.status
                probe_result['body'] = resp.read()
            finally:
                conn.close()

        probe_thread = threading.Thread(target=run_cooling_probe)
        probe_thread.start()
        assert cooling_hold_entered.wait(timeout=8), '全部冷却试探未进入主渠道'
        with calls_lock:
            calls_before_blocked = list(calls)
        assert calls_before_blocked == [301], calls_before_blocked
        # 并发第二条请求在试探名额被占用时应直接 503 且不新增任何上游调用。
        conn2 = http.client.HTTPConnection("127.0.0.1", int(base.rsplit(":", 1)[1]), timeout=20)
        try:
            headers = {'Authorization': 'Bearer sk-syntheticresponses', 'Content-Type': 'application/json',
                       'X-Twork-Client-Version': '4.0.0', 'X-Twork-Client-Capabilities': 'model-routes-v3',
                       'X-Twork-Route-Mode': 'model', 'X-Twork-Agent-Runtime': 'pi', 'X-Twork-Wire-Api': 'responses'}
            conn2.request('POST', '/v1/responses', json.dumps({'model': MODEL, 'input': 'all-cooling', 'store': False,
                                                              'prompt_cache_key': 'all-cooling-blocked', 'stream': False}), headers)
            resp2 = conn2.getresponse()
            blocked_status, blocked_body = resp2.status, resp2.read()
        finally:
            conn2.close()
        with calls_lock:
            calls_after_blocked = list(calls)
        cooling_hold_release.set()
        probe_thread.join(timeout=10)
        assert blocked_status == 503 and calls_after_blocked == [301], (blocked_status, calls_after_blocked, blocked_body)
        assert probe_result.get('status') == 503 and calls == [301], (probe_result, calls)

        def logs():
            with sqlite3.connect(dbpath) as db:
                return db.execute('SELECT channel_id,quota,prompt_tokens,completion_tokens FROM logs WHERE token_id=201 AND type=2 ORDER BY id').fetchall()
        expected_before_hb = [301, 301, 302, 301, 301, 302, 302, 302, 302, 302, 302, 301, 301, 301, 301, 301, 301, 302, 301, 301, 301, 301, 302, 301]
        wait_until(lambda: len(logs()) == len(expected_before_hb))
        consumed = logs()
        assert [row[0] for row in consumed] == expected_before_hb, consumed
        assert all(row[1] > 0 and row[2:] == (10, 5) for row in consumed), consumed
        with sqlite3.connect(dbpath) as db:
            assert db.execute('SELECT COUNT(*) FROM channel_model_disabled').fetchone()[0] == 0

        # 等待 301/302 冷却到期并恢复干净，避免首个心跳排队用例碰上恢复试探。
        failed.clear()
        time.sleep(cooldown_seconds + 0.3)
        assert relay('session-recover-301')[0] == 200 and calls == [301], calls

        heartbeat_cases = []
        for tag in ('heartbeat-only', 'heartbeat-message', 'heartbeat-reasoning', 'heartbeat-text', 'heartbeat-tool'):
            status, body = relay(tag, tag, stream=True)
            can_retry = tag in ('heartbeat-only', 'heartbeat-message', 'heartbeat-reasoning')
            expected = [301, 302] if can_retry else [301]
            assert status == 200 and calls == expected, (tag, status, calls, body)
            hb_calls = list(calls)
            assert body.startswith(b': PING\n'), (tag, body)
            if can_retry:
                assert b'"delta": "OK"' in body and b'gateway_concurrency_limit' not in body, body
                assert b'discard-' not in body, body
                # 改动原因：新规则下 gateway_concurrency_limit 属第 1 类排队超限，不冷却主渠道 301；
                # 无需等待冷却窗口，另一个会话立刻就能命中主渠道 301。
                assert relay('probe-after-' + tag)[0] == 200 and calls == [301], (tag, calls)
            else:
                assert b'gateway_concurrency_limit' in body and b'"delta": "OK"' not in body, body
                assert (b'partial' if tag == 'heartbeat-text' else b'call_heartbeat') in body, body
            heartbeat_cases.append({'case': tag, 'channels': hb_calls, 'real_keepalive_received': True, 'status': status})
        expected_after_hb = expected_before_hb + [301, 302, 301, 302, 301, 302, 301, 301, 301]
        wait_until(lambda: len(logs()) == len(expected_after_hb))
        consumed = logs()
        assert [row[0] for row in consumed] == expected_after_hb, consumed
        assert all(row[1] > 0 and row[2:] == (10, 5) for row in consumed), consumed
        result = {'result':'PASS','version':version,'binary_sha256':hashlib.sha256(binary.read_bytes()).hexdigest(),
                  'synthetic_only':True,'priority_failover':True,'single_transient_no_cooldown':True,
                  'sustained_3s_cooldown':True,'fallback_return_to_primary':True,'cooldown':True,
                  'partial_stream_single_no_cooldown':True,'partial_stream_sustained_3s_cooldown':True,
                  'partial_stream_no_retry':True,
                  'congestion_no_cooldown':True,'fixed_channel_no_retry':True,'no_permanent_disable':True,
                  'consume_logs':consumed,'no_duplicate_billing':True,'heartbeat_cases':heartbeat_cases}
        (args.output/'result.json').write_text(json.dumps(result,indent=2))
        print(json.dumps(result))
    finally:
        connection.close()
        stop()
        logfile.close()
        server.shutdown()
        server.server_close()
        shutil.rmtree(root)


if __name__ == '__main__':
    main()
