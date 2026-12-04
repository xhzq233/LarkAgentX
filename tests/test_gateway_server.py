import asyncio
import json
import os
import time
from types import SimpleNamespace

from fastapi.testclient import TestClient

os.environ['LARKX_NO_DOTENV'] = '1'

from larkx.config import load_config
from larkx.gateway_server import GatewayRuntime, create_gateway_app, ensure_gateway_token
from larkx.listener import Listener
from larkx.storage import Storage

ME = 'u_owner_001'
ALICE = 'u_alice_002'
SELF_CHAT = 'chat_self_001'
DM_ALICE = 'chat_dm_alice'
GROUP_DEV = 'chat_grp_dev'
TOKEN = 'test-gateway-token-0123456789abcdef'


class FakeGatewayClient:
    def __init__(self):
        self.sent = []
        self.mark_read_calls = []
        self.read_states = {}
        self.reaction_states = {}
        self.fail_reactions = False
        self.remote_messages = {}
        self.messages_by_ids_calls = []
        self._seq = 0

    def get_me_read_state(self, msg_ids):
        return {str(m): bool(self.read_states.get(str(m), False)) for m in msg_ids}

    def get_me_reactions(self, msg_ids):
        if self.fail_reactions:
            raise RuntimeError("simulated pull reactions error")
        return {str(m): bool(self.reaction_states.get(str(m), False)) for m in msg_ids}

    def messages_by_ids(self, msg_ids):
        ids = [str(m) for m in msg_ids]
        self.messages_by_ids_calls.append(ids)
        return [dict(self.remote_messages[m]) for m in ids if m in self.remote_messages]

    def send_msg(self, text, chat_id, root_id=None, quote_id=None, markdown=False, mentions=None):
        self._seq += 1
        mid = f'om_gw_{self._seq}'
        self.sent.append({'msg_id': mid, 'chat_id': str(chat_id), 'text': text, 'root_id': root_id, 'quote_id': quote_id, 'markdown': markdown, 'mentions': list(mentions) if mentions else []})
        return mid

    def mark_read(self, chat_id, max_position, message_ids=None):
        self.mark_read_calls.append((str(chat_id), int(max_position), list(message_ids or [])))
        return True

    def get_user_name(self, user_id, chat_id):
        return {ME: 'Owner', ALICE: 'Alice'}.get(str(user_id), str(user_id))

    def get_group_name(self, chat_id):
        return {GROUP_DEV: '研发排查群'}.get(str(chat_id), str(chat_id))

    def is_self_chat(self, chat_id):
        return str(chat_id) == SELF_CHAT

    def is_bot(self, user_id):
        return False

    def create_chat(self, user_id):
        return SELF_CHAT

    def close(self):
        pass


def _msg(msg_id, chat_id, from_id, content, *, chat_type=1, at_me=False, anchor='', position=10, root_id=None, parent_id=None):
    return {
        'msg_id': msg_id,
        'chat_id': chat_id,
        'chat_type': chat_type,
        'chat_type_name': {1: 'P2P', 2: 'GROUP', 3: 'TOPIC_GROUP'}.get(chat_type, 'UNKNOWN'),
        'scope': 'topic' if anchor else 'chat',
        'anchor': anchor,
        'root_id': anchor if root_id is None else root_id,
        'parent_id': anchor if parent_id is None else parent_id,
        'from_id': from_id,
        'msg_type': 4,
        'msg_type_name': 'TEXT',
        'content': content,
        'at_me': at_me,
        'position': position,
        'create_time': int(time.time()),
    }


def test_gateway_auth_health_events_send_history_and_macos(tmp_path, monkeypatch):
    import larkx.config as cfg_mod
    monkeypatch.setattr(cfg_mod, 'DATA_DIR', tmp_path)
    st = Storage(url=f'sqlite:///{tmp_path / "gw.db"}')
    cfg = load_config({'agent_backend': 'none', 'mark_read': False, 'ack_reaction': False})
    fake_client = FakeGatewayClient()
    auth = SimpleNamespace(user_id=ME, account_id='default')

    osascript_calls = []

    class FakeProc:
        returncode = 0

        async def communicate(self):
            return b'', b''

    async def fake_exec(*args, **kwargs):
        osascript_calls.append(list(args))
        return FakeProc()

    rt = GatewayRuntime(
        account_id='default',
        cfg=cfg,
        start_listener=False,
        subprocess_exec=fake_exec,
        platform='darwin',
    )
    listener = Listener(account_id='default', agent=False, cfg=cfg, event_sink=rt._on_event_from_listener)
    listener.SELF_ECHO_WAIT = 0
    on_message = listener._build_runtime(fake_client, st, auth)
    rt.attach_mock(listener, fake_client, st, ME)

    app = create_gateway_app(token=TOKEN, runtime=rt)
    headers = {'Authorization': f'Bearer {TOKEN}'}

    with TestClient(app, base_url='http://127.0.0.1:8766') as client:
        # 1. 未鉴权返回 401，非回环 Host 返回 403
        assert client.get('/health').status_code == 401
        assert client.get('/health', headers={'Authorization': 'Bearer wrong-token'}).status_code == 401
        assert client.get('/health', headers={**headers, 'Host': 'evil.example.com'}).status_code == 403

        # 2. 健康检查返回 200，强制零推理、不标已读、绝不泄露凭证
        r_h = client.get('/health', headers=headers)
        assert r_h.status_code == 200
        h = r_h.json()
        assert h['ok'] is True
        assert h['mode'] == 'gateway'
        assert h['agent_backend'] == 'none'
        assert h['mark_read'] is False
        assert 'cookies' not in h and 'ticket' not in h and 'app_key' not in h

        # 3. 收到他人私聊 -> Mac 零推理、零已读、零外发，仅入本地缓存并推事件总线
        asyncio.run(on_message(_msg('m_dm_1', DM_ALICE, ALICE, '能看下线上日志吗？', chat_type=1, position=1)))
        assert fake_client.mark_read_calls == []
        assert fake_client.sent == []

        r_poll = client.get('/events/poll?since=0&timeout=0', headers=headers)
        assert r_poll.status_code == 200
        evs = r_poll.json()['events']
        assert len(evs) == 1
        assert evs[0]['msg_id'] == 'm_dm_1'
        assert evs[0]['is_own'] is False
        assert evs[0]['sender_name'] == 'Alice'
        last_seq = r_poll.json()['last_seq']
        boot_id = r_poll.json()['boot_id']

        # 4. 远端网关经 POST /send 发到 self_chat -> 本地 Bridge 自动解析 self_chat 并落库防回显环
        r_send = client.post('/send', headers=headers, json={'target': 'self_chat', 'text': '📥 [待确认 #1] 摘要'})
        assert r_send.status_code == 200
        sent_id = r_send.json()['msg_id']
        assert r_send.json()['chat_id'] == SELF_CHAT

        # 模拟飞书 WS 回显刚发出去的卡片 -> typed_by_owner 必须为 False！
        asyncio.run(on_message(_msg(sent_id, SELF_CHAT, ME, '📥 [待确认 #1] 摘要', chat_type=1, position=2)))
        # 模拟本人亲手在自聊回复 /send 1 -> typed_by_owner 必须为 True 且 is_self_chat=True！
        asyncio.run(on_message(_msg('m_me_cmd', SELF_CHAT, ME, '/send 1', chat_type=1, position=3)))

        r_poll2 = client.get(f'/events/poll?since={last_seq}&boot_id={boot_id}&timeout=0', headers=headers)
        evs2 = r_poll2.json()['events']
        assert len(evs2) == 2
        assert evs2[0]['msg_id'] == sent_id and evs2[0]['typed_by_owner'] is False
        assert evs2[1]['msg_id'] == 'm_me_cmd' and evs2[1]['typed_by_owner'] is True and evs2[1]['is_self_chat'] is True

        # 5. GET /history 返回本地缓存（绝不标已读）
        r_hist = client.get(f'/history?chat_id={DM_ALICE}&limit=10', headers=headers)
        assert r_hist.status_code == 200
        assert len(r_hist.json()['messages']) == 1
        assert r_hist.json()['messages'][0]['content'] == '能看下线上日志吗？'
        assert fake_client.mark_read_calls == []

        # 6. POST /notify/macos 安全 argv 传参
        r_mac = client.post('/notify/macos', headers=headers, json={
            'title': 'Super 飞书待确认 #1',
            'subtitle': 'Alice',
            'body': '含 "引号" 和 `反引号`',
        })
        assert r_mac.status_code == 200 and r_mac.json()['ok'] is True
        assert len(osascript_calls) == 1
        assert 'on run argv' in osascript_calls[0][2]
        assert osascript_calls[0][3] == '含 "引号" 和 `反引号`'

        # 7. SSE 端点能正常返回 ready + 历史事件
        with client.stream('GET', '/events?since=0&boot_id=old-boot-id&max_events=3', headers=headers) as resp:
            assert resp.status_code == 200
            lines = []
            for raw in resp.iter_lines():
                lines.append(raw)
                if '"m_me_cmd"' in raw:
                    break
            joined = '\n'.join(lines)
            assert 'event: ready' in joined
            assert 'm_dm_1' in joined and 'm_me_cmd' in joined

    st.close()


def test_gateway_check_handled_read_and_reply(tmp_path, monkeypatch):
    import larkx.config as cfg_mod
    monkeypatch.setattr(cfg_mod, 'DATA_DIR', tmp_path)
    st = Storage(url=f'sqlite:///{tmp_path / "handled.db"}')
    cfg = load_config({'agent_backend': 'none', 'mark_read': False, 'ack_reaction': False})
    fake_client = FakeGatewayClient()
    auth = SimpleNamespace(user_id=ME, account_id='default')

    rt = GatewayRuntime(account_id='default', cfg=cfg, start_listener=False)
    listener = Listener(account_id='default', agent=False, cfg=cfg, event_sink=rt._on_event_from_listener)
    listener.SELF_ECHO_WAIT = 0
    on_message = listener._build_runtime(fake_client, st, auth)
    rt.attach_mock(listener, fake_client, st, ME)

    app = create_gateway_app(token=TOKEN, runtime=rt)
    headers = {'Authorization': f'Bearer {TOKEN}'}

    with TestClient(app, base_url='http://127.0.0.1:8766') as client:
        # 1. 未读未回复 -> all_handled=False
        asyncio.run(on_message(_msg('m1', DM_ALICE, ALICE, '在吗', chat_type=1, position=10)))
        asyncio.run(on_message(_msg('m2', DM_ALICE, ALICE, '帮看个单子', chat_type=1, position=11)))
        r = client.post('/check-handled', headers=headers, json={
            'chat_id': DM_ALICE, 'msg_ids': ['m1', 'm2'], 'max_position': 11, 'max_create_time': int(time.time()),
        })
        assert r.status_code == 200
        d = r.json()
        assert d['all_handled'] is False and d['replied'] is False and d['all_read'] is False
        assert d['unread_msg_ids'] == ['m1', 'm2']

        # 2. m1 已读、m2 未读 -> 仅返回 m2 未读
        fake_client.read_states['m1'] = True
        r2 = client.post('/check-handled', headers=headers, json={
            'chat_id': DM_ALICE, 'msg_ids': ['m1', 'm2'], 'max_position': 11,
        }).json()
        assert r2['all_handled'] is False and r2['all_read'] is False
        assert r2['unread_msg_ids'] == ['m2']

        # 3. 全部已读 -> all_read=True, all_handled=True，绝不调用 mark_read
        fake_client.read_states['m2'] = True
        r3 = client.post('/check-handled', headers=headers, json={
            'chat_id': DM_ALICE, 'msg_ids': ['m1', 'm2'], 'max_position': 11,
        }).json()
        assert r3['all_handled'] is True and r3['all_read'] is True and r3['unread_msg_ids'] == []
        assert fake_client.mark_read_calls == []

        # 4. 本人已回复 -> replied=True, all_handled=True；之后再来的新消息 m3 不被误判为已回复
        fake_client.read_states.clear()
        asyncio.run(on_message(_msg('m_me_reply', DM_ALICE, ME, '在的，我看下', chat_type=1, position=12)))
        r4 = client.post('/check-handled', headers=headers, json={
            'chat_id': DM_ALICE, 'msg_ids': ['m1', 'm2'], 'max_position': 11,
        }).json()
        assert r4['replied'] is True and r4['all_handled'] is True

        asyncio.run(on_message(_msg('m3', DM_ALICE, ALICE, '另外还有个问题', chat_type=1, position=13)))
        r5 = client.post('/check-handled', headers=headers, json={
            'chat_id': DM_ALICE, 'msg_ids': ['m3'], 'max_position': 13,
        }).json()
        assert r5['replied'] is False and r5['all_handled'] is False

        # 5. 群主消息 g1 被本人在话题内回复 (anchor=g1, root_id=g1) -> 识别为已回复
        asyncio.run(on_message(_msg('g1', GROUP_DEV, ALICE, '@我 看下报警', chat_type=2, at_me=True, position=20)))
        asyncio.run(on_message(_msg('g1_reply', GROUP_DEV, ME, '已处理', chat_type=2, anchor='g1', position=21)))
        r6 = client.post('/check-handled', headers=headers, json={
            'chat_id': GROUP_DEV, 'msg_ids': ['g1'], 'anchor': '', 'max_position': 20,
        }).json()
        assert r6['replied'] is True and r6['all_handled'] is True

    st.close()


def test_ensure_gateway_token_creates_0600_file(tmp_path, monkeypatch):
    import larkx.config as cfg_mod
    monkeypatch.setattr(cfg_mod, 'DATA_DIR', tmp_path)
    monkeypatch.delenv('LARKX_GATEWAY_TOKEN', raising=False)
    tok1 = ensure_gateway_token()
    assert len(tok1) >= 32
    tok2 = ensure_gateway_token()
    assert tok1 == tok2
    p = tmp_path / 'gateway.token'
    assert p.is_file()
    assert (p.stat().st_mode & 0o777) == 0o600


def test_gateway_reply_to_local_and_remote_fallback_and_message_endpoint(tmp_path, monkeypatch):
    import larkx.config as cfg_mod
    monkeypatch.setattr(cfg_mod, 'DATA_DIR', tmp_path)
    st = Storage(url=f'sqlite:///{tmp_path / "quote.db"}')
    cfg = load_config({'agent_backend': 'none', 'mark_read': False, 'ack_reaction': False})
    fake_client = FakeGatewayClient()
    auth = SimpleNamespace(user_id=ME, account_id='default')

    rt = GatewayRuntime(account_id='default', cfg=cfg, start_listener=False)
    listener = Listener(account_id='default', agent=False, cfg=cfg, event_sink=rt._on_event_from_listener)
    listener.SELF_ECHO_WAIT = 0
    on_message = listener._build_runtime(fake_client, st, auth)
    rt.attach_mock(listener, fake_client, st, ME)

    app = create_gateway_app(token=TOKEN, runtime=rt)
    headers = {'Authorization': f'Bearer {TOKEN}'}

    with TestClient(app, base_url='http://127.0.0.1:8766') as client:
        # 1. 本地已有原消息 -> 收到引用回复时直接命中本地 messages.db，绝不调远程 messages_by_ids、绝不标已读
        asyncio.run(on_message(_msg('m_orig_local', DM_ALICE, ME, '修了个 server 问题，今天会 deploy 不？', chat_type=1, position=1)))
        asyncio.run(on_message(_msg('m_reply_1', DM_ALICE, ALICE, '这个已经发布了', chat_type=1, position=2, root_id='m_orig_local', parent_id='m_orig_local')))
        evs = client.get('/events/poll?since=0&timeout=0', headers=headers).json()['events']
        ev_r1 = next(e for e in evs if e['msg_id'] == 'm_reply_1')
        assert ev_r1['reply_to']['msg_id'] == 'm_orig_local'
        assert ev_r1['reply_to']['sender_name'] == 'Owner'
        assert '今天会 deploy 不' in ev_r1['reply_to']['content']
        assert fake_client.messages_by_ids_calls == []
        assert fake_client.mark_read_calls == []

        # 2. 本地缺失原消息 -> 只读回退 messages_by_ids，并缓存入本地 DB，绝不标已读
        fake_client.remote_messages['m_orig_remote'] = _msg('m_orig_remote', DM_ALICE, ME, '远古历史消息内容 MR !8434', chat_type=1, position=0)
        asyncio.run(on_message(_msg('m_reply_2', DM_ALICE, ALICE, '那个也合进去了', chat_type=1, position=3, root_id='m_orig_remote', parent_id='m_orig_remote')))
        evs2 = client.get(f'/events/poll?since={ev_r1["seq"]}&timeout=0', headers=headers).json()['events']
        ev_r2 = next(e for e in evs2 if e['msg_id'] == 'm_reply_2')
        assert ev_r2['reply_to']['msg_id'] == 'm_orig_remote'
        assert ev_r2['reply_to']['sender_name'] == 'Owner'
        assert 'MR !8434' in ev_r2['reply_to']['content']
        assert fake_client.messages_by_ids_calls == [['m_orig_remote']]
        assert fake_client.mark_read_calls == []

        # 3. GET /message 接口支持本地命中 + 远程只读回退 + 缺失返回 found=False
        r_loc = client.get(f'/message?msg_id=m_orig_remote&chat_id={DM_ALICE}', headers=headers).json()
        assert r_loc['ok'] is True and r_loc['found'] is True
        assert 'MR !8434' in r_loc['message']['content']
        # 已缓存到本地，不再触发第二次远程拉取
        assert len(fake_client.messages_by_ids_calls) == 1

        fake_client.remote_messages['m_only_remote'] = _msg('m_only_remote', DM_ALICE, ALICE, '只在服务端的引用消息', chat_type=1, position=0)
        r_rem = client.get(f'/message?msg_id=m_only_remote&chat_id={DM_ALICE}', headers=headers).json()
        assert r_rem['found'] is True and r_rem['message']['sender_name'] == 'Alice'
        assert r_rem['message']['content'] == '只在服务端的引用消息'

        r_miss = client.get(f'/message?msg_id=m_nonexistent&chat_id={DM_ALICE}', headers=headers).json()
        assert r_miss['ok'] is True and r_miss['found'] is False and r_miss['message'] is None
        assert fake_client.mark_read_calls == []

    st.close()


def test_gateway_check_handled_reactions_and_realtime_reaction_push(tmp_path, monkeypatch):
    import larkx.config as cfg_mod
    from larkx.client import LarkClient
    from larkx.proto import decoders, gateway as proto_gw

    monkeypatch.setattr(cfg_mod, 'DATA_DIR', tmp_path)
    st = Storage(url=f'sqlite:///{tmp_path / "react.db"}')
    cfg = load_config({'agent_backend': 'none', 'mark_read': False, 'ack_reaction': False})
    fake_client = FakeGatewayClient()
    auth = SimpleNamespace(user_id=ME, account_id='default')

    rt = GatewayRuntime(account_id='default', cfg=cfg, start_listener=False)
    listener = Listener(account_id='default', agent=False, cfg=cfg, event_sink=rt._on_event_from_listener)
    listener.SELF_ECHO_WAIT = 0
    on_message = listener._build_runtime(fake_client, st, auth)
    rt.attach_mock(listener, fake_client, st, ME)

    app = create_gateway_app(token=TOKEN, runtime=rt)
    headers = {'Authorization': f'Bearer {TOKEN}'}

    with TestClient(app, base_url='http://127.0.0.1:8766') as client:
        asyncio.run(on_message(_msg('mr1', DM_ALICE, ALICE, '这个已经发布了', chat_type=1, position=10)))
        asyncio.run(on_message(_msg('mr2', DM_ALICE, ALICE, '另一个周末发', chat_type=1, position=11)))

        # 1. 未读但已点表情 -> all_reacted=True, all_handled=True，绝不标已读
        fake_client.reaction_states['mr1'] = True
        r1 = client.post('/check-handled', headers=headers, json={
            'chat_id': DM_ALICE, 'msg_ids': ['mr1'], 'max_position': 10,
        }).json()
        assert r1['all_read'] is False
        assert r1['all_reacted'] is True and r1['reaction_check_ok'] is True
        assert r1['all_handled'] is True
        assert r1['unhandled_msg_ids'] == []
        assert fake_client.mark_read_calls == []

        # 2. mr1 已点表情 + mr2 已读 -> 合并判定 all_handled=True
        fake_client.read_states['mr2'] = True
        r2 = client.post('/check-handled', headers=headers, json={
            'chat_id': DM_ALICE, 'msg_ids': ['mr1', 'mr2'], 'max_position': 11,
        }).json()
        assert r2['all_read'] is False and r2['all_reacted'] is False
        assert r2['all_handled'] is True and r2['unhandled_msg_ids'] == []

        # 3. 表情接口异常 fail-open（不影响已读/未读正常返回）
        fake_client.fail_reactions = True
        fake_client.read_states.clear()
        r3 = client.post('/check-handled', headers=headers, json={
            'chat_id': DM_ALICE, 'msg_ids': ['mr1'], 'max_position': 10,
        }).json()
        assert r3['ok'] is True and r3['reaction_check_ok'] is False and r3['all_handled'] is False
        fake_client.fail_reactions = False

        # 4. 实时 reactions.PushReactions 解码 + Listener 只向网关转发本人表情事件
        pb_cls = proto_gw.resolve_type('reactions.PushReactions')
        pb_obj = proto_gw.request_from_dict(pb_cls, {
            'reactionExtraInfos': {
                'mr1': {'reactionChatterId': ME, 'type': 'THUMBSUP', 'isCancelled': False},
                'mr2': {'reactionChatterId': ALICE, 'type': 'OK', 'isCancelled': False},
            },
        })
        decoded = decoders.push_reactions(pb_obj.SerializeToString())
        assert len(decoded) == 2
        for rev in decoded:
            asyncio.run(listener._on_reaction(rev))
        evs = client.get('/events/poll?since=0&timeout=0', headers=headers).json()['events']
        react_evs = [e for e in evs if e.get('type') == 'reaction']
        assert len(react_evs) == 1
        assert react_evs[0]['msg_id'] == 'mr1' and react_evs[0]['is_own'] is True and react_evs[0]['is_cancelled'] is False

    # 5. LarkClient.get_me_reactions 正确解析 selfReactionStatus（区分已取消与有效）与 messageReactions
    dummy = object.__new__(LarkClient)
    dummy.auth = SimpleNamespace(user_id=ME)
    dummy.api = lambda name, data: {
        'selfReactionStatus': [
            {'userId': ME, 'messageId': 'a1', 'reactionType': 'THUMBSUP', 'isCancelled': False},
            {'userId': ME, 'messageId': 'a2', 'reactionType': 'DONE', 'isCancelled': True},
        ],
        'messageReactions': [
            {'messageId': 'a3', 'reactions': [{'type': 'Get', 'userIds': [ME]}]},
            {'messageId': 'a4', 'reactions': [{'type': 'Get', 'userIds': [ALICE]}]},
        ],
    }
    res = dummy.get_me_reactions(['a1', 'a2', 'a3', 'a4'])
    assert res == {'a1': True, 'a2': False, 'a3': True, 'a4': False}

    st.close()


def test_gateway_send_with_mentions_and_compose(tmp_path, monkeypatch):
    import larkx.config as cfg_mod
    from larkx.proto import compose
    from larkx.proto.gateway import _lark_all

    monkeypatch.setattr(cfg_mod, 'DATA_DIR', tmp_path)
    st = Storage(url=f'sqlite:///{tmp_path / "mentions.db"}')
    cfg = load_config({'agent_backend': 'none', 'mark_read': False, 'ack_reaction': False})
    fake_client = FakeGatewayClient()
    auth = SimpleNamespace(user_id=ME, account_id='default')

    rt = GatewayRuntime(account_id='default', cfg=cfg, start_listener=False)
    listener = Listener(account_id='default', agent=False, cfg=cfg, event_sink=rt._on_event_from_listener)
    listener.SELF_ECHO_WAIT = 0
    listener._build_runtime(fake_client, st, auth)
    rt.attach_mock(listener, fake_client, st, ME)

    app = create_gateway_app(token=TOKEN, runtime=rt)
    headers = {'Authorization': f'Bearer {TOKEN}'}

    mentions = [
        {'user_id': '7613224402654317507', 'name': 'Bob'},
        {'user_id': '7524154230111109123', 'name': '李浩东'},
    ]

    with TestClient(app, base_url='http://127.0.0.1:8766') as client:
        r1 = client.post('/send', headers=headers, json={
            'chat_id': GROUP_DEV,
            'text': '请 @Bob 和 @李浩东 看一下这个 PR',
            'mentions': mentions,
        })
        assert r1.status_code == 200 and r1.json()['ok'] is True
        assert fake_client.sent[-1]['mentions'] == mentions
        assert fake_client.sent[-1]['markdown'] is False

        r2 = client.post('/send', headers=headers, json={
            'chat_id': GROUP_DEV,
            'text': '**进度同步**：@Bob 已合入',
            'markdown': True,
            'mentions': [mentions[0]],
        })
        assert r2.status_code == 200 and r2.json()['ok'] is True
        assert fake_client.sent[-1]['mentions'] == [mentions[0]]
        assert fake_client.sent[-1]['markdown'] is True

        r3 = client.post('/send', headers=headers, json={
            'chat_id': GROUP_DEV,
            'text': '普通消息',
            'mentions': None,
        })
        assert r3.status_code == 200
        assert fake_client.sent[-1]['mentions'] == []

        for bad_mentions in (
            [{'user_id': 'not_digits', 'name': 'Bob'}],
            [{'user_id': '7613224402654317507', 'name': '   '}],
            [{'name': 'Bob'}],
        ):
            r_bad = client.post('/send', headers=headers, json={
                'chat_id': GROUP_DEV,
                'text': '非法 mention',
                'mentions': bad_mentions,
            })
            assert r_bad.status_code == 422

    L = _lark_all()
    req_inline = compose.message_request(
        GROUP_DEV,
        text='请 @Bob 和 @李浩东 看一下',
        mentions=mentions,
    )
    assert req_inline.type == compose.TYPE_TEXT
    assert list(req_inline.atUserIdList) == [7613224402654317507, 7524154230111109123]
    assert len(req_inline.content.richText.atIds) == 2
    at_props = []
    for eid in req_inline.content.richText.atIds:
        el = req_inline.content.richText.elements.dictionary[eid]
        assert el.tag == compose.AT
        prop = L.entities.RichTextElement.AtProperty()
        prop.ParseFromString(el.property)
        at_props.append((prop.userId, prop.content))
    assert at_props == [('7613224402654317507', '@Bob'), ('7524154230111109123', '@李浩东')]

    req_lead = compose.message_request(
        GROUP_DEV,
        text='请帮忙看下',
        mentions=[mentions[0]],
    )
    assert list(req_lead.atUserIdList) == [7613224402654317507]
    assert req_lead.content.richText.innerText.startswith('@Bob ')

    req_md = compose.message_request(
        GROUP_DEV,
        markdown='**同步**：@李浩东 看下',
        mentions=[mentions[1]],
    )
    assert req_md.type == compose.TYPE_POST
    assert list(req_md.atUserIdList) == [7524154230111109123]
    assert len(req_md.content.richText.atIds) == 1

    st.close()
def _make_image_bytes(fmt: str = 'PNG', size=(32, 24), color=(10, 120, 220)) -> bytes:
    import io
    from PIL import Image
    buf = io.BytesIO()
    Image.new('RGB', size, color).save(buf, format=fmt)
    return buf.getvalue()


def test_compose_markdown_images_mentions_and_single_image_downgrade():
    from larkx.client import LarkClient
    from larkx.proto import compose
    from larkx.proto.gateway import _lark_all

    L = _lark_all()
    E = L.entities.RichTextElement
    mentions = [{'user_id': '7613224402654317507', 'name': 'Bob'}]
    images = {
        'img_v3_first': {'width': 800, 'height': 600},
        'img_v3_second': {'width': 1024, 'height': 768},
    }
    md = (
        '请 @Bob 看下两张对比图：\n'
        '![第一张图](img_v3_first)\n'
        '中间说明文字 ![第二张图](img_v3_second) 结尾说明'
    )
    req = compose.message_request(GROUP_DEV, markdown=md, mentions=mentions, images=images)
    assert req.type == compose.TYPE_POST
    assert list(req.atUserIdList) == [7613224402654317507]
    rt = req.content.richText
    assert len(rt.atIds) == 1
    assert len(rt.imageIds) == 2

    # 验证树结构：DOCS -> [P, FIGURE->IMG, P, FIGURE->IMG, P]
    assert len(rt.elementIds) == 1
    docs = rt.elements.dictionary[rt.elementIds[0]]
    assert docs.tag == compose.DOCS
    child_tags = [rt.elements.dictionary[cid].tag for cid in docs.childIds]
    assert child_tags == [compose.PARA, compose.FIGURE, compose.PARA, compose.FIGURE, compose.PARA]

    fig_eids = [cid for cid in docs.childIds if rt.elements.dictionary[cid].tag == compose.FIGURE]
    assert len(fig_eids) == 2
    img_props = []
    for feid, expected_ieid in zip(fig_eids, rt.imageIds):
        fig = rt.elements.dictionary[feid]
        assert list(fig.childIds) == [expected_ieid]
        img_el = rt.elements.dictionary[expected_ieid]
        assert img_el.tag == compose.IMG
        ip = E.ImageProperty.FromString(img_el.property)
        img_props.append(ip)

    assert img_props[0].token == 'img_v3_first'
    assert img_props[0].originKey == 'img_v3_first'
    assert img_props[0].image.imageKey == 'img_v3_first'
    assert img_props[0].originWidth == 800 and img_props[0].originHeight == 600
    assert img_props[0].alt == '第一张图'
    assert len(img_props[0].image.images) == 1
    assert img_props[0].image.images[0].type == 1
    assert img_props[0].image.images[0].attribute.width == 800
    assert img_props[0].image.images[0].attribute.height == 600

    assert img_props[1].token == 'img_v3_second'
    assert img_props[1].image.imageKey == 'img_v3_second'
    assert img_props[1].originWidth == 1024 and img_props[1].originHeight == 768
    assert img_props[1].alt == '第二张图'

    # alt 里的 @名字 不应骗过 lead_mentions
    req_alt_at = compose.message_request(
        GROUP_DEV,
        markdown='![@Bob](img_v3_first)\n附图如上',
        mentions=mentions,
        images=images,
    )
    assert len(req_alt_at.content.richText.atIds) == 1
    assert req_alt_at.content.richText.innerText.startswith('@Bob ')

    # plain_markdown 把图片标记转为 [图片]
    plain = compose.plain_markdown('前文\n![图表](img_v3_first)\n后文')
    assert plain == '前文\n[图片]\n后文'

    # is_single_image_only 行为
    assert compose.is_single_image_only('  ![截图](img_v3_only)  ') == 'img_v3_only'
    assert compose.is_single_image_only('![截图](custom_key_1)', image_meta={'custom_key_1': {'width': 10, 'height': 10}}) == 'custom_key_1'
    assert compose.is_single_image_only('![截图](img_v3_only)', mentions=mentions) == ''
    assert compose.is_single_image_only('文字 ![截图](img_v3_only)') == ''

    # LarkClient.send 对纯单图 markdown 自动降级为 TYPE_IMAGE
    captured = []
    dummy = object.__new__(LarkClient)
    dummy.is_thread_chat = lambda cid: False
    dummy.log = SimpleNamespace(error=lambda *a, **kw: None)

    def fake_post(pkt):
        captured.append(pkt)
        return b''

    dummy._gateway_post = fake_post
    dummy.send(GROUP_DEV, markdown='![单图](img_v3_only)')
    assert len(captured) == 1
    put_req = L.messages.PutMessageRequest.FromString(captured[0].payload)
    assert put_req.type == compose.TYPE_IMAGE
    assert put_req.content.imageKey == 'img_v3_only'
    assert put_req.content.cryptoToken == 'img_v3_only'


def test_decode_post_and_image_keys_storage_persistence_and_backfill(tmp_path):
    from larkx.proto import compose, decoders, proto_pb2 as P
    from larkx.proto.gateway import _lark_all
    from larkx.storage import extract_stored_image_keys

    L = _lark_all()
    E = L.entities.RichTextElement

    # 1. TYPE_POST: 含两张图（一张走 token/originWidth，一张仅走 image.imageKey + image.images[type=1]）
    rt = L.entities.RichText()
    e_txt = rt.elements.dictionary['1']
    e_txt.tag = compose.TEXT
    e_txt.property = E.TextProperty(content='第一段').SerializeToString()
    e_p = rt.elements.dictionary['2']
    e_p.tag = compose.PARA
    e_p.childIds.append('1')

    ip1 = E.ImageProperty(token='img_v3_post_1', originWidth=320, originHeight=240, alt='图一')
    e_img1 = rt.elements.dictionary['3']
    e_img1.tag = compose.IMG
    e_img1.property = ip1.SerializeToString()
    e_fig1 = rt.elements.dictionary['4']
    e_fig1.tag = compose.FIGURE
    e_fig1.childIds.append('3')

    ip2 = E.ImageProperty(alt='图二')
    ip2.image.imageKey = 'img_v3_post_2'
    attr2 = ip2.image.images.add(type=1)
    attr2.attribute.width = 640
    attr2.attribute.height = 480
    e_img2 = rt.elements.dictionary['5']
    e_img2.tag = compose.IMG
    e_img2.property = ip2.SerializeToString()
    e_fig2 = rt.elements.dictionary['6']
    e_fig2.tag = compose.FIGURE
    e_fig2.childIds.append('5')

    e_docs = rt.elements.dictionary['7']
    e_docs.tag = compose.DOCS
    e_docs.childIds.extend(['2', '4', '6'])
    rt.elementIds.append('7')

    pc = P.PostContent()
    pc.title = '排查报告'
    pc.richText.ParseFromString(rt.SerializeToString())

    summary, data = decoders.decode_message_content(2, pc.SerializeToString())
    assert '第一段' in summary and summary.count('[图片]') == 2
    assert '第一段\n[图片]\n[图片]' in summary
    assert list(data.keys())[:2] == ['_image_keys', '_images']
    assert data['_image_keys'] == ['img_v3_post_1', 'img_v3_post_2']
    assert data['_images'][0] == {'key': 'img_v3_post_1', 'width': 320, 'height': 240, 'alt': '图一'}
    assert data['_images'][1] == {'key': 'img_v3_post_2', 'width': 640, 'height': 480, 'alt': '图二'}

    # message_dict 带出 image_keys
    md = decoders.message_dict({
        'id': 'm_post_1', 'type': 2, 'chatType': 2, 'fromId': ALICE,
        'chatId': GROUP_DEV, 'position': 50, 'createTime': 1700000000,
        'content': pc.SerializeToString(),
    })
    assert md['image_keys'] == ['img_v3_post_1', 'img_v3_post_2']

    # 2. TYPE_IMAGE: imageV2
    ic = P.ImageContent()
    ic.imageV2.imageKey = 'img_v3_single_5'
    v = ic.imageV2.variants.add()
    v.type = 1
    v.size.width = 400
    v.size.height = 300
    summary5, data5 = decoders.decode_message_content(5, ic.SerializeToString())
    assert 'img_v3_single_5' in summary5
    assert list(data5.keys())[:2] == ['_image_keys', '_images']
    assert data5['_image_keys'] == ['img_v3_single_5']
    assert data5['_images'] == [{'key': 'img_v3_single_5', 'width': 400, 'height': 300}]

    # 3. 落库、20KB 截断容错与旧行回填
    st = Storage(url=f'sqlite:///{tmp_path / "imgs.db"}')
    # 先存一条缺少 _image_keys 且缺少 sender_name 的旧行（position=50）
    old_msg = dict(md)
    old_msg['content_data'] = {'title': '排查报告'}
    assert st.save_message(old_msg, sender_name='', chat_name='研发排查群') is True
    assert st.get_message_by_id('m_post_1')['image_keys'] == []

    # 用新解码（含 _image_keys + 超大尾部触发 20KB 截断）再次 save_message -> 回填但不视作新消息
    big_msg = dict(md)
    big_msg['content_data'] = {**data, 'huge_tail': 'x' * 25000}
    assert st.save_message(big_msg, sender_name='Alice', chat_name='研发排查群') is False
    rec = st.get_message_by_id('m_post_1')
    assert rec['sender_name'] == 'Alice'
    assert rec['image_keys'] == ['img_v3_post_1', 'img_v3_post_2']
    rows = st.get_messages(GROUP_DEV, limit=10)
    assert extract_stored_image_keys(rows[0].msg_type, rows[0].content_data) == ['img_v3_post_1', 'img_v3_post_2']

    # TYPE_IMAGE 落库与读取
    md5 = decoders.message_dict({
        'id': 'm_img_5', 'type': 5, 'chatType': 1, 'fromId': ALICE,
        'chatId': DM_ALICE, 'position': 51, 'createTime': 1700000001,
        'content': ic.SerializeToString(),
    })
    assert st.save_message(md5, sender_name='Alice') is True
    assert st.get_message_by_id('m_img_5')['image_keys'] == ['img_v3_single_5']
    st.close()


def test_gateway_media_upload_download_history_reactions_and_react(tmp_path, monkeypatch):
    import base64
    import larkx.config as cfg_mod
    from larkx import media
    from larkx.client import LarkClient
    from larkx.proto.gateway import _lark_all

    monkeypatch.setattr(cfg_mod, 'DATA_DIR', tmp_path)
    st = Storage(url=f'sqlite:///{tmp_path / "media_rx.db"}')
    cfg = load_config({'agent_backend': 'none', 'mark_read': False, 'ack_reaction': False})

    LU = 'u_lu_003'
    png_bytes = _make_image_bytes('PNG', size=(48, 36))
    jpg_bytes = _make_image_bytes('JPEG', size=(64, 40))
    svg_bytes = b'<svg xmlns="http://www.w3.org/2000/svg"><script>alert(1)</script></svg>'

    class RichFakeClient(FakeGatewayClient):
        def __init__(self):
            super().__init__()
            self.uploaded = []
            self.downloaded = []
            self.added_reactions = []
            self.deleted_reactions = []
            self.reactions_by_msg = {}
            self.chatter_names = {ME: 'Owner', LU: 'Carol', ALICE: 'Alice'}
            self.download_store = {
                ('m_img_1', 'img_v3_png', DM_ALICE): (png_bytes, 'image/png'),
                ('m_img_2', 'img_v3_jpg', DM_ALICE): (jpg_bytes, 'application/octet-stream'),
                ('m_svg_1', 'img_v3_svg', DM_ALICE): (svg_bytes, 'image/svg+xml'),
            }

        def send(self, chat_id, *, text=None, markdown=None, mentions=None, image_key=None, file=None,
                 root_id=None, quote_id=None, images=None):
            self._seq += 1
            mid = f'om_img_{self._seq}'
            self.sent.append({
                'msg_id': mid, 'chat_id': str(chat_id), 'text': text, 'markdown': markdown,
                'image_key': image_key, 'images': images, 'root_id': root_id, 'quote_id': quote_id,
            })
            return mid

        def send_msg(self, text, chat_id, root_id=None, quote_id=None, markdown=False, mentions=None, images=None):
            self._seq += 1
            mid = f'om_gw_{self._seq}'
            self.sent.append({
                'msg_id': mid, 'chat_id': str(chat_id), 'text': text, 'root_id': root_id,
                'quote_id': quote_id, 'markdown': markdown, 'mentions': list(mentions) if mentions else [],
                'images': images or {},
            })
            return mid

        def upload_image_bytes(self, data, filename='image.png', mime=''):
            ext, real_mime = media.sniff_image_format(data, mime)
            w, h = media.detect_image_dimensions(data)
            key = f'img_v3_up_{len(self.uploaded) + 1}'
            self.uploaded.append({'key': key, 'filename': filename, 'mime': real_mime, 'size': len(data)})
            return {'image_key': key, 'width': w, 'height': h, 'size': len(data), 'mime': real_mime}

        def download_image_by_key(self, msg_id, key, chat_id):
            self.downloaded.append((msg_id, key, chat_id))
            return self.download_store[(msg_id, key, chat_id)]

        def add_reaction(self, msg_id, reaction='OK'):
            self.added_reactions.append((str(msg_id), str(reaction)))

        def delete_reaction(self, msg_id, reaction='OK'):
            self.deleted_reactions.append((str(msg_id), str(reaction)))

        def get_reactions(self, msg_ids):
            return {str(m): list(self.reactions_by_msg.get(str(m), ())) for m in msg_ids}

        def get_user_names(self, user_ids):
            return {str(u): self.chatter_names[str(u)] for u in user_ids if str(u) in self.chatter_names}

        def get_chat_info(self, chat_id):
            return {'lastMessagePosition': 2}

        def pull_history(self, chat_id, positions, save_storage=None):
            m = {
                'msg_id': 'm_remote_lu', 'chat_id': str(chat_id), 'chat_type': 2,
                'from_id': LU, 'msg_type': 4, 'msg_type_name': 'TEXT',
                'content': '远程补拉的消息', 'position': 2, 'create_time': int(time.time()),
            }
            if save_storage is not None:
                save_storage.save_message(m)
            return [m]

    fake_client = RichFakeClient()
    auth = SimpleNamespace(user_id=ME, account_id='default')

    rt = GatewayRuntime(account_id='default', cfg=cfg, start_listener=False)
    listener = Listener(account_id='default', agent=False, cfg=cfg, event_sink=rt._on_event_from_listener)
    listener.SELF_ECHO_WAIT = 0
    on_message = listener._build_runtime(fake_client, st, auth)
    rt.attach_mock(listener, fake_client, st, ME)

    app = create_gateway_app(token=TOKEN, runtime=rt)
    headers = {'Authorization': f'Bearer {TOKEN}'}

    with TestClient(app, base_url='http://127.0.0.1:8766') as client:
        # 1. POST /media/upload: 合法 PNG & JPEG
        r_png = client.post('/media/upload', headers=headers, json={
            'filename': 'screen.png',
            'data_base64': base64.b64encode(png_bytes).decode(),
        })
        assert r_png.status_code == 200
        d_png = r_png.json()
        assert d_png['ok'] is True and d_png['image_key'] == 'img_v3_up_1'
        assert d_png['width'] == 48 and d_png['height'] == 36 and d_png['mime'] == 'image/png'

        r_jpg = client.post('/media/upload', headers=headers, json={
            'filename': 'photo.jpg',
            'data_base64': base64.b64encode(jpg_bytes).decode(),
        })
        assert r_jpg.status_code == 200
        assert r_jpg.json()['mime'] == 'image/jpeg' and r_jpg.json()['width'] == 64

        # 非法 base64 -> 400
        assert client.post('/media/upload', headers=headers, json={
            'data_base64': '!!!not-base64!!!',
        }).status_code == 400

        # SVG / 非图片 -> 415
        assert client.post('/media/upload', headers=headers, json={
            'filename': 'evil.svg',
            'data_base64': base64.b64encode(svg_bytes).decode(),
            'mime': 'image/svg+xml',
        }).status_code == 415

        # 超过 20MB -> 413
        monkeypatch.setattr(media, 'MAX_GATEWAY_IMAGE_BYTES', 64)
        oversized = png_bytes + b'\x00' * 100
        assert client.post('/media/upload', headers=headers, json={
            'data_base64': base64.b64encode(oversized).decode(),
        }).status_code == 413
        monkeypatch.setattr(media, 'MAX_GATEWAY_IMAGE_BYTES', 20 * 1024 * 1024)

        # 2. GET /media/download: PNG & JPEG 正常，非法 key/路径穿越 400，SVG 415，绝不 mark_read
        r_dl_png = client.get(f'/media/download?msg_id=m_img_1&key=img_v3_png&chat_id={DM_ALICE}', headers=headers)
        assert r_dl_png.status_code == 200
        assert r_dl_png.content == png_bytes
        assert r_dl_png.headers['content-type'] == 'image/png'
        assert r_dl_png.headers['x-content-type-options'] == 'nosniff'
        assert r_dl_png.headers['x-image-key'] == 'img_v3_png'

        r_dl_jpg = client.get(f'/media/download?msg_id=m_img_2&key=img_v3_jpg&chat_id={DM_ALICE}', headers=headers)
        assert r_dl_jpg.status_code == 200 and r_dl_jpg.headers['content-type'] == 'image/jpeg'

        # 路径穿越与非法参数 -> 400
        for bad_q in (
            f'msg_id=m_img_1&key=../etc/passwd&chat_id={DM_ALICE}',
            f'msg_id=m_img_1&key=..&chat_id={DM_ALICE}',
            f'msg_id=../bad&key=img_v3_png&chat_id={DM_ALICE}',
            'msg_id=m_img_1&key=img_v3_png&chat_id=bad/chat',
        ):
            assert client.get(f'/media/download?{bad_q}', headers=headers).status_code == 400

        # SVG -> 415
        assert client.get(f'/media/download?msg_id=m_svg_1&key=img_v3_svg&chat_id={DM_ALICE}', headers=headers).status_code == 415

        # 3. POST /send 支持纯 image_key、图文 markdown+images，空内容 400
        assert client.post('/send', headers=headers, json={'chat_id': DM_ALICE, 'text': '   '}).status_code == 400

        r_s_img = client.post('/send', headers=headers, json={'chat_id': DM_ALICE, 'image_key': 'img_v3_up_1'})
        assert r_s_img.status_code == 200
        assert fake_client.sent[-1]['image_key'] == 'img_v3_up_1'

        r_s_mix = client.post('/send', headers=headers, json={
            'chat_id': DM_ALICE,
            'text': '说明\n![图](img_v3_up_1)',
            'images': {'img_v3_up_1': {'width': 48, 'height': 36}},
        })
        assert r_s_mix.status_code == 200
        assert fake_client.sent[-1]['markdown'] is True
        assert fake_client.sent[-1]['images'] == {'img_v3_up_1': {'width': 48, 'height': 36}}

        # 4. GET /history 与 GET /message 返回 image_keys 与带人名的 reactions
        img_msg = _msg('m_hist_img', GROUP_DEV, ALICE, '[富文本]\n看图\n[图片]', chat_type=2, position=1)
        img_msg['msg_type'] = 2
        img_msg['msg_type_name'] = 'POST'
        img_msg['content_data'] = {'_image_keys': ['img_v3_hist_1'], '_images': [{'key': 'img_v3_hist_1', 'width': 100, 'height': 80}]}
        img_msg['image_keys'] = ['img_v3_hist_1']
        asyncio.run(on_message(img_msg))

        # 事件流里的 message 事件也带 image_keys
        evs = client.get('/events/poll?since=0&timeout=0', headers=headers).json()['events']
        ev_img = next(e for e in evs if e['msg_id'] == 'm_hist_img')
        assert ev_img['image_keys'] == ['img_v3_hist_1']

        fake_client.reactions_by_msg['m_hist_img'] = [
            {'emoji_type': 'Yes', 'count': 1, 'user_ids': [LU]},
            {'emoji_type': 'Get', 'count': 1, 'user_ids': [ME]},
        ]
        r_hist = client.get(f'/history?chat_id={GROUP_DEV}&limit=10&remote=true', headers=headers)
        assert r_hist.status_code == 200
        msgs = r_hist.json()['messages']
        m_img_h = next(m for m in msgs if m['msg_id'] == 'm_hist_img')
        assert m_img_h['msg_type'] == 2 and m_img_h['msg_type_name'] == 'POST'
        assert m_img_h['position'] == 1
        assert m_img_h['image_keys'] == ['img_v3_hist_1']
        assert m_img_h['reactions'] == [
            {'emoji_type': 'Yes', 'count': 1, 'users': [{'user_id': LU, 'name': 'Carol'}]},
            {'emoji_type': 'Get', 'count': 1, 'users': [{'user_id': ME, 'name': 'Owner'}]},
        ]
        # remote=true 拉取但未存 sender_name 的消息也解析出真实人名
        m_rem_lu = next(m for m in msgs if m['msg_id'] == 'm_remote_lu')
        assert m_rem_lu['sender_name'] == 'Carol'

        r_one = client.get(f'/message?msg_id=m_hist_img&chat_id={GROUP_DEV}', headers=headers).json()
        assert r_one['found'] is True
        assert r_one['message']['image_keys'] == ['img_v3_hist_1']
        assert r_one['message']['reactions'][0]['users'][0]['name'] == 'Carol'

        # 5. POST /react 添加与取消
        r_add = client.post('/react', headers=headers, json={'msg_id': 'm_hist_img', 'emoji': 'Get'})
        assert r_add.status_code == 200 and r_add.json() == {'ok': True, 'msg_id': 'm_hist_img', 'emoji': 'Get', 'action': 'add'}
        assert fake_client.added_reactions == [('m_hist_img', 'Get')]

        r_del = client.post('/react', headers=headers, json={'msg_id': 'm_hist_img', 'emoji': 'Get', 'delete': True})
        assert r_del.status_code == 200 and r_del.json() == {'ok': True, 'msg_id': 'm_hist_img', 'emoji': 'Get', 'action': 'delete'}
        assert fake_client.deleted_reactions == [('m_hist_img', 'Get')]

        assert client.post('/react', headers=headers, json={'msg_id': 'm_hist_img', 'emoji': 'bad emoji!'}).status_code == 422

        assert fake_client.mark_read_calls == []

    # 6. 单元测试 media.upload_image_bytes / LarkClient.get_reactions / delete_reaction / get_user_names
    L = _lark_all()
    monkeypatch.setattr(media, '_post', lambda auth_arg, path, what, **kw: L.pan.PutFileResponse(key='img_v3_direct').SerializeToString())
    up = media.upload_image_bytes(SimpleNamespace(), png_bytes, filename='../dir/pic')
    assert up == {'image_key': 'img_v3_direct', 'width': 48, 'height': 36, 'size': len(png_bytes), 'mime': 'image/png'}

    dummy = object.__new__(LarkClient)
    dummy.auth = SimpleNamespace(user_id=ME)
    dummy._chatter_names = {}
    api_calls = []

    def fake_api(name, data):
        api_calls.append((name, data))
        if name == 'reactions.PullReactionsRequest':
            return {'messageReactions': [
                {'messageId': 'm1', 'reactions': [
                    {'type': 'Yes', 'count': 1, 'userIds': [LU]},
                    {'type': 'ZERO', 'count': 0, 'userIds': []},
                ]},
            ]}
        if name == 'chatters.PullChattersByIdsRequest':
            return {'chatters': {
                LU: {'name': 'Carol'},
                ME: {'internationalName': 'Owner'},
            }}
        return {}

    dummy.api = fake_api
    assert dummy.get_reactions(['m1', 'm2']) == {
        'm1': [{'emoji_type': 'Yes', 'count': 1, 'user_ids': [LU]}],
        'm2': [],
    }
    assert dummy.get_user_names([LU, ME]) == {LU: 'Carol', ME: 'Owner'}
    # 第二次命中缓存，不再调 API
    prev_len = len(api_calls)
    assert dummy.get_user_names([LU, ME]) == {LU: 'Carol', ME: 'Owner'}
    assert len(api_calls) == prev_len

    dummy.delete_reaction('m1', 'Get')
    assert api_calls[-1] == ('reactions.DeleteReactionRequest', {'messageId': 'm1', 'reactionType': 'Get'})

    st.close()


def test_realtime_push_reactions_others_on_own_vs_others_message(tmp_path, monkeypatch):
    import larkx.config as cfg_mod
    from larkx.proto import decoders, gateway as proto_gw

    monkeypatch.setattr(cfg_mod, 'DATA_DIR', tmp_path)
    st = Storage(url=f'sqlite:///{tmp_path / "rt_react.db"}')
    cfg = load_config({'agent_backend': 'none', 'mark_read': False, 'ack_reaction': False})
    fake_client = FakeGatewayClient()
    auth = SimpleNamespace(user_id=ME, account_id='default')

    rt = GatewayRuntime(account_id='default', cfg=cfg, start_listener=False)
    listener = Listener(account_id='default', agent=False, cfg=cfg, event_sink=rt._on_event_from_listener)
    listener.SELF_ECHO_WAIT = 0
    on_message = listener._build_runtime(fake_client, st, auth)
    rt.attach_mock(listener, fake_client, st, ME)

    app = create_gateway_app(token=TOKEN, runtime=rt)
    headers = {'Authorization': f'Bearer {TOKEN}'}

    with TestClient(app, base_url='http://127.0.0.1:8766') as client:
        # 自己发在群话题里的消息（本地 DB 命中）
        asyncio.run(on_message(_msg('m_my_topic', GROUP_DEV, ME, '方案已更新请确认', chat_type=2, anchor='root_100', position=10)))
        # 他人发的消息
        asyncio.run(on_message(_msg('m_alice_msg', GROUP_DEV, ALICE, '好的收到', chat_type=2, position=11)))
        # 自己发的另一条消息只在远程（测试 messages_by_ids 只读回退）
        fake_client.remote_messages['m_my_remote'] = _msg('m_my_remote', DM_ALICE, ME, '远端自己发的消息', chat_type=1, position=2)

        pb_cls = proto_gw.resolve_type('reactions.PushReactions')
        pb_obj = proto_gw.request_from_dict(pb_cls, {
            'messageReactions': [
                {'messageId': 'm_my_topic', 'reactions': [{'type': 'Yes', 'count': 1, 'userIds': [ALICE]}]},
                {'messageId': 'm_alice_msg', 'reactions': [{'type': 'OK', 'count': 1, 'userIds': [ME]}]},
            ],
            'reactionExtraInfos': {
                'm_my_topic': {'reactionChatterId': ALICE, 'type': 'Yes', 'isCancelled': False},
                'm_alice_msg': {'reactionChatterId': 'u_bob_004', 'type': 'HEART', 'isCancelled': False},
                'm_my_remote': {'reactionChatterId': ALICE, 'type': 'THUMBSUP', 'isCancelled': False},
                'm_missing': {'reactionChatterId': ALICE, 'type': 'OK', 'isCancelled': False},
            },
        })
        decoded = decoders.push_reactions(pb_obj.SerializeToString())
        by_mid = {d['msg_id']: d for d in decoded}
        assert by_mid['m_my_topic']['reactions'] == [{'emoji_type': 'Yes', 'count': 1, 'user_ids': [ALICE]}]

        for rev in decoded:
            asyncio.run(listener._on_reaction(rev))

        # 再次推送未知消息 m_missing，应命中 miss cache 不重复调 messages_by_ids
        asyncio.run(listener._on_reaction(by_mid['m_missing']))
        assert fake_client.messages_by_ids_calls.count(['m_missing']) == 1

        # 本人给他人消息点表情 -> is_own=True 且补充 chat_id
        pb_own = proto_gw.request_from_dict(pb_cls, {
            'reactionExtraInfos': {
                'm_alice_msg': {'reactionChatterId': ME, 'type': 'OK', 'isCancelled': False},
            },
        })
        for rev in decoders.push_reactions(pb_own.SerializeToString()):
            asyncio.run(listener._on_reaction(rev))

        evs = client.get('/events/poll?since=0&timeout=0', headers=headers).json()['events']
        react_evs = [e for e in evs if e.get('type') == 'reaction']
        assert len(react_evs) == 3

        r_local = next(e for e in react_evs if e['msg_id'] == 'm_my_topic')
        assert r_local['is_own'] is False and r_local['target_is_own'] is True
        assert r_local['sender_name'] == 'Alice' and r_local['reaction_type'] == 'Yes'
        assert r_local['chat_id'] == GROUP_DEV and r_local['anchor'] == 'root_100'
        assert r_local['chat_type'] == 2 and '方案已更新' in r_local['target_content']

        r_remote = next(e for e in react_evs if e['msg_id'] == 'm_my_remote')
        assert r_remote['is_own'] is False and r_remote['target_is_own'] is True
        assert r_remote['chat_id'] == DM_ALICE and r_remote['sender_name'] == 'Alice'

        r_own = next(e for e in react_evs if e['msg_id'] == 'm_alice_msg')
        assert r_own['is_own'] is True and r_own['chat_id'] == GROUP_DEV

        assert fake_client.mark_read_calls == []

    st.close()
