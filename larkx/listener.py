"""一个账号的常驻监听: WS 收消息 -> 入库 -> (可选)交给本地 coding agent。

`lark listen` 和 web 里的「启动账号」共用这一份。
"""
import asyncio
import sys
import tempfile
import time
from datetime import date, datetime, timedelta
from pathlib import Path

from loguru import logger

from . import accounts, memory, tasks
from .agent import AgentDispatcher, get_backend
from .agent.dispatcher import is_stale
from .auth import AuthExpired, LarkAuth
from .client import LarkClient
from .locks import FileLock
from .storage import Storage


class ListenerError(Exception):
    pass


class AccountLock(FileLock):
    """同一账号同一时间只允许一个进程监听(lark listen 和 lark web 之间也互斥),
    否则两条连接会把每条消息各回复一遍。"""

    def __init__(self, account_id: str):
        super().__init__(accounts.home_of(account_id) / 'listener.lock')


class UserLock(FileLock):
    """同一个飞书用户在本机只允许监听一处。AccountLock 按数据目录区分,换一个 LARKX_HOME
    (另一份数据目录、演示服务)就拦不住;这把锁放在系统临时目录,按区域 + user_id 区分。"""

    def __init__(self, region: str, user_id: str):
        super().__init__(Path(tempfile.gettempdir()) / 'larkx-locks' / f'{region}-{user_id}.lock')


class Listener:
    # idle -> starting -> connecting -> running <-> reconnecting
    # 终态: stopped(被取消) / login_required(凭证失效) / error
    ACTIVE = ('starting', 'connecting', 'running', 'reconnecting')
    CLOSED_WAIT = 2     # 服务端正常关闭 WS 后多久重连
    ERROR_WAIT = 10     # 异常断开后多久重连
    SELF_ECHO_WAIT = 3  # 等 lark send / reply_fn 把自己发的消息落库,再判断回显是不是用户亲手发的

    def __init__(self, account_id: str = None, agent: bool = True, cfg: dict = None, event_sink=None):
        self.account_id = accounts.normalize(account_id)
        self.agent = agent
        self.event_sink = event_sink
        self.cfg = cfg if cfg is not None else accounts.get_settings(self.account_id)
        self.log = logger.bind(account=self.account_id)
        self.state = 'idle'
        self.error = ''
        self.client = None
        self.dispatcher = None
        self.storage = None
        self.task = None
        self.locks = []
        self._background = None      # 定时任务、每日回顾、补收(跑在 client.loop 上)
        self._catchup_from = None    # 需要补收时,从这个时间点之后有动静的会话开始核对
        self._self_chat_id = ''

    @property
    def active(self) -> bool:
        return self.state in self.ACTIVE

    def stats(self) -> dict:
        return self.dispatcher.stats() if self.dispatcher else {'busy': 0, 'queued': 0}

    def _set(self, state: str, error: str = ''):
        self.state, self.error = state, error

    def apply_settings(self, new: dict):
        """运行中热更新设置。dispatcher / backend / on_message 共用同一个 cfg 字典,
        只做 update(不 clear),别的线程读到的永远是完整配置;换后端则替换 dispatcher.backend。"""
        old_backend = self.cfg.get('agent_backend')
        self.cfg.update(new)
        if self.dispatcher and new.get('agent_backend') != old_backend:
            self.dispatcher.backend = get_backend(storage=self.storage, cfg=self.cfg, account_id=self.account_id)
        self.log.info('设置已热更新' + (f',agent 后端 {old_backend} -> {new.get("agent_backend")}' if new.get('agent_backend') != old_backend else ''))

    async def run(self, auth: LarkAuth = None):
        """一直跑,直到被取消(stopped)或凭证失效(抛 AuthExpired)。"""
        self._set('starting')
        try:
            await self._run(auth)
        except asyncio.CancelledError:
            self._set('stopped')
            raise
        except AuthExpired as e:
            # 网络抖动导致校验失败不等于凭证失效,别让用户白白重新扫码
            transient = bool(auth and auth.transient_error)
            self._set('error' if transient else 'login_required', str(e))
            self.log.error(str(e))
            raise
        except Exception as e:
            self._set('error', str(e))
            self.log.error(f'监听异常退出: {e}')
            raise
        finally:
            await self._cleanup()

    async def _cleanup(self):
        if self._background and not self._background.done():
            self._background.cancel()
        if self.dispatcher and self.client and self.client._loop_started:
            try:
                fut = asyncio.run_coroutine_threadsafe(self.dispatcher.shutdown(), self.client.loop)
                await asyncio.wait_for(asyncio.wrap_future(fut), timeout=5)
            except Exception as e:
                self.log.debug(f'关闭 agent 队列失败: {e}')
        if self.client:
            self.client.close()
        if self.storage:
            self.storage.close()
        for lock in self.locks:
            lock.release()
        self.locks = []

    def review_now(self) -> str:
        """网页上点「立即回顾」(在线程里调,会等后台给出结果)。返回 'started' / 'busy' / 'empty';
        账号没在运行或没接 agent 时返回 ''。"""
        if not (self.active and self.dispatcher and self.client and self.client._loop_started):
            return ''
        return asyncio.run_coroutine_threadsafe(self._run_review(), self.client.loop).result(timeout=30)

    def _build_runtime(self, client, st, auth, backend=None):
        """装配 reply_fn / AgentDispatcher / on_message / on_reaction（同时供运行与离线集成测试复用）。"""
        cfg = self.cfg
        self.client, self.storage, self._auth = client, st, auth
        self._self_chat_id = (cfg.get('notify_chat_id') or accounts.read_meta(self.account_id).get('self_chat_id') or '').strip()

        async def resolve_self_chat() -> str:
            explicit = (cfg.get('notify_chat_id') or '').strip()
            if explicit:
                return explicit
            if self._self_chat_id:
                return self._self_chat_id
            if auth.user_id and hasattr(client, 'create_chat'):
                try:
                    cid = await asyncio.to_thread(client.create_chat, auth.user_id)
                    if cid:
                        self._self_chat_id = str(cid)
                        try:
                            accounts.update_meta(self.account_id, self_chat_id=self._self_chat_id)
                        except Exception:
                            pass
                        return self._self_chat_id
                except Exception as e:
                    self.log.warning(f'自动获取「和自己的会话」失败: {e}')
            return ''

        if self.agent:
            be = backend if backend is not None else get_backend(storage=st, cfg=cfg, account_id=self.account_id)

            async def reply_fn(chat_id, text, root_id=None, quote_id=None):
                msg_id = await asyncio.to_thread(client.send_msg, text, chat_id, root_id, quote_id)
                # 回执也要落库,否则在「和自己的会话」或其他会话里它的回显会被当成用户亲手发的
                if msg_id:
                    st.save_sent(msg_id, chat_id, text, auth.user_id, root_id=root_id)
                return msg_id

            self.dispatcher = AgentDispatcher(be, reply_fn, cfg=cfg, account_id=self.account_id, storage=st)
            self.dispatcher.denied = lambda msg: self._deny(msg, reply_fn)
            self.dispatcher.accepted = self._ack

        log = self.log
        name_cache = {}
        _reaction_miss_cache = set()

        async def resolve_sender_name(uid: str, cid: str) -> str:
            suid = str(uid or '')
            if not suid:
                return ''
            key = (suid, str(cid or ''))
            if key not in name_cache:
                try:
                    name_cache[key] = await asyncio.to_thread(client.get_user_name, suid, cid)
                except Exception:
                    name_cache[key] = None
            return name_cache.get(key) or ''

        async def resolve_reply_to(parent_id: str, cid: str, self_msg_id: str = '', cname: str = ''):
            pid = str(parent_id or '').strip()
            if not pid or pid == '0' or pid == str(self_msg_id or ''):
                return None
            try:
                rec = st.get_message_by_id(pid, cid)
                if rec is not None:
                    sname = rec.get('sender_name') or ''
                    sid = str(rec.get('sender_id') or '')
                    if not sname and sid:
                        sname = await resolve_sender_name(sid, rec.get('chat_id') or cid)
                    return {
                        'msg_id': pid,
                        'sender_id': sid,
                        'sender_name': sname or sid,
                        'content': rec.get('content') or '',
                        'msg_type_name': rec.get('msg_type_name') or '',
                        'create_time': int(rec.get('create_time') or 0),
                    }
                if not hasattr(client, 'messages_by_ids'):
                    return None
                fetched = await asyncio.to_thread(client.messages_by_ids, [pid])
                if not fetched:
                    return None
                pm = next((m for m in fetched if str(m.get('msg_id') or '') == pid), fetched[0])
                p_from = str(pm.get('from_id') or '')
                p_chat = str(pm.get('chat_id') or cid)
                p_sname = await resolve_sender_name(p_from, p_chat) if p_from else ''
                if pm.get('msg_id') and p_chat:
                    try:
                        st.save_message(
                            pm,
                            sender_name=p_sname,
                            chat_name=cname if p_chat == str(cid) else '',
                            direction='out' if p_from == str(auth.user_id) else 'in',
                        )
                    except Exception:
                        pass
                return {
                    'msg_id': str(pm.get('msg_id') or pid),
                    'sender_id': p_from,
                    'sender_name': p_sname or p_from,
                    'content': pm.get('content') or '',
                    'msg_type_name': pm.get('msg_type_name') or '',
                    'create_time': int(pm.get('create_time') or 0),
                }
            except Exception as e:
                log.debug(f'只读解析引用原消息 {pid} 失败(忽略): {e}')
                return None

        async def on_reaction(rev: dict):
            if not self.event_sink or not isinstance(rev, dict):
                return
            mid = str(rev.get('msg_id') or '')
            if not mid:
                return
            my_uid = str(auth.user_id or '')
            actor = str(rev.get('user_id') or '')
            active = [str(u) for u in (rev.get('active_user_ids') or ())]
            is_cancelled = bool(rev.get('is_cancelled'))
            reaction_type = str(rev.get('reaction_type') or '')
            is_own_react = bool(my_uid and ((actor and actor == my_uid) or (not actor and my_uid in active)))
            if is_own_react:
                rec = st.get_message_by_id(mid)
                ev_payload = {
                    'type': 'reaction',
                    'account_id': self.account_id,
                    'my_user_id': my_uid,
                    'msg_id': mid,
                    'from_id': actor or my_uid,
                    'reaction_type': reaction_type,
                    'is_own': True,
                    'is_cancelled': is_cancelled,
                }
                if rec is not None:
                    ev_payload['chat_id'] = str(rec.get('chat_id') or '')
                    ev_payload['anchor'] = str(rec.get('anchor') or '')
                    ev_payload['root_id'] = str(rec.get('root_id') or '')
            else:
                if not actor or not reaction_type:
                    return
                rec = st.get_message_by_id(mid)
                if rec is None and hasattr(client, 'messages_by_ids') and mid not in _reaction_miss_cache:
                    try:
                        fetched = await asyncio.to_thread(client.messages_by_ids, [mid])
                    except Exception:
                        fetched = []
                    if fetched:
                        pm = next((m for m in fetched if str(m.get('msg_id') or '') == mid), fetched[0])
                        p_from = str(pm.get('from_id') or '')
                        p_chat = str(pm.get('chat_id') or '')
                        p_sname = await resolve_sender_name(p_from, p_chat) if p_from else ''
                        p_dir = 'out' if (my_uid and p_from == my_uid) else 'in'
                        if pm.get('msg_id') and p_chat:
                            try:
                                st.save_message(pm, sender_name=p_sname, direction=p_dir)
                            except Exception:
                                pass
                        rec = {
                            'msg_id': str(pm.get('msg_id') or mid),
                            'chat_id': p_chat,
                            'chat_name': name_cache.get(p_chat) or (st.get_chat_name(p_chat) if p_chat else ''),
                            'chat_type': int(pm.get('chat_type') or 0),
                            'sender_id': p_from,
                            'sender_name': p_sname or p_from,
                            'direction': p_dir,
                            'anchor': str(pm.get('anchor') or ''),
                            'root_id': str(pm.get('root_id') or ''),
                            'content': str(pm.get('content') or ''),
                        }
                    else:
                        if len(_reaction_miss_cache) >= 500:
                            _reaction_miss_cache.clear()
                        _reaction_miss_cache.add(mid)
                if rec is None:
                    return
                target_is_own = bool(my_uid and (str(rec.get('sender_id') or '') == my_uid or rec.get('direction') == 'out'))
                if not target_is_own:
                    return
                rec_chat_id = str(rec.get('chat_id') or '')
                actor_name = await resolve_sender_name(actor, rec_chat_id)
                if not actor_name or actor_name == actor:
                    local_name = st.sender_names([actor]).get(actor) or ''
                    if local_name:
                        actor_name = local_name
                rec_chat_name = str(
                    rec.get('chat_name')
                    or name_cache.get(rec_chat_id)
                    or (st.get_chat_name(rec_chat_id) if rec_chat_id else '')
                    or ''
                )
                ev_payload = {
                    'type': 'reaction',
                    'account_id': self.account_id,
                    'my_user_id': my_uid,
                    'msg_id': mid,
                    'chat_id': rec_chat_id,
                    'chat_name': rec_chat_name,
                    'chat_type': int(rec.get('chat_type') or 0),
                    'anchor': str(rec.get('anchor') or ''),
                    'root_id': str(rec.get('root_id') or ''),
                    'from_id': actor,
                    'sender_name': actor_name or actor,
                    'reaction_type': reaction_type,
                    'is_own': False,
                    'target_is_own': True,
                    'target_content': str(rec.get('content') or '')[:200],
                    'is_cancelled': is_cancelled,
                }
            try:
                res = self.event_sink(ev_payload)
                if asyncio.iscoroutine(res):
                    await res
            except Exception as e:
                log.debug(f'推送表情事件失败: {e}')

        async def on_message(msg, catchup=False):
            """返回这条是不是第一次入库。catchup: 补收回来的,发送时间太久的只入库不交给 agent。"""
            chat_id = msg['chat_id']
            chat_type = msg.get('chat_type', 0)
            is_own = str(msg['from_id']) == str(auth.user_id)
            sender_key = (msg['from_id'], chat_id)
            if sender_key not in name_cache:
                name_cache[sender_key] = await asyncio.to_thread(client.get_user_name, msg['from_id'], chat_id)
            sender_name = name_cache.get(sender_key) or ''
            if chat_id not in name_cache:
                if chat_type in (2, 3):
                    name_cache[chat_id] = await asyncio.to_thread(client.get_group_name, chat_id)
                    if name_cache[chat_id]:
                        st.update_chat_name(chat_id, name_cache[chat_id], chat_type)
                elif chat_type == 1 and not is_own and sender_name:
                    name_cache[chat_id] = sender_name
                    st.update_chat_name(chat_id, sender_name, chat_type)
            chat_name = name_cache.get(chat_id) or ''

            is_self_chat_flag = False
            typed_by_owner = False
            typed_in_self_chat = False
            if is_own and (self.dispatcher or self.event_sink):
                if chat_type == 1:
                    is_self_chat_flag = await asyncio.to_thread(client.is_self_chat, chat_id)
                    if is_self_chat_flag and self._self_chat_id != str(chat_id):
                        self._self_chat_id = str(chat_id)
                        try:
                            accounts.update_meta(self.account_id, self_chat_id=self._self_chat_id)
                        except Exception:
                            pass
                raw_content = (msg.get('content') or '').strip()
                self_enabled = bool(self.event_sink) or bool((cfg.get('triggers') or {}).get('self_chat_enabled'))
                is_cmd_like = bool(self.event_sink and raw_content.startswith('/'))
                need_echo_check = (is_self_chat_flag and self_enabled) or is_cmd_like
                if need_echo_check:
                    # agent / gateway 的回复会按服务端 id 先落库;等落完,库里没有的才是用户亲手发的。
                    # 这一步挡的是死循环: 代发/通知回显回来不能再触发命令或 /ai
                    if self.SELF_ECHO_WAIT > 0:
                        await asyncio.sleep(self.SELF_ECHO_WAIT)
                    typed_by_owner = not st.message_exists(msg['msg_id'], chat_id)
                    typed_in_self_chat = typed_by_owner and is_self_chat_flag

            saved = st.save_message(msg, sender_name=sender_name, chat_name=chat_name,
                                    direction='out' if is_own else 'in')
            if saved:
                where = chat_name or chat_id
                content = msg['content'] or ''
                shown = content[:80] + ('…' if len(content) > 80 else '')
                line = f"[{where}] {sender_name or msg['from_id']}: {shown}"
                if is_own and sys.stderr.isatty():
                    line = f'\x1b[36m{line}\x1b[0m'
                log.info(line)
                # 补收回来的旧消息只入库: 不标已读(对方会看到已读回执),也不交给 agent
                stale = catchup and is_stale(msg)
                if cfg.get('mark_read') and not is_own and msg.get('position') and not stale:
                    await asyncio.to_thread(client.mark_read, chat_id, msg['position'], [msg['msg_id']])
                is_bot_sender = False
                if not is_own and (self.dispatcher or self.event_sink) and cfg.get('triage_ignore_bots', True):
                    try:
                        is_bot_sender = await asyncio.to_thread(client.is_bot, msg['from_id'])
                    except Exception:
                        is_bot_sender = False
                if self.event_sink:
                    reply_to = None
                    if not stale and msg.get('parent_id'):
                        reply_to = await resolve_reply_to(
                            str(msg.get('parent_id') or ''),
                            str(chat_id),
                            self_msg_id=str(msg.get('msg_id') or ''),
                            cname=chat_name,
                        )
                    ev_payload = {
                        'type': 'message',
                        'account_id': self.account_id,
                        'my_user_id': str(auth.user_id or ''),
                        'chat_id': str(chat_id),
                        'chat_name': chat_name,
                        'chat_type': chat_type,
                        'chat_type_name': msg.get('chat_type_name') or {1: 'P2P', 2: 'GROUP', 3: 'TOPIC_GROUP'}.get(chat_type, 'UNKNOWN'),
                        'msg_id': str(msg.get('msg_id') or ''),
                        'anchor': str(msg.get('anchor') or ''),
                        'root_id': str(msg.get('root_id') or ''),
                        'parent_id': str(msg.get('parent_id') or ''),
                        'reply_to': reply_to,
                        'from_id': str(msg.get('from_id') or ''),
                        'sender_name': sender_name,
                        'msg_type': msg.get('msg_type', 0),
                        'msg_type_name': msg.get('msg_type_name') or '',
                        'content': msg.get('content') or '',
                        'image_keys': list(msg.get('image_keys') or ()),
                        'at_me': bool(msg.get('at_me')),
                        'position': int(msg.get('position') or 0),
                        'create_time': int(msg.get('create_time') or 0),
                        'is_own': is_own,
                        'is_self_chat': is_self_chat_flag,
                        'typed_by_owner': typed_by_owner,
                        'is_bot': is_bot_sender,
                        'stale': bool(stale),
                    }
                    try:
                        res = self.event_sink(ev_payload)
                        if asyncio.iscoroutine(res):
                            await res
                    except Exception as e:
                        log.warning(f'推送网关事件失败: {e}')
                if self.dispatcher and not stale:
                    await self.dispatcher.submit(
                        msg,
                        chat_name=chat_name,
                        sender_name=sender_name,
                        my_user_id=auth.user_id,
                        self_chat=typed_in_self_chat,
                    )
            return saved

        self._on_message = on_message
        self._on_reaction = on_reaction
        return on_message

    async def _run(self, auth: LarkAuth = None):
        lock = AccountLock(self.account_id)
        if not lock.acquire():
            raise ListenerError('该账号已在其他进程中运行（lark listen 或 lark web），同时运行会重复回复。请先停止另一处。')
        self.locks.append(lock)
        if auth is None:
            auth = LarkAuth(self.account_id)
        client = await asyncio.to_thread(LarkClient, auth)
        st = Storage(account_id=self.account_id)
        if self.agent and (not auth.user_id):
            await asyncio.to_thread(auth._fetch_profile)
            auth.save()
        if self.agent and (not auth.user_id):
            raise ListenerError('无法确定当前账号 user_id,--agent 存在自回环风险,已拒绝启动。请先 lark auth check 确认凭证有效。')
        if auth.user_id:
            region = getattr(getattr(auth, 'region', None), 'name', '') or 'feishu'
            user_lock = UserLock(region, str(auth.user_id))
            if not user_lock.acquire():
                raise ListenerError('这个飞书账号已在本机其他地方运行（另一个数据目录或演示服务），同时运行会重复回复。请先停止另一处。')
            self.locks.append(user_lock)

        on_message = self._build_runtime(client, st, auth)
        log = self.log

        # 上次停止前最后一条消息之后的都要补收一遍(最多往前 1 天);库里还没有消息的新账号不补
        last = st.latest_message_time()
        self._catchup_from = max(last, time.time() - 86400) if last else None
        client._ensure_loop()
        self._background = asyncio.run_coroutine_threadsafe(self._background_loop(), client.loop)
        down_at = None

        def connected():
            self._set('running')
            if down_at is not None and self._catchup_from is None:
                self._catchup_from = down_at

        while True:
            self._set('connecting' if self.state != 'reconnecting' else 'reconnecting', self.error)
            reason = ''
            try:
                await client.connect_websocket(on_message, on_connected=connected, on_reaction=self._on_reaction)
                reason, wait = 'WS 被服务端关闭', self.CLOSED_WAIT
            except AuthExpired:
                raise
            except Exception as e:
                reason, wait = f'WS 断开: {e}', self.ERROR_WAIT
            down_at = down_at if self.state == 'reconnecting' else time.time()
            self._set('reconnecting', reason)
            log.warning(f'{reason},{wait}s 后重连')
            await asyncio.sleep(wait)

    # ---- 后台:补收、定时任务、每日回顾(都跑在 client.loop 上,和 dispatcher 同一个循环) ----
    TICK = 10
    CATCHUP_EVERY = 900        # 兜底:每 15 分钟核对一次,补上长连接漏推的
    CATCHUP_MAX = 500          # 每轮最多补拉多少条
    CATCHUP_PER_CHAT = 200     # 每个会话最多补最近这么多条
    CATCHUP_SLACK = 300        # 本机和服务端的时钟可能差一点,定起点时往前多留 5 分钟

    async def _background_loop(self):
        if self.dispatcher:
            try:
                await self.dispatcher.restore()
            except Exception as e:
                self.log.warning(f'恢复上次没处理完的消息失败: {e}')
        last_check = time.time()
        while True:
            await asyncio.sleep(self.TICK)
            try:
                if self._catchup_from is not None and self.state == 'running':
                    since, self._catchup_from = self._catchup_from, None
                    await self._catch_up(since)
                    last_check = time.time()
                elif time.time() - last_check >= self.CATCHUP_EVERY and self.state == 'running':
                    await self._catch_up(last_check - 60)
                    last_check = time.time()
                if self.dispatcher:
                    await self._run_due_tasks()
                    await self._maybe_review()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.log.warning(f'后台任务出错: {e}')

    async def _catch_up(self, since: float):
        """核对 since 之后有更新的会话,把 WS 没推到的消息拉回来入库(太久以前的只入库不回复)。
        每个会话从 since 之前本地最后一条往后数,只拉本地缺的 position。"""
        st, client = self.storage, self.client
        chats = await asyncio.to_thread(client.feed_chats, since - 60)
        if not chats:
            return
        latest = await asyncio.to_thread(client.last_positions, chats)
        todo = []
        for chat_id, server_pos in latest.items():
            base, have = st.catchup_range(chat_id, since - self.CATCHUP_SLACK)
            # 本地没有更早记录的会话(断线期间新出现的)只补最近几条
            start = max(base + 1 if base else server_pos - 19, server_pos - self.CATCHUP_PER_CHAT + 1, 1)
            missing = [p for p in range(start, server_pos + 1) if p not in have]
            if missing:
                todo.append((chat_id, missing))
        budget, got = self.CATCHUP_MAX, 0
        for chat_id, missing in sorted(todo, key=lambda t: len(t[1])):
            missing = missing[-budget:]
            for i in range(0, len(missing), 50):
                msgs = await asyncio.to_thread(client.pull_history, chat_id, missing[i:i + 50])
                for m in msgs:
                    if m.get('from_id') and await self._on_message(m, catchup=True):
                        got += 1
            budget -= len(missing)
            if budget <= 0:
                break
        if got:
            self.log.info(f'补收到 {got} 条长连接没推送的消息')

    async def _run_due_tasks(self):
        now = datetime.now()
        for task in self.storage.task_list():
            verdict = tasks.due(task, now)
            if verdict == 'expire':
                self.storage.task_remove(task.id)
                self.log.info(f'定时任务 #{task.id} 已过期超过 1 小时,不再执行: {task.content[:40]}')
            elif verdict == 'run':
                if task.kind == 'daily':
                    self.storage.task_reschedule(task.id, int(tasks.next_daily(task.daily_at, now).timestamp()))
                else:
                    self.storage.task_remove(task.id)
                self.log.info(f'定时任务 #{task.id} 到点: {task.content[:40]}')
                await self.dispatcher.enqueue_task(task)

    async def _maybe_review(self):
        """每日回顾:到了设定的时间、一小时内、今天还没做过。账号那会儿没在运行就跳过,不补。"""
        at = self.cfg.get('memory_review_at') or ''
        if not (self.cfg.get('memory_enabled') and at):
            return
        try:
            due_at = datetime.combine(date.today(), datetime.strptime(at, '%H:%M').time())
        except ValueError:
            return
        now = datetime.now()
        state = accounts.read_meta(self.account_id).get('memory_review_last') or ''
        if due_at <= now < due_at + timedelta(hours=1) and state != date.today().isoformat():
            accounts.update_meta(self.account_id, memory_review_last=date.today().isoformat())
            await self._run_review()

    async def _run_review(self) -> str:
        transcript = memory.review_transcript(self.storage, int(time.time()) - 86400, self._auth.user_id)
        if not transcript:
            self.log.info('每日回顾: 最近 24 小时没有聊天,跳过')
            return 'empty'
        if not await self.dispatcher.enqueue_review(transcript):
            self.log.info('每日回顾: 上一次还没结束,这次跳过')
            return 'busy'
        self.log.info('开始每日回顾,整理长期记忆')
        return 'started'

    async def _deny(self, msg: dict, reply_fn):
        """名单外的人触发了 agent:回一句设置好的话。上一条刚回过同样的话就不再回,免得和对方的自动回复来回刷。"""
        text = (self.cfg.get('deny_reply') or '').strip()
        chat_id = str(msg['chat_id'])
        if not text or self.storage.last_out_content(chat_id) == text:
            return
        anchor = msg.get('anchor') or ''
        await reply_fn(chat_id, text, anchor or None, None if anchor else msg.get('msg_id'))

    def _ack(self, msg: dict):
        """收到要处理的消息先点个 👌。注意:点在别人的消息上,那条消息会变成已读。"""
        if not (self.cfg.get('ack_reaction') and msg.get('msg_id')):
            return

        async def go():
            try:
                await asyncio.to_thread(self.client.add_reaction, msg['msg_id'])
            except Exception as e:
                self.log.debug(f'点 👌 失败: {e}')
        asyncio.ensure_future(go())
