"""极简飞书传输网关（仅监听 127.0.0.1，Bearer Token 鉴权，零大模型推理）。

职责边界：
- 仅负责维护飞书网页版 WebSocket 长连接、本地缓存与凭据保管（~/.larkx/ 严格留在本机）
- 严格遵循 LARKX_MARK_READ=false（绝不自动标已读）
- 提供受鉴权的本机 HTTP/SSE 桥接 API，供本机或远端大脑（如经 SSH 隧道连接）调用：
  - GET  /health         健康检查与连接状态（绝不返回任何飞书凭证/cookie）
  - GET  /events         SSE 实时消息流（支持 ?since=&boot_id= 断点续传与心跳）
  - GET  /events/poll    长轮询拉取新事件（SSE 断线兜底）
  - POST /send           发送消息（自动落本地库防回显环；支持 target="self_chat"）
  - POST /self-chat      解析并返回「和自己的会话」chat_id
  - GET  /history        读取会话历史（本地 SQLite，可选 remote=true 只读补拉）
  - POST /notify/macos   安全触发 macOS 原生弹窗通知（osascript on run argv）
"""
import asyncio
import base64
import binascii
import hmac
import json
import os
import re
import secrets
import shutil
import sys
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal, Optional

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from loguru import logger
from pydantic import BaseModel, Field, field_validator

from . import accounts, media
from .auth import AuthExpired, LarkAuth
from .config import DATA_DIR
from .listener import Listener
from .storage import Storage, extract_stored_image_keys
from .web.app import LOOPBACK_NAMES, _host_only, is_loopback

_SAFE_ID_RE = re.compile(r'^[A-Za-z0-9_\-]{1,64}$')


class MediaTooLargeError(ValueError):
    pass

_APPLESCRIPT_NOTIFY = (
    'on run argv\n'
    '  display notification (item 1 of argv) with title (item 2 of argv) subtitle (item 3 of argv)\n'
    'end run'
)


def default_token_path(account_id: str = None) -> Path:
    return accounts.home_of(account_id) / 'gateway.token'


def ensure_gateway_token(explicit: str = None, account_id: str = None) -> str:
    """优先级：显式参数 > LARKX_GATEWAY_TOKEN > ~/.larkx/gateway.token（不存在则自动 0600 生成）。"""
    tok = (explicit or os.environ.get('LARKX_GATEWAY_TOKEN') or '').strip()
    if tok:
        return tok
    path = default_token_path(account_id)
    if path.is_file():
        saved = path.read_text(encoding='utf-8').strip()
        if saved:
            return saved
    path.parent.mkdir(parents=True, exist_ok=True)
    tok = secrets.token_hex(32)
    tmp = path.with_suffix('.token.tmp')
    tmp.write_text(tok + '\n', encoding='utf-8')
    try:
        os.chmod(tmp, 0o600)
    except OSError:
        pass
    os.replace(tmp, path)
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass
    return tok


class EventHub:
    """线程/协程安全的有界事件环形缓冲 + 订阅推送器。"""

    def __init__(self, maxlen: int = 2000):
        self.boot_id = uuid.uuid4().hex
        self.seq = 0
        self.buffer = deque(maxlen=maxlen)
        self._waiters = set()

    def publish(self, event: dict) -> dict:
        self.seq += 1
        item = {'seq': self.seq, 'boot_id': self.boot_id, 'ts': time.time(), **event}
        self.buffer.append(item)
        for ev in list(self._waiters):
            ev.set()
        return item

    def since(self, seq: int = 0, boot_id: str = '', limit: int = 200) -> list:
        effective = 0 if (boot_id and boot_id != self.boot_id) else int(seq or 0)
        items = [e for e in self.buffer if e['seq'] > effective]
        return items[:max(1, min(int(limit or 200), 500))]

    async def wait_for_new(self, seq: int = 0, boot_id: str = '', timeout: float = 25.0, limit: int = 200) -> list:
        items = self.since(seq, boot_id, limit=limit)
        if items or timeout <= 0:
            return items
        ev = asyncio.Event()
        self._waiters.add(ev)
        try:
            # 注册后再复查一次防竞态
            items = self.since(seq, boot_id, limit=limit)
            if items:
                return items
            try:
                await asyncio.wait_for(ev.wait(), timeout=timeout)
            except asyncio.TimeoutError:
                return []
            return self.since(seq, boot_id, limit=limit)
        finally:
            self._waiters.discard(ev)


class MentionIn(BaseModel):
    user_id: str = Field(..., min_length=1, max_length=64, pattern=r"^\d+$")
    name: str = Field(..., min_length=1, max_length=128)

    @field_validator("user_id", "name", mode="before")
    @classmethod
    def _strip_text(cls, v):
        return v.strip() if isinstance(v, str) else v


class GatewaySendIn(BaseModel):
    chat_id: str = Field("", max_length=64)
    target: Literal["chat", "self_chat"] = "chat"
    text: str = Field("", max_length=10000)
    image_key: Optional[str] = Field(None, max_length=200)
    images: dict[str, dict] = Field(default_factory=dict)
    root_id: Optional[str] = Field(None, max_length=64)
    quote_id: Optional[str] = Field(None, max_length=64)
    markdown: bool = False
    mark_agent_sent: bool = True
    mentions: list[MentionIn] = Field(default_factory=list, max_length=50)

    @field_validator("mentions", mode="before")
    @classmethod
    def _none_mentions_as_empty(cls, v):
        return [] if v is None else v

    @field_validator("images", mode="before")
    @classmethod
    def _none_images_as_empty(cls, v):
        return {} if v is None else v


class MediaUploadIn(BaseModel):
    filename: str = Field('image.png', max_length=255)
    data_base64: str = Field(..., min_length=1)
    mime: str = Field('', max_length=100)


class GatewayReactIn(BaseModel):
    msg_id: str = Field(..., min_length=1, max_length=64)
    emoji: str = Field(..., min_length=1, max_length=64, pattern=r'^[A-Za-z0-9_+\-]+$')
    delete: bool = False

class MacOSNotifyIn(BaseModel):
    title: str = Field(..., min_length=1, max_length=120)
    subtitle: str = Field('', max_length=120)
    body: str = Field(..., min_length=1, max_length=500)


class CheckHandledIn(BaseModel):
    chat_id: str = Field(..., min_length=1, max_length=64)
    msg_ids: list[str] = Field(default_factory=list, max_length=100)
    anchor: str = Field('', max_length=64)
    max_position: int = Field(0, ge=0)
    max_create_time: int = Field(0, ge=0)
    check_read: bool = True
    check_reply: bool = True
    check_reaction: bool = True


class GatewayRuntime:
    """管理单个账号的极简飞书传输网关运行时（不启动本地大模型推理）。"""

    def __init__(self, account_id: str = None, cfg: dict = None, *, start_listener: bool = True,
                 wait_login: bool = True, subprocess_exec=None, platform: str = None):
        self.account_id = accounts.normalize(account_id)
        base_cfg = dict(cfg if cfg is not None else accounts.get_settings(self.account_id))
        # 传输网关模式强制不跑本地推理
        base_cfg['agent_backend'] = 'none'
        self.cfg = base_cfg
        self.start_listener = start_listener
        self.wait_login = wait_login
        self.hub = EventHub()
        self.listener: Optional[Listener] = None
        self._task: Optional[asyncio.Task] = None
        self._storage: Optional[Storage] = None
        self._client = None
        self._user_id = ''
        self._self_chat_id = (self.cfg.get('notify_chat_id') or accounts.read_meta(self.account_id).get('self_chat_id') or '').strip()
        self._state = 'idle'
        self._error = ''
        self._subprocess_exec = subprocess_exec or asyncio.create_subprocess_exec
        self._platform = platform or sys.platform
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self.log = logger.bind(account=self.account_id)

    def attach_mock(self, listener: Listener, client, storage: Storage, user_id: str):
        """供离线自动化测试挂载 mock 飞书客户端与 Listener（零网络）。"""
        self.listener = listener
        self._client = client
        self._storage = storage
        self._user_id = str(user_id)
        self._state = 'running'
        self._error = ''

    def _on_event_from_listener(self, payload: dict):
        """Listener 在 client.loop 线程回调事件，安全桥接到网关主事件循环。"""
        if payload.get('is_self_chat') and payload.get('chat_id'):
            self._self_chat_id = str(payload['chat_id'])
        if self._loop and self._loop.is_running():
            self._loop.call_soon_threadsafe(self.hub.publish, payload)
        else:
            self.hub.publish(payload)

    async def start(self):
        self._loop = asyncio.get_running_loop()
        if not self.start_listener:
            self._state = 'gateway_ready'
            return
        self._task = asyncio.create_task(self._supervise_listener())

    async def stop(self):
        if self._task and not self._task.done():
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        self._task = None
        if self._storage and (not self.listener or self.listener.storage is not self._storage):
            self._storage.close()
            self._storage = None

    async def _supervise_listener(self):
        while True:
            auth = LarkAuth(self.account_id)
            if not auth.cookies:
                self._state = 'no_login'
                self._error = '尚未扫码登录飞书（请在 Mac 运行 .venv/bin/lark auth qr）'
                if not self.wait_login:
                    return
                await asyncio.sleep(5)
                continue
            self._user_id = auth.user_id or self._user_id
            self.listener = Listener(
                self.account_id,
                agent=False,
                cfg=self.cfg,
                event_sink=self._on_event_from_listener,
            )
            self._state = 'connecting'
            self._error = ''
            try:
                await self.listener.run(auth)
            except asyncio.CancelledError:
                self._state = 'stopped'
                raise
            except AuthExpired as e:
                self._state = 'login_required'
                self._error = str(e)
                if not self.wait_login:
                    return
                await asyncio.sleep(10)
            except Exception as e:
                self._state = 'error'
                self._error = str(e)
                self.log.error(f'网关监听异常，5 秒后重试: {e}')
                await asyncio.sleep(5)

    def _active_client(self):
        if self._client is not None:
            return self._client
        if self.listener and self.listener.client is not None:
            return self.listener.client
        return None

    def _active_storage(self) -> Storage:
        if self._storage is not None:
            return self._storage
        if self.listener and self.listener.storage is not None:
            return self.listener.storage
        self._storage = Storage(account_id=self.account_id)
        return self._storage

    def _active_user_id(self) -> str:
        if self._user_id:
            return self._user_id
        if self.listener and getattr(self.listener, '_auth', None) and self.listener._auth.user_id:
            return str(self.listener._auth.user_id)
        try:
            return str(LarkAuth(self.account_id).user_id or '')
        except Exception:
            return ''

    def health(self) -> dict:
        state = self.listener.state if self.listener is not None else self._state
        error = self.listener.error if (self.listener is not None and self.listener.error) else self._error
        try:
            auth = LarkAuth(self.account_id)
            region = auth.region.name
            has_creds = bool(auth.cookies)
        except Exception:
            region = self.cfg.get('region', 'feishu')
            has_creds = False
        return {
            'ok': True,
            'mode': 'gateway',
            'account_id': self.account_id,
            'boot_id': self.hub.boot_id,
            'state': state,
            'error': error,
            'has_credentials': has_creds or bool(self._client),
            'user_id': self._active_user_id(),
            'region': region,
            'mark_read': bool(self.cfg.get('mark_read', False)),
            'agent_backend': 'none',
            'last_seq': self.hub.seq,
            'self_chat_id': self._self_chat_id,
            'server_time': time.time(),
        }

    async def resolve_self_chat(self) -> str:
        explicit = (self.cfg.get('notify_chat_id') or '').strip()
        if explicit:
            return explicit
        if self._self_chat_id:
            return self._self_chat_id
        if self.listener and getattr(self.listener, '_self_chat_id', ''):
            self._self_chat_id = str(self.listener._self_chat_id)
            return self._self_chat_id
        client = self._active_client()
        uid = self._active_user_id()
        if client and uid and hasattr(client, 'create_chat'):
            cid = await asyncio.to_thread(client.create_chat, uid)
            if cid:
                self._self_chat_id = str(cid)
                try:
                    accounts.update_meta(self.account_id, self_chat_id=self._self_chat_id)
                except Exception:
                    pass
                return self._self_chat_id
        return ''

    async def send(self, req: GatewaySendIn) -> dict:
        client = self._active_client()
        if client is None:
            raise RuntimeError('飞书客户端未就绪（请先在 Mac 完成扫码登录并等待长连接建立）')
        text_stripped = (req.text or '').strip()
        img_key = (req.image_key or '').strip()
        if not text_stripped and not img_key:
            raise ValueError('消息正文和 image_key 不能同时为空')
        if img_key and (not media._KEY.fullmatch(img_key) or '..' in img_key or img_key in ('.', '..')):
            raise ValueError('非法的 image_key')
        chat_id = (req.chat_id or '').strip()
        if req.target == 'self_chat' or chat_id == 'self':
            chat_id = await self.resolve_self_chat()
            if not chat_id:
                raise ValueError('无法解析「和自己的会话」chat_id（可先在飞书给自己发一条消息或设置 LARKX_NOTIFY_CHAT_ID）')
        if not chat_id:
            raise ValueError('必须提供 chat_id 或设置 target="self_chat"')

        st = self._active_storage()
        uid = self._active_user_id()
        if img_key and not text_stripped:
            msg_id = await asyncio.to_thread(
                client.send,
                chat_id,
                image_key=img_key,
                root_id=req.root_id or None,
                quote_id=req.quote_id or None,
            )
            if not msg_id:
                raise RuntimeError('飞书消息发送失败，服务端未返回 msg_id')
            st.save_sent(
                str(msg_id),
                chat_id,
                f'[图片] imageKey={img_key}',
                uid,
                root_id=req.root_id or None,
                msg_type=5,
                msg_type_name='IMAGE',
                content_data={'_image_keys': [img_key]},
            )
        else:
            mentions = [{"user_id": m.user_id, "name": m.name} for m in (req.mentions or ())]
            use_markdown = bool(req.markdown or req.images)
            if req.images:
                msg_id = await asyncio.to_thread(
                    client.send_msg,
                    req.text,
                    chat_id,
                    req.root_id or None,
                    req.quote_id or None,
                    use_markdown,
                    mentions or None,
                    images=req.images,
                )
            else:
                msg_id = await asyncio.to_thread(
                    client.send_msg,
                    req.text,
                    chat_id,
                    req.root_id or None,
                    req.quote_id or None,
                    use_markdown,
                    mentions or None,
                )
            if not msg_id:
                raise RuntimeError('飞书消息发送失败，服务端未返回 msg_id')
            if use_markdown and req.images:
                st.save_sent(
                    str(msg_id),
                    chat_id,
                    req.text,
                    uid,
                    root_id=req.root_id or None,
                    msg_type=2,
                    msg_type_name="POST",
                    content_data={"_image_keys": list(req.images.keys())},
                )
            else:
                st.save_sent(str(msg_id), chat_id, req.text, uid, root_id=req.root_id or None)
        if req.mark_agent_sent:
            st.mark_agent_sent(str(msg_id), chat_id)
        return {'ok': True, 'msg_id': str(msg_id), 'chat_id': chat_id}

    async def upload_media(self, req: MediaUploadIn) -> dict:
        client = self._active_client()
        if client is None:
            raise RuntimeError('飞书客户端未就绪（请先在 Mac 完成扫码登录并等待长连接建立）')
        b64 = (req.data_base64 or '').strip()
        max_b64 = int(media.MAX_GATEWAY_IMAGE_BYTES * 4 / 3) + 1024
        if len(b64) > max_b64:
            raise MediaTooLargeError('图片超过 20MB 上限')
        try:
            raw = base64.b64decode(b64, validate=True)
        except (binascii.Error, ValueError) as e:
            raise ValueError(f'无效的 base64 数据: {e}') from e
        if not raw:
            raise ValueError('图片内容不能为空')
        if len(raw) > media.MAX_GATEWAY_IMAGE_BYTES:
            raise MediaTooLargeError('图片超过 20MB 上限')
        _, real_mime = media.sniff_image_format(raw, req.mime)
        if not real_mime:
            raise TypeError('仅支持上传 PNG/JPEG/WebP/GIF 图片')
        if hasattr(client, 'upload_image_bytes'):
            res = await asyncio.to_thread(client.upload_image_bytes, raw, req.filename, req.mime)
        else:
            if not getattr(client, 'auth', None):
                raise RuntimeError('飞书客户端缺少登录凭证')
            res = await asyncio.to_thread(media.upload_image_bytes, client.auth, raw, filename=req.filename, mime=req.mime)
        return {'ok': True, **res}

    async def download_media(self, msg_id: str, key: str, chat_id: str) -> tuple[bytes, str]:
        client = self._active_client()
        if client is None:
            raise RuntimeError('飞书客户端未就绪（请先在 Mac 完成扫码登录并等待长连接建立）')
        mid = str(msg_id or '').strip()
        cid = str(chat_id or '').strip()
        k = str(key or '').strip()
        if not _SAFE_ID_RE.fullmatch(mid):
            raise ValueError('非法的 msg_id')
        if not _SAFE_ID_RE.fullmatch(cid):
            raise ValueError('非法的 chat_id')
        if not media._KEY.fullmatch(k) or '..' in k or k in ('.', '..') or '/' in k or '\\' in k:
            raise ValueError('非法的图片 key')
        try:
            if hasattr(client, 'download_image_by_key'):
                data, content_type = await asyncio.to_thread(client.download_image_by_key, mid, k, cid)
            else:
                if not getattr(client, 'auth', None):
                    raise RuntimeError('飞书客户端缺少登录凭证')
                data, content_type = await asyncio.to_thread(media.download_image_by_key, client.auth, mid, k, cid)
        except ValueError as e:
            if '过大' in str(e):
                raise MediaTooLargeError('图片超过 20MB 上限') from e
            raise
        except media.requests.RequestException as e:
            raise RuntimeError(f'下载图片失败: {e}') from e
        if len(data or b'') > media.MAX_GATEWAY_IMAGE_BYTES:
            raise MediaTooLargeError('图片超过 20MB 上限')
        _, real_mime = media.sniff_image_format(data, content_type)
        if not real_mime:
            raise TypeError('目标资源不是有效的 PNG/JPEG/WebP/GIF 图片')
        return (data, real_mime)

    async def react(self, req: GatewayReactIn) -> dict:
        client = self._active_client()
        if client is None:
            raise RuntimeError('飞书客户端未就绪（请先在 Mac 完成扫码登录并等待长连接建立）')
        if req.delete:
            if not hasattr(client, 'delete_reaction'):
                raise RuntimeError('当前客户端不支持取消表情回应')
            await asyncio.to_thread(client.delete_reaction, req.msg_id, req.emoji)
        else:
            if not hasattr(client, 'add_reaction'):
                raise RuntimeError('当前客户端不支持添加表情回应')
            await asyncio.to_thread(client.add_reaction, req.msg_id, req.emoji)
        return {'ok': True, 'msg_id': req.msg_id, 'emoji': req.emoji, 'action': 'delete' if req.delete else 'add'}

    async def _enrich_reactions(self, items: list[dict], chat_id: str = '') -> None:
        for it in items:
            it['reactions'] = []
        msg_ids = [str(it['msg_id']) for it in items if it.get('msg_id')]
        client = self._active_client()
        if not (client is not None and hasattr(client, 'get_reactions') and msg_ids):
            return
        try:
            rx_map = await asyncio.to_thread(client.get_reactions, msg_ids)
        except Exception as e:
            self.log.debug(f'只读拉取消息表情回应失败(fail-open): {e}')
            return
        if not isinstance(rx_map, dict):
            return
        all_uids = []
        seen_u = set()
        for rlist in rx_map.values():
            for r in (rlist or ()):
                for u in (r.get('user_ids') or ()):
                    su = str(u)
                    if su and su not in seen_u:
                        seen_u.add(su)
                        all_uids.append(su)
        st = self._active_storage()
        names = st.sender_names(all_uids) if all_uids else {}
        missing = [u for u in all_uids if u not in names]
        if missing and hasattr(client, 'get_user_names'):
            try:
                fetched_names = await asyncio.to_thread(client.get_user_names, missing)
                if isinstance(fetched_names, dict):
                    for k, v in fetched_names.items():
                        if v and str(v) != str(k):
                            names[str(k)] = str(v)
            except Exception as e:
                self.log.debug(f'批量解析表情用户名失败(fail-open): {e}')
        still_missing = [u for u in missing if u not in names]
        if still_missing and chat_id and hasattr(client, 'get_user_name'):
            for u in still_missing:
                try:
                    nm = await asyncio.to_thread(client.get_user_name, u, chat_id)
                    if nm and str(nm) != u:
                        names[u] = str(nm)
                except Exception:
                    pass
        for it in items:
            mid = str(it.get('msg_id') or '')
            rlist = rx_map.get(mid) or []
            formatted = []
            for r in rlist:
                emoji = str(r.get('emoji_type') or '')
                if not emoji:
                    continue
                uids = [str(u) for u in (r.get('user_ids') or ()) if u]
                cnt = int(r.get('count') or len(uids))
                if cnt <= 0 and not uids:
                    continue
                formatted.append({
                    'emoji_type': emoji,
                    'count': max(cnt, len(uids)),
                    'users': [{'user_id': u, 'name': names.get(u) or u} for u in uids],
                })
            it['reactions'] = formatted

    async def history(self, chat_id: str, limit: int = 20, anchor: str = '', remote: bool = False) -> list:
        limit = max(1, min(int(limit or 20), 100))
        st = self._active_storage()
        client = self._active_client()
        if remote:
            if client is not None and hasattr(client, 'get_chat_info') and hasattr(client, 'pull_history'):
                try:
                    info = await asyncio.to_thread(client.get_chat_info, chat_id)
                    last_pos = int((info or {}).get('lastMessagePosition') or 0)
                    if last_pos > 0:
                        start = max(1, last_pos - limit + 1)
                        await asyncio.to_thread(client.pull_history, chat_id, list(range(start, last_pos + 1)), st)
                except Exception as e:
                    self.log.debug(f'远程只读拉取历史失败(回退本地缓存): {e}')
        rows = st.get_messages(str(chat_id), anchor=anchor if anchor else None, limit=limit)
        out = [{
            'msg_id': r.msg_id,
            'chat_id': r.chat_id,
            'chat_name': r.chat_name or '',
            'sender_id': r.sender_id or '',
            'sender_name': r.sender_name or '',
            'direction': r.direction or 'in',
            'anchor': r.anchor or '',
            'root_id': r.root_id or '',
            'parent_id': r.parent_id or '',
            'msg_type': r.msg_type or 0,
            'msg_type_name': r.msg_type_name or '',
            'position': r.position or 0,
            'content': r.content or '',
            'image_keys': extract_stored_image_keys(r.msg_type or 0, r.content_data or ''),
            'create_time': r.create_time or 0,
        } for r in rows]
        missing_senders = list(dict.fromkeys(
            it['sender_id'] for it in out if it['sender_id'] and not it['sender_name']
        ))
        if missing_senders:
            snames = st.sender_names(missing_senders)
            still = [u for u in missing_senders if u not in snames]
            if still and client is not None and hasattr(client, 'get_user_names'):
                try:
                    fetched = await asyncio.to_thread(client.get_user_names, still)
                    if isinstance(fetched, dict):
                        for k, v in fetched.items():
                            if v:
                                snames[str(k)] = str(v)
                except Exception:
                    pass
            still2 = [u for u in missing_senders if u not in snames]
            if still2 and client is not None and hasattr(client, 'get_user_name'):
                for u in still2:
                    try:
                        nm = await asyncio.to_thread(client.get_user_name, u, str(chat_id))
                        if nm:
                            snames[u] = str(nm)
                    except Exception:
                        pass
            for it in out:
                if not it['sender_name'] and it['sender_id']:
                    it['sender_name'] = snames.get(it['sender_id']) or it['sender_id']
        else:
            for it in out:
                if not it['sender_name']:
                    it['sender_name'] = it['sender_id']
        await self._enrich_reactions(out, chat_id=str(chat_id))
        return out

    async def get_message(self, msg_id: str, chat_id: str = '', remote: bool = True):
        """按 msg_id 只读查询单条消息：先查本地 SQLite，缺失时可选回退 messages_by_ids（绝不标已读）。"""
        mid = str(msg_id or '').strip()
        if not mid or mid == '0':
            return None
        st = self._active_storage()
        client = self._active_client()
        rec = st.get_message_by_id(mid, chat_id)
        if rec is not None:
            sname = rec.get('sender_name') or ''
            sid = str(rec.get('sender_id') or '')
            if not sname and sid and client is not None and hasattr(client, 'get_user_name'):
                try:
                    sname = await asyncio.to_thread(client.get_user_name, sid, rec.get('chat_id') or chat_id) or ''
                except Exception:
                    sname = ''
            rec['sender_name'] = sname or sid
            await self._enrich_reactions([rec], chat_id=rec.get('chat_id') or chat_id)
            return rec

        if not remote or client is None or not hasattr(client, 'messages_by_ids'):
            return None
        try:
            fetched = await asyncio.to_thread(client.messages_by_ids, [mid])
        except Exception as e:
            self.log.debug(f'只读远程查询消息 {mid} 失败(fail-open): {e}')
            return None
        if not fetched:
            return None
        pm = next((m for m in fetched if str(m.get('msg_id') or '') == mid), fetched[0])
        p_from = str(pm.get('from_id') or '')
        p_chat = str(pm.get('chat_id') or chat_id)
        p_sname = ''
        if p_from and hasattr(client, 'get_user_name'):
            try:
                p_sname = await asyncio.to_thread(client.get_user_name, p_from, p_chat) or ''
            except Exception:
                p_sname = ''
        uid = self._active_user_id()
        if pm.get('msg_id') and p_chat:
            try:
                st.save_message(
                    pm,
                    sender_name=p_sname,
                    direction='out' if (uid and p_from == uid) else 'in',
                )
            except Exception:
                pass
        img_keys = list(pm.get('image_keys') or ())
        if not img_keys:
            img_keys = media.extract_image_keys(int(pm.get('msg_type') or 0), pm.get('content_data') or {})
        res = {
            'msg_id': str(pm.get('msg_id') or mid),
            'chat_id': p_chat,
            'chat_name': '',
            'sender_id': p_from,
            'sender_name': p_sname or p_from,
            'direction': 'out' if (uid and p_from == uid) else 'in',
            'anchor': str(pm.get('anchor') or ''),
            'root_id': str(pm.get('root_id') or ''),
            'parent_id': str(pm.get('parent_id') or ''),
            'msg_type': int(pm.get('msg_type') or 0),
            'msg_type_name': str(pm.get('msg_type_name') or ''),
            'content': str(pm.get('content') or ''),
            'image_keys': img_keys,
            'create_time': int(pm.get('create_time') or 0),
            'position': int(pm.get('position') or 0),
        }
        await self._enrich_reactions([res], chat_id=p_chat)
        return res

    async def check_handled(self, req: CheckHandledIn) -> dict:
        """只读检查某批消息是否已被本人已读、已回复或已表情回应（绝不标已读、绝不发消息）。"""
        msg_ids = [str(m) for m in dict.fromkeys(req.msg_ids or ()) if m]
        replied = False
        if req.check_reply:
            st = self._active_storage()
            replied = st.has_owner_reply_after(
                req.chat_id,
                msg_ids,
                anchor=req.anchor,
                max_position=req.max_position,
                max_create_time=req.max_create_time,
            )
        if replied:
            return {
                'ok': True,
                'replied': True,
                'all_read': False,
                'all_reacted': False,
                'all_handled': True,
                'read_check_ok': False,
                'read_status': {},
                'unread_msg_ids': [],
                'reaction_check_ok': False,
                'reaction_status': {},
                'reacted_msg_ids': [],
                'unhandled_msg_ids': [],
            }

        client = self._active_client()

        async def _query_read():
            if not (req.check_read and msg_ids and client is not None and hasattr(client, 'get_me_read_state')):
                return {}, False
            try:
                raw = await asyncio.to_thread(client.get_me_read_state, msg_ids)
                if isinstance(raw, dict):
                    return {str(k): bool(v) for k, v in raw.items()}, True
            except Exception as e:
                self.log.debug(f'只读查询消息已读状态失败(fail-open): {e}')
            return {}, False

        async def _query_reactions():
            if not (req.check_reaction and msg_ids and client is not None and hasattr(client, 'get_me_reactions')):
                return {}, False
            try:
                raw = await asyncio.to_thread(client.get_me_reactions, msg_ids)
                if isinstance(raw, dict):
                    return {str(k): bool(v) for k, v in raw.items()}, True
            except Exception as e:
                self.log.debug(f'只读查询消息表情回应失败(fail-open): {e}')
            return {}, False

        (read_status, read_check_ok), (reaction_status, reaction_check_ok) = await asyncio.gather(
            _query_read(), _query_reactions()
        )
        unread = [m for m in msg_ids if not read_status.get(m, False)]
        reacted = [m for m in msg_ids if reaction_status.get(m, False)]
        unhandled = [
            m for m in msg_ids
            if not read_status.get(m, False) and not reaction_status.get(m, False)
        ]
        all_read = bool(read_check_ok and msg_ids and not unread)
        all_reacted = bool(reaction_check_ok and msg_ids and len(reacted) == len(msg_ids))
        all_handled = bool((read_check_ok or reaction_check_ok) and msg_ids and not unhandled)
        return {
            'ok': True,
            'replied': False,
            'all_read': all_read,
            'all_reacted': all_reacted,
            'all_handled': all_handled,
            'read_check_ok': read_check_ok,
            'read_status': read_status,
            'unread_msg_ids': unread,
            'reaction_check_ok': reaction_check_ok,
            'reaction_status': reaction_status,
            'reacted_msg_ids': reacted,
            'unhandled_msg_ids': unhandled,
        }

    async def notify_macos(self, req: MacOSNotifyIn) -> dict:
        if self._platform != 'darwin':
            return {'ok': False, 'reason': 'non_darwin'}
        osascript = shutil.which('osascript')
        if not osascript:
            return {'ok': False, 'reason': 'osascript_not_found'}
        try:
            proc = await self._subprocess_exec(
                osascript, '-e', _APPLESCRIPT_NOTIFY,
                req.body[:240], req.title[:80], (req.subtitle or '')[:80],
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            await asyncio.wait_for(proc.communicate(), timeout=10)
            return {'ok': proc.returncode == 0}
        except Exception as e:
            self.log.debug(f'macOS 弹窗通知失败: {e}')
            return {'ok': False, 'reason': str(e)}


def _extract_token(request: Request) -> str:
    auth = request.headers.get('authorization', '')
    if auth.lower().startswith('bearer '):
        return auth[7:].strip()
    return (request.headers.get('x-gateway-token') or '').strip()


def _same_secret(a: str, b: str) -> bool:
    return bool(a) and bool(b) and hmac.compare_digest(a.encode('utf-8'), b.encode('utf-8'))


def create_gateway_app(token: str, runtime: GatewayRuntime = None, account_id: str = None,
                       start_listener: bool = True, wait_login: bool = True) -> FastAPI:
    if not token or len(token.strip()) < 16:
        raise ValueError('网关必须配置至少 16 位的鉴权令牌（LARKX_GATEWAY_TOKEN 或 ~/.larkx/gateway.token）')
    tok = token.strip()
    rt = runtime or GatewayRuntime(account_id=account_id, start_listener=start_listener, wait_login=wait_login)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await rt.start()
        yield
        await rt.stop()

    app = FastAPI(title='LarkAgentX Local Gateway', docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)
    app.state.runtime = rt

    @app.middleware('http')
    async def guard(request: Request, call_next):
        host = _host_only(request.headers.get('host', ''))
        if host not in LOOPBACK_NAMES and not is_loopback(host):
            return JSONResponse({'detail': '网关仅允许本机回环访问'}, status_code=403)
        if not _same_secret(_extract_token(request), tok):
            return JSONResponse({'detail': '缺少或无效的网关 Bearer Token'}, status_code=401)
        return await call_next(request)

    @app.get('/health')
    async def health():
        return rt.health()

    @app.get('/events/poll')
    async def poll_events(
        since: int = Query(0, ge=0),
        boot_id: str = Query(''),
        timeout: float = Query(20.0, ge=0.0, le=30.0),
        limit: int = Query(100, ge=1, le=500),
    ):
        events = await rt.hub.wait_for_new(seq=since, boot_id=boot_id, timeout=timeout, limit=limit)
        return {'boot_id': rt.hub.boot_id, 'last_seq': rt.hub.seq, 'events': events}

    @app.get('/events')
    async def stream_events(
        request: Request,
        since: int = Query(0, ge=0),
        boot_id: str = Query(''),
        max_events: int = Query(0, ge=0),
    ):
        async def gen():
            cur_seq = 0 if (boot_id and boot_id != rt.hub.boot_id) else since
            hello = json.dumps({'boot_id': rt.hub.boot_id, 'last_seq': rt.hub.seq}, ensure_ascii=False)
            yield f'event: ready\ndata: {hello}\n\n'
            emitted = 0
            while True:
                if await request.is_disconnected():
                    break
                items = await rt.hub.wait_for_new(seq=cur_seq, boot_id=rt.hub.boot_id, timeout=15.0, limit=200)
                if items:
                    for item in items:
                        cur_seq = item['seq']
                        yield f"id: {item['seq']}\nevent: {item.get('type', 'message')}\ndata: {json.dumps(item, ensure_ascii=False)}\n\n"
                        emitted += 1
                        if max_events and emitted >= max_events:
                            return
                else:
                    yield ': keepalive\n\n'

        return StreamingResponse(gen(), media_type='text/event-stream', headers={'Cache-Control': 'no-cache', 'X-Accel-Buffering': 'no'})

    @app.post('/send')
    async def send(body: GatewaySendIn):
        try:
            return await rt.send(body)
        except ValueError as e:
            return JSONResponse({'detail': str(e)}, status_code=400)
        except RuntimeError as e:
            return JSONResponse({'detail': str(e)}, status_code=503)

    @app.post('/self-chat')
    async def self_chat():
        cid = await rt.resolve_self_chat()
        if not cid:
            return JSONResponse({'detail': '尚未解析到「和自己的会话」chat_id'}, status_code=404)
        return {'chat_id': cid}

    @app.get('/history')
    async def history(
        chat_id: str = Query(..., min_length=1, max_length=64),
        limit: int = Query(20, ge=1, le=100),
        anchor: str = Query('', max_length=64),
        remote: bool = Query(False),
    ):
        items = await rt.history(chat_id, limit=limit, anchor=anchor, remote=remote)
        return {'chat_id': chat_id, 'messages': items}

    @app.get('/message')
    async def get_message(
        msg_id: str = Query(..., min_length=1, max_length=64),
        chat_id: str = Query('', max_length=64),
        remote: bool = Query(True),
    ):
        msg = await rt.get_message(msg_id, chat_id=chat_id, remote=remote)
        return {'ok': True, 'found': msg is not None, 'message': msg}

    @app.post('/check-handled')
    async def check_handled(body: CheckHandledIn):
        return await rt.check_handled(body)

    @app.post('/media/upload')
    async def media_upload(body: MediaUploadIn):
        try:
            return await rt.upload_media(body)
        except MediaTooLargeError as e:
            return JSONResponse({'detail': str(e)}, status_code=413)
        except TypeError as e:
            return JSONResponse({'detail': str(e)}, status_code=415)
        except (ValueError, media.UploadError) as e:
            return JSONResponse({'detail': str(e)}, status_code=400)
        except RuntimeError as e:
            return JSONResponse({'detail': str(e)}, status_code=503)

    @app.get('/media/download')
    async def media_download(
        msg_id: str = Query(..., min_length=1, max_length=64),
        key: str = Query(..., min_length=1, max_length=200),
        chat_id: str = Query(..., min_length=1, max_length=64),
    ):
        try:
            data, mime = await rt.download_media(msg_id, key, chat_id)
            return Response(
                content=data,
                media_type=mime,
                headers={'X-Content-Type-Options': 'nosniff', 'X-Image-Key': key.strip()},
            )
        except MediaTooLargeError as e:
            return JSONResponse({'detail': str(e)}, status_code=413)
        except TypeError as e:
            return JSONResponse({'detail': str(e)}, status_code=415)
        except ValueError as e:
            return JSONResponse({'detail': str(e)}, status_code=400)
        except RuntimeError as e:
            return JSONResponse({'detail': str(e)}, status_code=503)

    @app.post('/react')
    async def react(body: GatewayReactIn):
        try:
            return await rt.react(body)
        except ValueError as e:
            return JSONResponse({'detail': str(e)}, status_code=400)
        except RuntimeError as e:
            return JSONResponse({'detail': str(e)}, status_code=503)

    @app.post('/notify/macos')
    async def notify_macos(body: MacOSNotifyIn):
        return await rt.notify_macos(body)

    return app
