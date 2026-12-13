"""LocAvatar text-session transport used by the cyber-xiaoya bridge.

The bridge keeps its existing public API; this adapter owns one remote LocAvatar
session and proxies its WebSocket media stream to the stage browser.
"""
from __future__ import annotations

import asyncio
import json
import ssl
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import httpx
import websockets


class LocAvatarError(RuntimeError):
    pass


class LocAvatarClient:
    def __init__(self, config: dict[str, Any]):
        self.base_url = str(config.get("base_url") or "http://127.0.0.1:8894").rstrip("/")
        self.language = str(config.get("language") or "zh")
        self.timeout = float(config.get("timeout_seconds") or 20)
        # 默认严格校验证书；仅在明确配置 verify_ssl=false 时跳过自签名证书校验。
        self.verify_ssl = bool(config.get("verify_ssl", True))
        self.session_id = ""
        self.stream_path = ""
        self.upstream = None
        self._lock = asyncio.Lock()
        self.last_event: dict[str, Any] = {}
        self.last_error = ""

    def _url(self, path: str) -> str:
        return self.base_url + path

    async def _request(self, method: str, path: str, **kwargs):
        try:
            async with httpx.AsyncClient(
                timeout=self.timeout, verify=self.verify_ssl
            ) as client:
                response = await client.request(method, self._url(path), **kwargs)
            if response.status_code >= 400:
                try:
                    detail = response.json().get("error") or response.json().get("detail")
                except Exception:
                    detail = response.text
                raise LocAvatarError(f"LocAvatar HTTP {response.status_code}: {detail}")
            return response.json()
        except httpx.HTTPError as exc:
            raise LocAvatarError(f"无法连接 LocAvatar ({self.base_url}): {exc}") from exc

    async def create(self) -> dict:
        async with self._lock:
            if self.session_id:
                return {"session_id": self.session_id, "status": "created"}
            result = await self._request(
                "POST", "/api/avatar-live/session",
                json={"language": self.language},
            )
            self.session_id = str(result.get("session_id") or "")
            self.stream_path = str(result.get("stream_url") or "")
            if not self.session_id or not self.stream_path:
                self.session_id = self.stream_path = ""
                raise LocAvatarError("LocAvatar 创建会话响应缺少 session_id/stream_url")
            self.last_error = ""
            return result

    async def connect_stream(self):
        if not self.session_id:
            raise LocAvatarError("LocAvatar Session 尚未创建")
        if self.upstream is not None:
            return self.upstream
        parsed = urlsplit(self.base_url)
        scheme = "wss" if parsed.scheme == "https" else "ws"
        path = self.stream_path or f"/api/avatar-live/session/{self.session_id}/stream"
        url = urlunsplit((scheme, parsed.netloc, path, "", ""))
        try:
            ws_options = {}
            if scheme == "wss":
                ws_options["ssl"] = (
                    ssl.create_default_context()
                    if self.verify_ssl else ssl._create_unverified_context()
                )
            self.upstream = await websockets.connect(
                url, open_timeout=self.timeout, ping_interval=15, ping_timeout=15,
                max_size=8 * 1024 * 1024, **ws_options,
            )
            return self.upstream
        except Exception as exc:
            self.last_error = str(exc)
            raise LocAvatarError(f"LocAvatar 视频流连接失败: {exc}") from exc

    async def send_text(self, text: str) -> dict:
        if not self.session_id:
            raise LocAvatarError("没有进行中的 LocAvatar Session")
        return await self._request(
            "POST", f"/api/avatar-live/session/{self.session_id}/message",
            json={"text": text},
        )

    async def close(self):
        async with self._lock:
            socket, self.upstream = self.upstream, None
            if socket is not None:
                try:
                    await socket.close()
                except Exception:
                    pass
            sid, self.session_id = self.session_id, ""
            self.stream_path = ""
            if sid:
                try:
                    await self._request("POST", f"/api/avatar-live/session/{sid}/close")
                except Exception as exc:
                    self.last_error = str(exc)

    async def proxy(self, browser_socket, on_event=None):
        """Bidirectionally proxy text events and binary fMP4 fragments."""
        upstream = await self.connect_stream()

        async def upstream_to_browser():
            async for message in upstream:
                if isinstance(message, str):
                    try:
                        event = json.loads(message)
                        self.last_event = event
                        if on_event:
                            on_event(event)
                    except (ValueError, TypeError):
                        pass
                    await browser_socket.send_text(message)
                else:
                    await browser_socket.send_bytes(message)

        async def browser_to_upstream():
            while True:
                message = await browser_socket.receive()
                kind = message.get("type")
                if kind == "websocket.disconnect":
                    return
                if message.get("text") is not None:
                    await upstream.send(message["text"])
                elif message.get("bytes") is not None:
                    await upstream.send(message["bytes"])

        tasks = [asyncio.create_task(upstream_to_browser()),
                 asyncio.create_task(browser_to_upstream())]
        try:
            done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            try:
                await upstream.close()
            except Exception:
                pass
            if self.upstream is upstream:
                self.upstream = None
