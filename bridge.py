#!/usr/bin/env python3
"""The 202 Line — radio bridge.

Telnyx (TeXML <Connect><Stream bidirectionalMode="mp3">) opens a WebSocket
to this server. We pull a live radio stream with ffmpeg, transcode it to a
low-bitrate MP3, and send it back to Telnyx as base64 MP3 media frames,
paced at one ~1-second chunk per second (Telnyx's MP3-mode rate limit).

Station URL comes from STATION_URL (default: SomaFM Groove Salad, the test
station). Logs go to stdout.
"""
import asyncio
import base64
import json
import os
import subprocess
import sys
import time

import websockets

STATION_URL = os.environ.get(
    "STATION_URL", "https://ice1.somafm.com/groovesalad-128-mp3")
PORT = int(os.environ.get("BRIDGE_PORT", "8765"))
BITRATE_K = 24                      # kbps mono MP3
BYTES_PER_SEC = BITRATE_K * 1000 // 8   # ~3000 bytes per 1s chunk
CHUNK = BYTES_PER_SEC


def log(*args):
    print(time.strftime("%H:%M:%S"), *args, flush=True)


async def handle(ws):
    peer = getattr(ws, "remote_address", None)
    log("WS connect from", peer, "path:", getattr(ws, "path", "?"))
    stream_id = None
    ffmpeg = None
    sender = None
    buffer = bytearray()
    buffer_lock = asyncio.Lock()

    async def reader():
        """Read ffmpeg stdout into the shared buffer."""
        try:
            while True:
                data = await loop.run_in_executor(
                    None, ffmpeg.stdout.read, 4096)
                if not data:
                    break
                async with buffer_lock:
                    buffer.extend(data)
                    # Stay near-live: never hold more than ~4s of audio.
                    if len(buffer) > CHUNK * 4:
                        del buffer[: len(buffer) - CHUNK * 2]
        except Exception as e:  # noqa: BLE001
            log("reader error:", e)

    async def send_loop():
        """Send one ~1s MP3 chunk per second to Telnyx."""
        seq = 0
        # Give ffmpeg a moment to start delivering.
        await asyncio.sleep(1.5)
        while True:
            async with buffer_lock:
                if len(buffer) >= CHUNK:
                    chunk = bytes(buffer[:CHUNK])
                    del buffer[:CHUNK]
                else:
                    chunk = None
            if chunk:
                seq += 1
                msg = {
                    "event": "media",
                    "streamSid": stream_id,
                    "sequenceNumber": str(seq),
                    "media": {"payload": base64.b64encode(chunk).decode()},
                }
                await ws.send(json.dumps(msg))
                if seq <= 3 or seq % 15 == 0:
                    log(f"sent media chunk #{seq} ({len(chunk)} bytes)")
            await asyncio.sleep(1.0)

    loop = asyncio.get_running_loop()
    try:
        async for raw in ws:
            try:
                frame = json.loads(raw)
            except Exception:  # noqa: BLE001
                log("non-JSON frame:", str(raw)[:120])
                continue
            event = frame.get("event")
            if event == "connected":
                log("Telnyx: connected", str(frame)[:200])
            elif event == "start":
                start = frame.get("start", {}) or {}
                stream_id = (frame.get("streamSid") or frame.get("stream_id")
                             or start.get("streamSid") or start.get("streamId")
                             or "unknown")
                log("Telnyx: start, stream id:", stream_id,
                    "mediaFormat:", start.get("mediaFormat"))
                ffmpeg = subprocess.Popen(
                    ["ffmpeg", "-hide_banner", "-loglevel", "error",
                     "-i", STATION_URL, "-vn", "-codec:a", "libmp3lame",
                     "-b:a", f"{BITRATE_K}k", "-ar", "22050", "-ac", "1",
                     "-f", "mp3", "pipe:1"],
                    stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
                asyncio.ensure_future(reader())
                sender = asyncio.ensure_future(send_loop())
            elif event == "stop":
                log("Telnyx: stop")
                break
            elif event in ("dtmf", "mark", "clear", "error"):
                log("Telnyx:", event, str(frame)[:160])
            else:
                log("Telnyx frame:", str(frame)[:160])
    except websockets.ConnectionClosed:
        log("WS closed")
    finally:
        if sender:
            sender.cancel()
        if ffmpeg and ffmpeg.poll() is None:
            ffmpeg.kill()
        log("handler done")


async def main():
    async with websockets.serve(handle, "127.0.0.1", PORT):
        log(f"bridge listening on 127.0.0.1:{PORT}, station: {STATION_URL}")
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
