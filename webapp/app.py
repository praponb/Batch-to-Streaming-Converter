import asyncio
import json
import os
import time
from pathlib import Path

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from webapp.prompts import PATTERNS, build_messages

MODEL_URL = os.environ.get("B2S_MODEL_URL", "http://127.0.0.1:8080")
# ค่าเริ่มต้นสำหรับ mlx_lm.server บน Mac; เซิร์ฟเวอร์ Ubuntu ใช้ Ollama ซึ่งต้องระบุชื่อโมเดลและไม่มี /health
MODEL_NAME = os.environ.get("B2S_MODEL_NAME")
MODEL_HEALTH_PATH = os.environ.get("B2S_MODEL_HEALTH_PATH", "/health")
# CPU ช้ากว่า Apple GPU มาก (โหลดโมเดล + ประมวลผล prompt ก่อน token แรก)
READ_TIMEOUT = float(os.environ.get("B2S_READ_TIMEOUT", "120"))
# JSON ส่งต่อเป็น chat_template_kwargs ให้ oMLX เช่น '{"enable_thinking": false}' สำหรับ Qwen 3.5 (ดู webapp/serving.env)
CHAT_TEMPLATE_KWARGS = json.loads(os.environ.get("B2S_CHAT_TEMPLATE_KWARGS") or "null")
# ตั้งเป็น "0" เพื่อทดสอบบนเครื่อง (ข้ามการตรวจ header จาก Cloudflare Access)
REQUIRE_ACCESS = os.environ.get("B2S_REQUIRE_ACCESS", "1") != "0"
ACCESS_HEADER = "cf-access-authenticated-user-email"
MAX_TOKENS = 768
STATIC_DIR = Path(__file__).parent / "static"

app = FastAPI(title="Batch-to-Streaming Converter", docs_url=None, redoc_url=None)

# เครื่องมี RAM 16GB จึงให้ generate ได้ทีละ request ที่เหลือรอคิว
generation_lock = asyncio.Semaphore(1)


@app.middleware("http")
async def require_cloudflare_access(request: Request, call_next):
    if REQUIRE_ACCESS and not request.headers.get(ACCESS_HEADER):
        return JSONResponse({"error": "Forbidden"}, status_code=403)
    return await call_next(request)


class ConvertRequest(BaseModel):
    pattern: str
    requirement: str = Field(min_length=1, max_length=1000)
    sql: str = Field(min_length=1, max_length=8000)


@app.get("/")
async def index():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/patterns")
async def patterns():
    return PATTERNS


@app.get("/api/health")
async def health(request: Request):
    try:
        async with httpx.AsyncClient(timeout=2.0) as client:
            r = await client.get(f"{MODEL_URL}{MODEL_HEALTH_PATH}")
            model = "ok" if r.status_code == 200 else "offline"
    except httpx.HTTPError:
        model = "offline"
    return {"model": model, "busy": generation_lock.locked(), "user": request.headers.get(ACCESS_HEADER)}


def sse(event: dict) -> str:
    return f"data: {json.dumps(event)}\n\n"


class ThinkStripper:
    """ตัดบล็อก <think>…</think> ที่ขึ้นต้นคำตอบออก (กันไว้เผื่อ Qwen 3.5 ไม่ได้ปิด thinking) ข้อความอื่นส่งผ่านตามเดิม

    tag อาจถูกแบ่งข้าม delta (เช่น "<thi" + "nk>") จึงพักข้อความไว้จนตัดสินได้
    """
    OPEN, CLOSE = "<think>", "</think>"

    def __init__(self):
        self.buf = ""
        self.state = "start"  # start → (think → trim →) pass

    def feed(self, text: str) -> str:
        if self.state == "pass":
            return text
        self.buf += text
        if self.state == "start":
            head = self.buf.lstrip()
            if head.startswith(self.OPEN):
                self.state, self.buf = "think", head[len(self.OPEN):]
            elif self.OPEN.startswith(head):  # ยังตัดสินไม่ได้ ("", "<", "<thi", ...)
                return ""
            else:
                self.state = "pass"
                out, self.buf = self.buf, ""
                return out
        if self.state == "think":
            end = self.buf.find(self.CLOSE)
            if end < 0:
                self.buf = self.buf[-len(self.CLOSE):]  # เก็บท้ายไว้เผื่อ tag ปิดถูกแบ่ง
                return ""
            self.state, self.buf = "trim", self.buf[end + len(self.CLOSE):]
        # trim: ข้ามช่องว่างหลัง </think>
        out = self.buf.lstrip()
        self.buf = ""
        if out:
            self.state = "pass"
        return out

    def flush(self) -> str:
        out = self.buf if self.state == "start" else ""
        self.buf = ""
        return out


async def with_keepalive(gen, interval: float = 15.0):
    # Cloudflare ตัด connection ที่เงียบเกิน ~100 วินาที (524); บน CPU การรอคิว/ประมวลผล prompt อาจนานกว่านั้น
    # จึงส่ง SSE comment เป็นระยะ (frontend ข้ามบรรทัดที่ไม่ขึ้นต้นด้วย "data: ")
    # generator ทำงานใน task เดียวตลอด (httpx/anyio ต้องเข้า-ออก cancel scope ใน task เดียวกัน)
    queue: asyncio.Queue = asyncio.Queue()
    end = object()

    async def pump():
        try:
            async for item in gen:
                await queue.put(item)
        finally:
            queue.put_nowait(end)

    task = asyncio.create_task(pump())
    try:
        while True:
            try:
                item = await asyncio.wait_for(queue.get(), interval)
            except asyncio.TimeoutError:
                yield ": keepalive\n\n"
                continue
            if item is end:
                break
            yield item
        await task
    finally:
        task.cancel()


@app.post("/api/convert")
async def convert(req: ConvertRequest):
    if req.pattern not in PATTERNS and req.pattern != "custom":
        return JSONResponse({"error": f"Unknown pattern: {req.pattern}"}, status_code=400)

    payload = {
        "messages": build_messages(req.requirement, req.sql),
        "stream": True,
        "stream_options": {"include_usage": True},
        "temperature": 0.2,
        "max_tokens": MAX_TOKENS,
    }
    if MODEL_NAME:
        payload["model"] = MODEL_NAME
    if CHAT_TEMPLATE_KWARGS:
        payload["chat_template_kwargs"] = CHAT_TEMPLATE_KWARGS

    async def events():
        if generation_lock.locked():
            yield sse({"type": "queued"})
        async with generation_lock:
            start = time.monotonic()
            first_token_at = None
            tokens = 0
            stripper = ThinkStripper()
            try:
                async with httpx.AsyncClient(timeout=httpx.Timeout(10.0, read=READ_TIMEOUT)) as client:
                    async with client.stream("POST", f"{MODEL_URL}/v1/chat/completions", json=payload) as r:
                        if r.status_code != 200:
                            body = (await r.aread()).decode(errors="replace")
                            yield sse({"type": "error", "message": f"Model server returned {r.status_code}: {body[:300]}"})
                            return
                        async for line in r.aiter_lines():
                            if not line.startswith("data: "):
                                continue
                            data = line[6:]
                            if data == "[DONE]":
                                break
                            chunk = json.loads(data)
                            if err := chunk.get("error"):
                                # oMLX ส่ง error กลางสตรีม (เช่น GPU memory ไม่พอ) เป็น chunk {"error": {...}} ไม่มี choices
                                msg = err.get("message", err) if isinstance(err, dict) else err
                                yield sse({"type": "error", "message": f"Model server error: {str(msg)[:300]}"})
                                return
                            if chunk.get("usage"):
                                tokens = chunk["usage"].get("completion_tokens", tokens)
                            for choice in chunk.get("choices", []):
                                text = choice.get("delta", {}).get("content")
                                if text:
                                    if first_token_at is None:
                                        first_token_at = time.monotonic()
                                    if text := stripper.feed(text):
                                        yield sse({"type": "delta", "text": text})
                        if text := stripper.flush():
                            yield sse({"type": "delta", "text": text})
            except httpx.HTTPError as e:
                yield sse({"type": "error", "message": f"Model server unavailable ({type(e).__name__})"})
                return
            end = time.monotonic()
            gen_time = end - (first_token_at or start)
            yield sse({
                "type": "done",
                "tokens": tokens,
                "elapsed": round(end - start, 2),
                "tps": round(tokens / gen_time, 1) if tokens and gen_time > 0 else None,
            })

    return StreamingResponse(with_keepalive(events()), media_type="text/event-stream", headers={"Cache-Control": "no-cache"})
