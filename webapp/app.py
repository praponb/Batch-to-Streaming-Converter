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

    async def events():
        if generation_lock.locked():
            yield sse({"type": "queued"})
        async with generation_lock:
            start = time.monotonic()
            first_token_at = None
            tokens = 0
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
                            if chunk.get("usage"):
                                tokens = chunk["usage"].get("completion_tokens", tokens)
                            for choice in chunk.get("choices", []):
                                text = choice.get("delta", {}).get("content")
                                if text:
                                    if first_token_at is None:
                                        first_token_at = time.monotonic()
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
