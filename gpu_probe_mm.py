# วัดความเร็ว GPU (fp16 matmul 4096^3) — รันก่อน/ระหว่างงานยาวบน Mac mini: .venv/bin/python gpu_probe_mm.py
# M6 ปกติได้ ~19 TFLOPS; 2026-11-30 เคยตกเหลือ ~2.4 (training/serving ช้าลง 5-7 เท่า) แล้วหายหลัง reboot
import time, mlx.core as mx
a = mx.random.normal((4096, 4096), dtype=mx.float16); b = mx.random.normal((4096, 4096), dtype=mx.float16)
mx.eval(a, b)
for _ in range(3): mx.eval(a @ b)
n = 50; t = time.time()
for _ in range(n): c = a @ b; mx.eval(c)
dt = time.time() - t
print(f"fp16 4096^3 matmul: {2*4096**3*n/dt/1e12:.2f} TFLOPS ({dt/n*1000:.1f} ms each)")
