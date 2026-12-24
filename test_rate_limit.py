# -*- coding: utf-8 -*-
"""
限流防护回归测试（2026-12-24 新增）。

背景：2026-12-24 的「获取警告」——25 个地址 × 2 个 /info 请求被 3 个线程无节流地
瞬间打完，撞上 Hyperliquid 按 IP 的 1200 weight/分钟限流（429），而原重试只是
「3 次 × 固定 2 秒」，全部落在同一个限流窗口里，于是整批钱包全部失败。

这个测试不联网：把 requests.post 换成假的，验证四件事别被以后改坏：
  A. 全局节流：多线程并发调用时，相邻两次请求「发起」的间隔 >= HL_MIN_INTERVAL；
  B. 429 + Retry-After：必须等够 Retry-After 再重试，且最终能拿到数据；
  C. 持续 429：尝试次数用满后返回标准错误串（Failed after N attempts...Status 429）；
  D. 其它行为：5xx 重试、4xx 不重试、超出时间预算不再发请求、2000 条分页不回归。

用法：python test_rate_limit.py   （退出码 0 = 全过）
"""
import sys
import time
import threading

import hyperliquid_polling_tracker as mod


class FakeResp:
    def __init__(self, code, body=None, headers=None, text="null"):
        self.status_code = code
        self._body = body
        self.headers = headers or {}
        self.text = text

    def json(self):
        if self._body is None:
            raise ValueError("no json")
        return self._body


calls = []
_lock = threading.Lock()
behavior = {"fn": None}


def fake_post(url, json=None, headers=None, timeout=None):
    with _lock:
        calls.append((time.monotonic(), json.get("type") if isinstance(json, dict) else None))
        fn = behavior["fn"]
    return fn(len(calls), json)


def reset():
    calls.clear()


ok = True


def check(name, cond, detail=""):
    global ok
    print(("PASS " if cond else "FAIL ") + name + ((" | " + detail) if detail else ""))
    if not cond:
        ok = False


def main():
    mod.requests.post = fake_post
    mod.HL_LIMITER.min_interval = 0.10  # 测试用：把节流间隔缩短到 0.1 秒

    # --- A. 节流：3 线程共 9 次请求，相邻发起间隔 >= 0.10s ---
    reset()
    mod.HL_MAX_ATTEMPTS = 3
    mod.HL_BACKOFF_BASE = 0.05
    mod.HL_BACKOFF_MAX = 0.2
    behavior["fn"] = lambda i, p: FakeResp(200, {"ok": i})

    def worker():
        for _ in range(3):
            d, e = mod.hl_info_post({"type": "clearinghouseState", "user": "0x"}, desc="[A]")
            assert e is None and d, (d, e)

    ts = [threading.Thread(target=worker) for _ in range(3)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    starts = [c[0] for c in calls]
    gaps = [b - a for a, b in zip(starts, starts[1:])]
    check("A1 请求数=9", len(calls) == 9, str(len(calls)))
    check("A2 相邻发起间隔均>=0.08s(容忍调度误差)", min(gaps) >= 0.08,
          "min gap=%.3f" % min(gaps))

    # --- B. 429 + Retry-After 0.3s：等够再试，最终成功 ---
    reset()
    state = {"n": 0}

    def fn_b(i, p):
        with _lock:
            state["n"] += 1
            n = state["n"]
        if n == 1:
            return FakeResp(429, headers={"Retry-After": "0.3"}, text="null")
        return FakeResp(200, [{"tid": 1}])

    behavior["fn"] = fn_b
    t0 = time.monotonic()
    d, e = mod.hl_info_post({"type": "userFillsByTime", "user": "0x"}, desc="[B]")
    dt = time.monotonic() - t0
    check("B1 429 后最终成功", e is None and d == [{"tid": 1}], "err=%s" % e)
    check("B2 遵守 Retry-After(>=0.3s)", dt >= 0.3, "elapsed=%.2fs" % dt)

    # --- C. 持续 429：用满次数、返回标准错误串 ---
    reset()
    mod.HL_MAX_ATTEMPTS = 3
    behavior["fn"] = lambda i, p: FakeResp(429, text="null")
    t0 = time.monotonic()
    d, e = mod.hl_info_post({"type": "userFillsByTime", "user": "0x"}, desc="[C]")
    dt = time.monotonic() - t0
    check("C1 返回失败与标准错误串",
          d is None and bool(e) and e.startswith("Failed after 3 attempts") and "Status 429" in e,
          str(e))
    check("C2 尝试次数=3", len(calls) == 3, str(len(calls)))
    check("C3 总耗时 >= 退避和(0.05+0.1+0.2)", dt >= 0.35, "elapsed=%.2fs" % dt)

    # --- D. 5xx 重试后成功 ---
    reset()
    seq = [FakeResp(502, text="bad gateway"), FakeResp(500, text="err"), FakeResp(200, {"x": 1})]
    behavior["fn"] = lambda i, p: seq.pop(0)
    d, e = mod.hl_info_post({"type": "spotMeta"}, desc="[D]")
    check("D1 5xx 重试后成功", e is None and d == {"x": 1}, "err=%s calls=%d" % (e, len(calls)))

    # --- E. 4xx 非 429 不重试 ---
    reset()
    mod.HL_MAX_ATTEMPTS = 5
    behavior["fn"] = lambda i, p: FakeResp(400, text="bad request")
    d, e = mod.hl_info_post({"type": "spotMeta"}, desc="[E]")
    check("E1 400 只发 1 次不重试",
          len(calls) == 1 and d is None and "Status 400" in (e or ""),
          "calls=%d err=%s" % (len(calls), e))

    # --- F. 时间预算已过期：不发请求、直接报错 ---
    reset()
    mod.HL_REQUEST_DEADLINE = time.monotonic() - 1
    d, e = mod.hl_info_post({"type": "spotMeta"}, desc="[F]")
    mod.HL_REQUEST_DEADLINE = None
    check("F1 超预算不发请求并报错", len(calls) == 0 and d is None and "时间预算" in (e or ""), str(e))

    # --- G. fetch_user_fills 满 2000 条分页不回归 ---
    reset()
    page1 = [{"tid": i, "time": 1000 + i} for i in range(1, 2001)]
    page2 = [{"tid": 2001, "time": 5000}]
    pages = [page1, page2]
    mod.HL_MAX_ATTEMPTS = 2
    behavior["fn"] = lambda i, p: FakeResp(200, pages.pop(0) if pages else [])
    fills, err = mod.fetch_user_fills("0xabc", lookback_seconds=3600)
    check("G1 分页取全 2001 条且倒序",
          err is None and len(fills) == 2001 and fills[0]["tid"] == 2001,
          "len=%s err=%s" % (len(fills) if fills else fills, err))

    print("\nRESULT: " + ("ALL PASS" if ok else "SOME FAILED"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
