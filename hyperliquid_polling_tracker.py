import os
import sys
import time
import json
import random
import threading
import requests
from datetime import datetime
from email.utils import parsedate_to_datetime
from concurrent.futures import ThreadPoolExecutor, as_completed

# 强制 stdout 使用 UTF-8 编码
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

# 载入环境变量
def load_env_fallback():
    env_path = os.path.join(os.path.dirname(__file__), ".env")
    if os.path.exists(env_path):
        with open(env_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#"):
                    if "=" in line:
                        key, val = line.split("=", 1)
                        os.environ[key.strip()] = val.strip()

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    load_env_fallback()

CONFIG_FILE = os.path.join(os.path.dirname(__file__), "hl_tracker_config.json")
DB_FILE = os.path.join(os.path.dirname(__file__), "seen_trades.json")
# 现货市场编号 -> 币对名的映射缓存。
# 必须落盘：GitHub Actions 每轮都是全新进程，内存缓存活不过一次运行。
SPOT_CACHE_FILE = os.path.join(os.path.dirname(__file__), "spot_names_cache.json")

# 记录本轮没查到的现货编号，结束时统一打印，避免每笔成交刷一行日志
_UNRESOLVED_SPOT = set()

# ---------------------------------------------------------------------------
# 全局请求节流 / 限流（2026-12-24 修复「获取警告 / 429 Too Many Requests」）
#
# 背景：Hyperliquid 对 REST 请求的限流是「按 IP 的聚合 weight，1200 / 分钟」，
#   - userFillsByTime：基础 weight 20，另外每返回 20 条成交再加 1；
#   - clearinghouseState：weight 2；spotMeta：weight 20。
# 本脚本每轮要为 25 个地址各发 2 个请求（+1 个 spotMeta）≈ 51 次 /info ≈ 550–600+ weight；
# 且 GitHub Actions 的出口 IP 是共享的，同一 IP 上别的任务也在消耗同一份 1200/分钟的额度。
# 原来 3 个线程无任何节流地并发打出去，几秒内就突发 600+ weight；
# 而 429 之后的重试只是「3 次 × 固定睡 2 秒」，三次全落在同一个限流窗口里，
# 于是整批钱包全部失败（2026-12-24 的「获取警告」）。
#
# 修法：
#   1) 所有 /info 请求都经过同一个全局限速器：相邻两次「发起」至少间隔 HL_MIN_INTERVAL 秒；
#   2) 429 时优先读 Retry-After，没有就指数退避（4→8→16→32→60 秒，加随机抖动），
#      且让全局进入冷却 —— 其余线程一起等，不再继续往墙上撞；
#   3) 5xx / 网络异常同样指数退避；其它 4xx（参数错误等）不重试；
#   4) 整轮有时间预算 HL_RUN_BUDGET_SECONDS（14 分钟，小于 20 分钟的 SIGALRM 上限），
#      超预算宁可带着错误报告退出，也不挂着不走。
# ---------------------------------------------------------------------------
HL_INFO_URL = "https://api.hyperliquid.xyz/info"
HL_HEADERS = {
    "Content-Type": "application/json",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
}
HL_MIN_INTERVAL = 2.0             # 相邻两次 /info 发起的最小间隔（秒）：51 次 ≈ 102 秒一轮
HL_MAX_ATTEMPTS = 8               # 单个请求最多尝试次数（429 / 5xx / 网络异常）
HL_BACKOFF_BASE = 4.0             # 429 且无 Retry-After 时的指数退避基数（秒）
HL_BACKOFF_MAX = 60.0             # 单次退避上限（秒）
HL_RUN_BUDGET_SECONDS = 14 * 60   # 整轮时间预算（秒）
HL_REQUEST_DEADLINE = None        # 本轮截止时刻（time.monotonic()），None 表示不限


class _HLRateLimiter:
    """线程安全的全局节流器：串行化 /info 的发起节奏 + 429 时全体冷却。"""

    def __init__(self, min_interval):
        self.min_interval = min_interval
        self._lock = threading.Lock()
        self._next_slot = 0.0
        self._cooldown_until = 0.0

    def acquire(self):
        """阻塞直到轮到自己发请求：冷却已过，且距上一次发起 >= min_interval。"""
        while True:
            with self._lock:
                now = time.monotonic()
                if now < self._cooldown_until:
                    target = self._cooldown_until
                    reserved = False
                else:
                    target = max(now, self._next_slot)
                    if target <= now:
                        self._next_slot = now + self.min_interval
                        return
                    self._next_slot = target + self.min_interval
                    reserved = True
            while True:
                remaining = target - time.monotonic()
                if remaining <= 0:
                    break
                time.sleep(min(remaining, 0.5))
            if reserved:
                with self._lock:
                    if time.monotonic() >= self._cooldown_until:
                        return

    def penalize(self, seconds):
        """收到 429 后让所有线程一起冷却至少 seconds 秒。"""
        with self._lock:
            until = time.monotonic() + seconds
            if until > self._cooldown_until:
                self._cooldown_until = until
            if self._next_slot < self._cooldown_until:
                self._next_slot = self._cooldown_until


HL_LIMITER = _HLRateLimiter(HL_MIN_INTERVAL)


def _parse_retry_after(value):
    """解析 Retry-After（秒数或 HTTP 日期）；解析不了返回 None。"""
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        pass
    try:
        dt = parsedate_to_datetime(value)
        return max(0.0, dt.timestamp() - time.time())
    except Exception:
        return None


def hl_info_post(payload, timeout=15, desc=""):
    """带全局节流与退避重试的 POST /info。返回 (data, err)；成功时 err 为 None。"""
    last_err = ""
    attempts = 0
    for attempt in range(1, HL_MAX_ATTEMPTS + 1):
        if HL_REQUEST_DEADLINE is not None and time.monotonic() > HL_REQUEST_DEADLINE:
            print(f"{desc} 放弃重试：超出本轮时间预算（上次错误：{last_err or '无'}）")
            break
        HL_LIMITER.acquire()
        attempts = attempt
        try:
            resp = requests.post(HL_INFO_URL, json=payload, headers=HL_HEADERS, timeout=timeout)
            code = resp.status_code
            if code == 200:
                try:
                    return resp.json(), None
                except ValueError as e:
                    last_err = f"响应不是合法 JSON: {e}"
                    print(f"{desc} attempt {attempt}/{HL_MAX_ATTEMPTS}: {last_err}")
            elif code == 429:
                last_err = f"Status 429: {resp.text[:200]}"
                retry_after = _parse_retry_after(resp.headers.get("Retry-After"))
                wait = retry_after if retry_after is not None else min(
                    HL_BACKOFF_MAX, HL_BACKOFF_BASE * (2 ** (attempt - 1)))
                wait += random.uniform(0, 0.8)
                print(f"{desc} attempt {attempt}/{HL_MAX_ATTEMPTS}: 429 限流，全局冷却 {wait:.1f}s")
                HL_LIMITER.penalize(wait)
                continue
            elif code >= 500 or code == 408:
                last_err = f"Status {code}: {resp.text[:200]}"
                wait = min(HL_BACKOFF_MAX, 2.0 * (2 ** (attempt - 1))) + random.uniform(0, 0.8)
                print(f"{desc} attempt {attempt}/{HL_MAX_ATTEMPTS}: {last_err}，{wait:.1f}s 后重试")
                time.sleep(wait)
                continue
            else:
                last_err = f"Status {code}: {resp.text[:200]}"
                print(f"{desc} attempt {attempt}/{HL_MAX_ATTEMPTS}: {last_err}（4xx 不重试）")
                return None, last_err
        except requests.RequestException as e:
            last_err = f"{type(e).__name__}: {e}"
            wait = min(HL_BACKOFF_MAX, 2.0 * (2 ** (attempt - 1))) + random.uniform(0, 0.8)
            print(f"{desc} attempt {attempt}/{HL_MAX_ATTEMPTS}: 网络异常 {last_err}，{wait:.1f}s 后重试")
            time.sleep(wait)

    if attempts == 0:
        return None, f"未发出请求（超出本轮时间预算）。Last error: {last_err or '无'}"
    return None, f"Failed after {attempts} attempts. Last error: {last_err}"

def load_config():
    if not os.path.exists(CONFIG_FILE):
        return {"monitored_addresses": []}
    try:
        with open(CONFIG_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            if isinstance(data, dict):
                return data
            return {"monitored_addresses": []}
    except Exception as e:
        print(f"Error loading config: {e}")
        return {"monitored_addresses": []}

def save_config(config_data):
    try:
        with open(CONFIG_FILE, "w", encoding="utf-8") as f:
            json.dump(config_data, f, ensure_ascii=False, indent=2)
        print("Config file saved successfully.")
    except Exception as e:
        print(f"Error saving config: {e}")

def load_seen_trades_and_offset():
    seen_tids = {}
    last_update_id = 0
    position_state = {}
    corrupted = False
    now_ms = int(time.time() * 1000)
    if os.path.exists(DB_FILE):
        try:
            with open(DB_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    raw_tids = data.get("seen_tids", {})
                    if isinstance(raw_tids, dict):
                        # 新格式: {tid: 成交时间(ms)}
                        for k, v in raw_tids.items():
                            try:
                                seen_tids[str(k)] = int(v)
                            except (ValueError, TypeError):
                                seen_tids[str(k)] = now_ms
                    elif isinstance(raw_tids, list):
                        # 旧格式: [tid, ...]，没有时间信息，统一记为当前时间避免迁移时重播
                        seen_tids = {str(t): now_ms for t in raw_tids}
                    last_update_id = data.get("last_update_id", 0)
                    ps = data.get("position_state", {})
                    if isinstance(ps, dict):
                        position_state = ps
                elif isinstance(data, list):
                    # 更旧的格式: 纯 list
                    seen_tids = {str(t): now_ms for t in data}
        except Exception as e:
            print(f"Warning: Failed to load seen_trades.json: {e}")
            corrupted = True
            try:
                import shutil
                shutil.copy(DB_FILE, DB_FILE + f".bak_{int(time.time())}")
            except:
                pass

    if not os.path.exists(DB_FILE) and not corrupted:
        return None, 0, {}
    return seen_tids, last_update_id, position_state

def prune_old_tids(seen_tids, max_age_ms=4 * 60 * 60 * 1000, max_keep=200000):
    """
    防止 seen_trades.json 无限膨胀。
    tid 不是递增的（是无序唯一 ID），不能按 tid 数值大小判断新旧，
    必须按成交时间 time 清理：只保留最近 max_age_ms 内的成交，
    若仍超过 max_keep 则按时间倒序保留最新的 max_keep 条兜底。
    """
    if not seen_tids:
        return seen_tids
    now_ms = int(time.time() * 1000)
    cutoff = now_ms - max_age_ms
    pruned = {tid: t for tid, t in seen_tids.items() if t >= cutoff}
    if len(pruned) > max_keep:
        sorted_items = sorted(pruned.items(), key=lambda kv: kv[1], reverse=True)
        pruned = dict(sorted_items[:max_keep])
    print(f"Pruned {len(seen_tids) - len(pruned)} old tids (kept {len(pruned)})")
    return pruned

def save_seen_trades_and_offset(seen_tids, last_update_id, position_state=None):
    import shutil
    # 按成交时间定期清理旧 tid，防止文件无限膨胀
    seen_tids = prune_old_tids(seen_tids)
    db_data = {
        "seen_tids": seen_tids,
        "last_update_id": last_update_id
    }
    if position_state is not None:
        db_data["position_state"] = position_state
    try:
        temp_file = DB_FILE + ".tmp"
        with open(temp_file, "w", encoding="utf-8") as f:
            json.dump(db_data, f, ensure_ascii=False, indent=2)
        shutil.move(temp_file, DB_FILE)
    except Exception as e:
        print(f"Error saving seen trades and offset: {e}")

def _fill_time_ms(fill):
    """安全获取成交时间（毫秒）。Hyperliquid 正常总会返回 time，这里做兜底。"""
    t = fill.get("time") or 0
    try:
        t = int(t)
    except (ValueError, TypeError):
        t = 0
    if t <= 0:
        t = int(time.time() * 1000)
    return t

def html_to_discord_markdown(html_text):
    """
    将 Telegram 的 HTML 格式标签转换为 Discord 支持的 Markdown 格式
    """
    md = html_text
    md = md.replace("<b>", "**").replace("</b>", "**")
    md = md.replace("<i>", "*").replace("</i>", "*")
    md = md.replace("<code>", "`").replace("</code>", "`")
    return md

def send_tg_notification(text):
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        print("Error: TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID not set!")
        return False
    
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    data = {
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True
    }
    try:
        resp = requests.post(url, json=data, timeout=15)
        # NOTE: Telegram API ALWAYS returns HTTP 200 even on failure (wrong token,
        # bot kicked, invalid chat_id, etc.). The real success indicator is
        # resp.json()["ok"]. Checking only status_code == 200 is a critical bug
        # that causes missed alerts to be silently marked as "sent" in the DB.
        result = resp.json()
        if result.get("ok"):
            return True
        else:
            err_code = result.get("error_code", "?")
            err_desc = result.get("description", "unknown error")
            print(f"Telegram API error {err_code}: {err_desc}")
            return False
    except Exception as e:
        print(f"Telegram send exception: {e}")
        return False

def send_discord_notification(text):
    webhook_url = os.getenv("DISCORD_WEBHOOK_URL")
    if not webhook_url:
        return False
        
    discord_text = html_to_discord_markdown(text)
    payload = {
        "content": discord_text
    }
    try:
        resp = requests.post(webhook_url, json=payload, timeout=15)
        if resp.status_code in [200, 204]:
            return True
        else:
            print(f"Discord send failed with status {resp.status_code}: {resp.text}")
            return False
    except Exception as e:
        print(f"Discord send exception: {e}")
        return False

def process_telegram_commands(last_update_id, seen_tids):
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id_str = str(os.getenv("TELEGRAM_CHAT_ID", ""))
    
    if not token or not chat_id_str:
        return last_update_id
        
    url = f"https://api.telegram.org/bot{token}/getUpdates"
    params = {"offset": last_update_id + 1, "timeout": 5}
    
    try:
        resp = requests.get(url, params=params, timeout=10)
        if resp.status_code != 200:
            return last_update_id
            
        updates = resp.json().get("result", [])
        if not updates:
            return last_update_id
            
        config_data = load_config()
        monitored = config_data.get("monitored_addresses", [])
        config_changed = False
        new_last_id = last_update_id
        
        for update in updates:
            new_last_id = max(new_last_id, update.get("update_id", 0))
            message = update.get("message")
            if not message:
                continue
                
            sender_chat = message.get("chat", {})
            sender_id = str(sender_chat.get("id", ""))
            
            if sender_id != chat_id_str:
                continue
                
            text = message.get("text", "").strip()
            if not text:
                continue
                
            if text.startswith("/add"):
                parts = text.split(maxsplit=2)
                if len(parts) < 2:
                    msg = "⚠️ <b>格式错误</b>\n正确格式: <code>/add 钱包地址 备注标签</code>"
                    send_tg_notification(msg)
                    send_discord_notification(msg)
                    continue
                
                addr = parts[1].lower().strip()
                label = parts[2].strip() if len(parts) == 3 else "未命名"
                
                if not addr.startswith("0x") or len(addr) != 42:
                    msg = f"⚠️ <b>格式错误</b>\n地址 <code>{addr}</code> 似乎不是合法的 EVM/Hyperliquid 地址。"
                    send_tg_notification(msg)
                    send_discord_notification(msg)
                    continue
                
                existing = next((item for item in monitored if item.get("address").lower() == addr), None)
                if existing:
                    existing["label"] = label
                    msg = f"✅ <b>修改成功</b>\n地址已存在，已更新标签为：<b>{label}</b>\n<code>{addr}</code>"
                    send_tg_notification(msg)
                    send_discord_notification(msg)
                else:
                    monitored.append({"address": addr, "label": label})
                    
                    fills, err = fetch_user_fills(addr)
                    history_count = 0
                    if not err and fills and seen_tids is not None:
                        for f in fills:
                            tid = f.get("tid")
                            if tid:
                                seen_tids[str(tid)] = _fill_time_ms(f)
                                history_count += 1
                                
                    msg = f"✅ <b>添加成功</b>\n已开始监控：<b>{label}</b>\n<code>{addr}</code>\n"
                    if history_count > 0:
                        msg += f"<i>(已预先抓取并静默归档 {history_count} 笔历史交易)</i>"
                    send_tg_notification(msg)
                    send_discord_notification(msg)
                config_changed = True
                
            elif text.startswith("/remove"):
                parts = text.split(maxsplit=1)
                if len(parts) < 2:
                    msg = "⚠️ <b>格式错误</b>\n正确格式: <code>/remove 钱包地址</code>"
                    send_tg_notification(msg)
                    send_discord_notification(msg)
                    continue
                
                addr = parts[1].lower().strip()
                initial_len = len(monitored)
                monitored = [item for item in monitored if item.get("address").lower() != addr]
                
                if len(monitored) < initial_len:
                    msg = f"❌ <b>移除成功</b>\n已停止监控地址：\n<code>{addr}</code>"
                    send_tg_notification(msg)
                    send_discord_notification(msg)
                    config_changed = True
                else:
                    msg = f"⚠️ <b>未找到该地址</b>\n监控列表中不包含地址：\n<code>{addr}</code>"
                    send_tg_notification(msg)
                    send_discord_notification(msg)
                    
        if config_changed:
            config_data["monitored_addresses"] = monitored
            save_config(config_data)
            
        return new_last_id
    except Exception as e:
        print(f"Error processing Telegram commands: {e}")
        return last_update_id

def fetch_user_fills(address, lookback_seconds=2 * 60 * 60):
    """
    分页拉取指定地址最近 lookback_seconds 内的全部成交。

    Hyperliquid 的 userFillsByTime 接口单次最多返回 2000 笔且按时间升序，
    若一个钱包在窗口内成交超过 2000 笔，直接单次调用会漏掉最新（最关键）的
    那批成交。这里通过不断前移 startTime 游标分页拉取，保证巨量平仓也不会漏。
    每个请求都走 hl_info_post（全局节流 + 429/5xx 退避重试）。
    返回 (成交列表[按时间倒序], 错误信息)。
    """
    start_time_ms = int((time.time() - lookback_seconds) * 1000)

    all_fills = []
    local_seen = set()
    cursor_start = start_time_ms
    max_pages = 50  # 安全上限：50 * 2000 = 10 万笔，足够覆盖任何极端情况

    for _ in range(max_pages):
        payload = {
            "type": "userFillsByTime",
            "user": address,
            "startTime": cursor_start
        }
        desc = f"[{address[:6]}…{address[-4:]}] fills"
        data, err = hl_info_post(payload, timeout=15, desc=desc)

        if err:
            print(f"[{address}] Fetch failed: {err}")
            return [], err

        if not isinstance(data, list):
            err = f"API Error Payload: {data}"
            print(f"[{address}] Fetch failed: {err}")
            return [], err

        if not data:
            break

        for fill in data:
            tid = str(fill.get("tid", ""))
            if not tid:
                continue
            if tid not in local_seen:
                local_seen.add(tid)
                all_fills.append(fill)

        # 不足 2000 说明已经拉到窗口内全部成交
        if len(data) < 2000:
            break

        # 游标前移；用最后一条成交时间（含重叠，靠 tid 去重），确保不漏同毫秒边界
        last_time = data[-1].get("time", 0)
        if last_time <= cursor_start:
            cursor_start = last_time + 1
        else:
            cursor_start = last_time

    # 按时间倒序返回，方便后续优先看到最新成交
    all_fills.sort(key=lambda x: x.get("time", 0), reverse=True)
    return all_fills, None

def fetch_spot_name_map():
    """
    从 Hyperliquid spotMeta 构建 '@<市场编号>' -> 'BASE/QUOTE' 的映射。

    为什么必须有这一层：
      userFills / userFillsByTime 返回的 coin 字段，对现货成交给的是市场编号
      的字符串形式 '@107'，而不是币名。只有永续合约才直接给 'HYPE' 这种真名。

    为什么不能直接用 universe[].name：
      当前 spotMeta 共 361 个现货市场，其中 360 个的 name 字段本身就写着 '@107'
      这种占位符 —— 直接取用等于没修。必须拿 universe[].tokens 里的 token index
      回到 tokens 表反查真名。

    返回 (映射字典, 错误信息)。失败时映射为 None，由调用方决定降级策略。
    """
    payload = {"type": "spotMeta"}
    data, err = hl_info_post(payload, timeout=15, desc="[spotMeta]")
    if err:
        print(f"spotMeta fetch failed: {err}")
        return None, err

    if not isinstance(data, dict):
        err = f"Unexpected payload type: {type(data).__name__}"
        print(f"spotMeta fetch failed: {err}")
        return None, err

    tokens = data.get("tokens") or []
    universe = data.get("universe") or []
    if not tokens or not universe:
        err = "spotMeta returned empty tokens/universe"
        print(f"spotMeta fetch failed: {err}")
        return None, err

    # token index -> token name
    token_name = {}
    for t in tokens:
        try:
            token_name[int(t.get("index"))] = str(t.get("name") or "").strip()
        except (TypeError, ValueError):
            continue

    name_map = {}
    for u in universe:
        try:
            market_id = int(u.get("index"))
        except (TypeError, ValueError):
            continue
        raw_name = str(u.get("name") or "").strip()
        pair = u.get("tokens") or []

        if raw_name and not raw_name.startswith("@"):
            # 少数 canonical 市场（如 PURR/USDC）自带真名，直接用
            display = raw_name
        elif len(pair) >= 2:
            base = token_name.get(int(pair[0]), "")
            quote = token_name.get(int(pair[1]), "")
            if base and quote:
                display = f"{base}/{quote}"
            elif base:
                display = base
            else:
                display = ""
        else:
            display = ""

        if display:
            name_map[f"@{market_id}"] = display

    if not name_map:
        err = "spotMeta parsed into an empty map"
        print(f"spotMeta fetch failed: {err}")
        return None, err

    return name_map, None


def load_spot_name_cache():
    """读取上一轮成功构建的现货映射缓存。"""
    if not os.path.exists(SPOT_CACHE_FILE):
        return {}
    try:
        with open(SPOT_CACHE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            cached = data.get("map")
            if isinstance(cached, dict):
                return {str(k): str(v) for k, v in cached.items()}
    except Exception as e:
        print(f"Warning: Failed to load spot name cache: {e}")
    return {}


def save_spot_name_cache(name_map):
    """把映射写入缓存文件，供 spotMeta 拉取失败时降级使用。"""
    import shutil
    try:
        temp_file = SPOT_CACHE_FILE + ".tmp"
        with open(temp_file, "w", encoding="utf-8") as f:
            json.dump({
                "updated_at": int(time.time() * 1000),
                "count": len(name_map),
                "map": name_map,
            }, f, ensure_ascii=False, indent=0)
        shutil.move(temp_file, SPOT_CACHE_FILE)
    except Exception as e:
        print(f"Warning: Failed to save spot name cache: {e}")


def resolve_coin_name(coin, spot_map):
    """
    把成交里的 coin 字段翻译成可读币名。

    规则：
      - 不以 '@' 开头（永续合约）  -> 原样返回 'HYPE'
      - '@107' 查得到映射          -> 'HYPE/USDC'
      - '@272' 查不到              -> 'SPOT#272'（明确是编号，绝不冒充币名）
    """
    raw = str(coin or "").strip()
    if not raw:
        return "未知代币"
    if not raw.startswith("@"):
        return raw

    mapped = spot_map.get(raw) if spot_map else None
    if mapped:
        return mapped

    _UNRESOLVED_SPOT.add(raw)
    return f"SPOT#{raw[1:]}"


def fetch_position_state(address):
    """获取地址当前持仓快照，用于检测「全部平仓/大幅减仓」等关键事件。"""
    payload = {"type": "clearinghouseState", "user": address}
    desc = f"[{address[:6]}…{address[-4:]}] 持仓"
    # 连接超时 10s，读超时 30s：clearinghouseState 偶发响应慢，给足时间
    data, err = hl_info_post(payload, timeout=(10, 30), desc=desc)

    if err:
        print(f"[{address}] position snapshot failed: {err}")
        return None, err

    if not isinstance(data, dict):
        return None, f"Unexpected payload type: {type(data).__name__}"

    position_count = 0
    total_notional = 0.0
    for pos in data.get("assetPositions", []):
        if pos.get("type") != "oneWay":
            continue
        p = pos.get("position", {})
        try:
            szi = float(p.get("szi", 0) or 0)
        except (ValueError, TypeError):
            szi = 0.0
        if abs(szi) < 1e-9:
            continue
        position_count += 1
        try:
            total_notional += abs(float(p.get("positionValue", 0) or 0))
        except (ValueError, TypeError):
            pass

    margin_summary = data.get("marginSummary", {})
    try:
        account_value = float(margin_summary.get("accountValue", 0) or 0)
    except (ValueError, TypeError):
        account_value = 0.0

    return {
        "position_count": position_count,
        "total_notional": total_notional,
        "account_value": account_value,
    }, None

def format_position_change_alert(address, label, prev, curr):
    """对比前后两次持仓快照，生成关键仓位异动提醒。"""
    prev_count = int(prev.get("position_count", 0) or 0)
    curr_count = int(curr.get("position_count", 0) or 0)
    prev_av = float(prev.get("account_value", 0) or 0)
    curr_av = float(curr.get("account_value", 0) or 0)
    prev_notional = float(prev.get("total_notional", 0) or 0)
    short = f"{address[:6]}...{address[-4:]}"

    # 只有之前确实持有仓位时才报警，避免首轮/空仓地址产生噪音
    if prev_count <= 0:
        return None

    all_closed = curr_count == 0
    big_reduce = (not all_closed) and curr_count < prev_count * 0.5
    funds_cleared = prev_av > 0 and curr_av <= 1e-9

    if not (all_closed or big_reduce or funds_cleared):
        return None

    if all_closed or funds_cleared:
        emoji, title = "🚨", "全部平仓 / 资金清空"
    else:
        emoji, title = "⚠️", "大幅减仓"

    lines = [f"{emoji} <b>【{title}】{label}</b> (<code>{short}</code>)"]
    lines.append(f"   持仓数量: <code>{prev_count}</code> → <code>{curr_count}</code>")
    if prev_notional > 0:
        lines.append(f"   平仓前名义价值: <code>${prev_notional:,.2f}</code>")
    if prev_av > 0 or curr_av > 0:
        lines.append(f"   账户价值: <code>${prev_av:,.2f}</code> → <code>${curr_av:,.2f}</code>")

    return "\n".join(lines)

def format_fill_message(wallet_label, address, fills, spot_map=None):
    lines = []
    short_addr = f"{address[:6]}...{address[-4:]}"
    lines.append(f"👤 <b>{wallet_label}</b> (<code>{short_addr}</code>)")
    
    # Group fills by (coin, direction)
    groups = {}
    group_order = []
    
    sorted_fills = sorted(fills, key=lambda x: x.get("time", 0))
    
    for fill in sorted_fills:
        # 现货成交的 coin 是 '@<市场编号>'，必须翻译；否则播报里会出现 '@272' 这种看不懂的代号
        coin = resolve_coin_name(fill.get("coin"), spot_map or {})
        side = fill.get("side", "")
        direction = fill.get("dir", "")
        if not direction:
            direction = "买入 (Buy)" if side == "B" else "卖出 (Sell)"
            
        group_key = (coin, direction)
        if group_key not in groups:
            groups[group_key] = []
            group_order.append(group_key)
        groups[group_key].append(fill)
        
    for group_key in group_order:
        coin, direction = group_key
        group_fills = groups[group_key]
        
        total_sz = 0.0
        total_value_usd = 0.0
        total_pnl = 0.0
        total_pct = 0.0
        has_pnl = False
        has_pct = False
        first_fill_is_first_build = False
        
        # Determine group emoji from first fill
        first_fill = group_fills[0]
        first_side = str(first_fill.get("side") or "")
        group_emoji = "🟢" if "B" in first_side or "Buy" in direction or "Long" in direction else "🔴"
        
        for fill in group_fills:
            try:
                px = float(fill.get("px", 0) or 0)
                sz = float(fill.get("sz", 0) or 0)
            except (ValueError, TypeError):
                px = 0.0
                sz = 0.0
            
            total_sz += sz
            total_value_usd += px * sz
            
            closed_pnl = fill.get("closedPnl", "0")
            try:
                pnl_val = float(closed_pnl if closed_pnl is not None else 0)
                if pnl_val != 0:
                    total_pnl += pnl_val
                    has_pnl = True
            except (ValueError, TypeError):
                pass
                
            start_pos_str = fill.get("startPosition", "0")
            try:
                start_pos = float(start_pos_str if start_pos_str is not None else 0)
                if start_pos == 0:
                    first_fill_is_first_build = True
                    has_pct = True
                else:
                    pct = (sz / abs(start_pos)) * 100
                    total_pct += pct
                    has_pct = True
            except (ValueError, TypeError):
                pass
                
        total_pct_str = ""
        if has_pct:
            if first_fill_is_first_build:
                total_pct_str = " | <b>总仓位占比: 首笔建仓</b>"
            elif total_pct > 0:
                if total_pct > 100:
                    total_pct_str = f" | <b>总仓位占比: {total_pct:.1f}% (反手/超额)</b>"
                else:
                    total_pct_str = f" | <b>总仓位占比: {total_pct:.1f}%</b>"
                    
        total_pnl_str = ""
        if has_pnl:
            total_pnl_emoji = "🟢" if total_pnl > 0 else "🔴"
            total_pnl_str = f" (总盈亏: {total_pnl_emoji}<code>${total_pnl:+.2f}</code>)"
            
        avg_px = total_value_usd / total_sz if total_sz > 0 else 0.0
        if avg_px < 0.001:
            avg_px_str = f"${avg_px:.8f}"
        elif avg_px < 1:
            avg_px_str = f"${avg_px:.4f}"
        else:
            avg_px_str = f"${avg_px:,.2f}"
            
        group_lines = []
        group_lines.append(f"  🔸 <b>{direction} | {coin} (汇总)</b>{total_pct_str}{total_pnl_str}")
        group_lines.append(f"    总量: <code>{total_sz:g}</code> | 均价: <code>{avg_px_str}</code> | 总额: <code>${total_value_usd:,.2f}</code>")
            
        lines.append("\n".join(group_lines))
        
    return "\n".join(lines)

def main():
    # 全局超时保护：如果脚本运行超过 20 分钟则强制退出
    # GitHub Actions 默认超时 6 小时，但我们不应该让脚本挂起那么久
    import signal

    def timeout_handler(signum, frame):
        print("FATAL: Script timed out after 20 minutes. Exiting with error.")
        sys.exit(1)

    # 仅在非 Windows 系统上设置 signal alarm（GitHub Actions 使用 Linux）
    if hasattr(signal, 'SIGALRM'):
        signal.signal(signal.SIGALRM, timeout_handler)
        signal.alarm(1200)  # 20 分钟

    try:
        _main_impl()
    except Exception as e:
        print(f"FATAL: Unhandled exception in main: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
    finally:
        if hasattr(signal, 'SIGALRM'):
            signal.alarm(0)  # 取消超时
        if _UNRESOLVED_SPOT:
            preview = sorted(_UNRESOLVED_SPOT)[:20]
            print(f"Warning: {len(_UNRESOLVED_SPOT)} 个现货编号未能翻译成币名（可能为新上架市场）: {preview}")

def _main_impl():
    global HL_REQUEST_DEADLINE
    # 整轮时间预算：超过就停止重试并带着错误报告收尾，避免被 20 分钟的 SIGALRM 硬杀
    HL_REQUEST_DEADLINE = time.monotonic() + HL_RUN_BUDGET_SECONDS

    seen_tids, last_update_id, position_state = load_seen_trades_and_offset()
    new_update_id = process_telegram_commands(last_update_id, seen_tids)

    # 现货市场编号 -> 币对名。必须在任何播报格式化之前准备好，
    # 否则现货成交会以 '@272' 这种编号形式播出去。
    spot_map = load_spot_name_cache()
    fresh_spot_map, spot_err = fetch_spot_name_map()
    if fresh_spot_map:
        if fresh_spot_map != spot_map:
            spot_map = fresh_spot_map
            save_spot_name_cache(spot_map)
        print(f"现货名称映射就绪：{len(spot_map)} 个市场")
    else:
        print(f"Warning: spotMeta 拉取失败（{spot_err}），降级使用本地缓存 {len(spot_map)} 条")
        if not spot_map:
            print("Warning: 无现货映射缓存，现货成交将显示为 SPOT#<编号>")

    config = load_config()
    addresses = config.get("monitored_addresses", [])

    first_run = (seen_tids is None)

    if first_run:
        print("首次运行检测：正在初始化已读交易库，本次不会发送具体交易提醒以防打扰。")
        seen_tids = {}

    position_state = position_state or {}
    updated_position_state = dict(position_state)

    all_new_fills_by_wallet = {}
    position_alerts = []
    total_new_count = 0
    errors = []

    # 使用线程池并发获取所有钱包的成交历史 + 持仓快照，大幅减少运行时间
    def fetch_single_wallet(wallet):
        addr = wallet.get("address", "").lower().strip()
        label = wallet.get("label", "未命名")
        if not addr:
            return None
        print(f"正在获取 [{label}] ({addr}) 的成交历史...")
        fills, ferr = fetch_user_fills(addr)
        pstate, perr = fetch_position_state(addr)
        return {"addr": addr, "label": label, "fills": fills, "err": ferr,
                "pstate": pstate, "perr": perr}

    with ThreadPoolExecutor(max_workers=3) as executor:
        futures = {executor.submit(fetch_single_wallet, w): w for w in addresses}
        for future in as_completed(futures):
            result = future.result()
            if result is None:
                continue
            addr = result["addr"]
            label = result["label"]
            fills = result["fills"]
            err = result["err"]
            pstate = result["pstate"]
            perr = result["perr"]

            # 1) 持仓异动检测（不依赖成交笔数，专门兜底巨量平仓）
            if perr:
                errors.append(f"[{label}] 持仓快照错误: {perr}")
            elif pstate is not None:
                updated_position_state[addr] = pstate
                if not first_run:
                    prev = position_state.get(addr)
                    if prev:
                        alert = format_position_change_alert(addr, label, prev, pstate)
                        if alert:
                            position_alerts.append(alert)

            # 2) 成交检测
            if err:
                errors.append(f"[{label}] API 错误: {err}")
                continue

            new_fills = []
            for fill in fills:
                tid = fill.get("tid")
                if not tid:
                    continue
                tid_str = str(tid)

                if first_run:
                    seen_tids[tid_str] = _fill_time_ms(fill)
                    continue

                if tid_str not in seen_tids:
                    new_fills.append(fill)
                    seen_tids[tid_str] = _fill_time_ms(fill)
                    total_new_count += 1

            if new_fills:
                all_new_fills_by_wallet[addr] = {
                    "label": label,
                    "fills": new_fills
                }
    if first_run:
        save_seen_trades_and_offset(seen_tids, new_update_id, updated_position_state)
        startup_msg = (
            "🤖 <b>Hyperliquid 监控机器人初始化成功！</b>\n\n"
            "系统已将当前历史交易归档，从现在起将实时监听最新仓位变动。\n"
            f"📊 <b>当前监控数</b>: {len(addresses)} 个钱包\n\n"
            "💡 <b>提示</b>：您现在可以通过与我对话发送指令来增减监控地址：\n"
            "• <code>/add 钱包地址 备注标签</code>\n"
            "• <code>/remove 钱包地址</code>"
        )
        send_tg_notification(startup_msg)
        send_discord_notification(startup_msg)
        print("初始化完成通知已发送。")
        return

    def send_long_msg(text):
        has_tg = bool(os.getenv("TELEGRAM_BOT_TOKEN") and os.getenv("TELEGRAM_CHAT_ID"))
        has_dc = bool(os.getenv("DISCORD_WEBHOOK_URL"))
        
        if not has_tg and not has_dc:
            print("Warning: Neither Telegram nor Discord is configured.")
            return False

        # Discord content limit is 2000, Telegram is 4096. 
        # Using 1900 to be safe for both platforms and prevent Discord from throwing 400 Bad Request.
        MAX_LEN = 1900
        all_success = True
        
        chunks = []
        while len(text) > MAX_LEN:
            idx = text.rfind('\n\n', 0, MAX_LEN)
            if idx == -1: idx = MAX_LEN
            chunks.append(text[:idx])
            text = text[idx:].lstrip()
        if text:
            chunks.append(text)
            
        for chunk in chunks:
            chunk_ok = True
            if has_tg:
                if not send_tg_notification(chunk):
                    chunk_ok = False
            if has_dc:
                if not send_discord_notification(chunk):
                    chunk_ok = False
            if not chunk_ok:
                all_success = False
            
            # Sleep slightly to prevent hitting Discord/Telegram rate limits on multiple chunks
            time.sleep(0.5)
                
        return all_success

    if total_new_count > 0 or position_alerts:
        msg_blocks = []

        if position_alerts:
            msg_blocks.append("🚨 <b>Hyperliquid 仓位异动提醒</b> (近30分钟)\n")
            msg_blocks.extend(position_alerts)

        if all_new_fills_by_wallet:
            if position_alerts:
                msg_blocks.append("🔔 <b>成交明细</b>\n")
            else:
                msg_blocks.append("🔔 <b>Hyperliquid 交易汇总提醒</b> (近30分钟)\n")

            for addr, data in all_new_fills_by_wallet.items():
                try:
                    block_text = format_fill_message(data["label"], addr, data["fills"], spot_map)
                    msg_blocks.append(block_text)
                except Exception as e:
                    errors.append(f"[{data['label']}] 格式化错误: {e}")

        full_msg = "\n\n".join(msg_blocks)
        if errors:
            full_msg += "\n\n⚠️ <b>获取警告</b>\n" + "\n".join(errors)

        success = send_long_msg(full_msg)
        if success:
            save_seen_trades_and_offset(seen_tids, new_update_id, updated_position_state)
            print("提醒推送成功。")
        else:
            print("提醒推送失败，未更新已读交易库与持仓快照。")
    else:
        print("未发现新交易或仓位异动。正在发送空状态推送...")
        status_msg = "ℹ️ <b>无新交易 / 无仓位异动</b> (近30分钟)"
        if errors:
            status_msg += "\n\n⚠️ <b>获取警告</b>\n" + "\n".join(errors)

        send_long_msg(status_msg)
        save_seen_trades_and_offset(seen_tids, new_update_id, updated_position_state)

if __name__ == "__main__":
    main()
