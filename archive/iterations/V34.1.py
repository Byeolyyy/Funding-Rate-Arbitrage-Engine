import asyncio
import ccxt.async_support as ccxt
import time
from datetime import datetime
import os
import requests
import gc
import statistics
from dotenv import load_dotenv

# =========================
# 环境加载
# =========================
load_dotenv()

# =========================
# 💰 资金与风控配置
# =========================
AMOUNT_USDT = 200           # 单标的开仓金额
DEFAULT_LEVERAGE = 12       # 杠杆倍数
MAX_TARGETS = 2             # 最大并发标的数量

MIN_VOLUME_24H = 20000000   # 24H成交额过滤 (2000万)
FORCE_EXIT_SECONDS = 3      # 强平时间限制

BLACKLIST = ['USDC', 'USDD', 'DAI', 'BTC-PERP', 'ETH-PERP','BEATUSDT']

MONITOR_SLEEP = 0.05        # 监控循环间隔
API_CONCURRENCY = 8         # API 并发限制

# =========================
# 🧠 策略配置
# =========================
STRATEGY_TIERS = [
    {"name": "💎 Tier-3 钻石", "rate_threshold": 0.012, "tp": 0.015, "tp_step": 0.008, "sl": 0.008},
    {"name": "🥇 Tier-2 黄金", "rate_threshold": 0.007, "tp": 0.010, "tp_step": 0.005, "sl": 0.006},
    {"name": "🥈 Tier-1 标配", "rate_threshold": 0.003, "retention_threshold": 0.002, "tp": 0.008, "tp_step": 0.004, "sl": 0.005},
]

# =========================
# ✅ 分段止盈配置
# =========================
TP1_SECONDS = 1.0          # 1秒
TP1_RATIO = 0.70           # 1秒时平掉 70%
TP2_SECONDS = FORCE_EXIT_SECONDS  # 3秒时清仓

# =========================
# 工具函数
# =========================
async def send_tg_msg(message: str):
    token = os.getenv('TG_BOT_TOKEN')
    chat_id = os.getenv('TG_CHAT_ID')
    if not token or not chat_id:
        return

    def _post():
        try:
            url = f"https://api.telegram.org/bot{token}/sendMessage"
            payload = {'chat_id': chat_id, 'text': message, 'parse_mode': 'HTML'}
            requests.post(url, json=payload, timeout=5)
        except:
            pass

    loop = asyncio.get_event_loop()
    await loop.run_in_executor(None, _post)

async def sync_time(exchange):
    print("⏳ 正在校准时间...")
    offsets = []
    for _ in range(7):
        t1 = time.perf_counter()
        try:
            server_time = await exchange.fetch_time()
            t2 = time.perf_counter()
            rtt = (t2 - t1) * 1000
            if rtt < 200:
                estimated_server_now = server_time + (rtt / 2)
                offset = estimated_server_now - (time.time() * 1000)
                offsets.append(offset)
        except:
            pass
        await asyncio.sleep(0.15)

    if not offsets:
        return 0
    final_offset = statistics.median(offsets)
    print(f"✅ 校准完成 | 偏移修正: {final_offset:+.2f}ms")
    return final_offset

async def get_real_open_price(exchange, symbol, target_time):
    for _ in range(5):
        try:
            ohlcv = await exchange.fetch_ohlcv(symbol, '1m', target_time, 2)
            for candle in ohlcv:
                if candle[0] == target_time:
                    return float(candle[1])
        except:
            pass
        await asyncio.sleep(1)
    return None

def get_strategy(funding_rate: float, is_locked=False):
    abs_rate = abs(funding_rate)
    for tier in STRATEGY_TIERS:
        threshold = tier.get('retention_threshold', tier['rate_threshold']) if is_locked else tier['rate_threshold']
        if abs_rate >= threshold:
            return tier
    return None

def pos_size(p) -> float:
    # 兼容 ccxt 字段 / info 字段
    for k in ('size', 'contracts'):
        v = p.get(k)
        if v is not None:
            try: return float(v)
            except: pass
    info = p.get('info', {}) or {}
    for k in ('size', 'positionAmt', 'contracts', 'positionSize'):
        v = info.get(k)
        if v is not None:
            try: return float(v)
            except: pass
    return 0.0

def is_position_long(p, sz: float) -> bool:
    side = (p.get('side') or (p.get('info', {}) or {}).get('side') or '')
    if isinstance(side, str) and side:
        s = side.lower()
        if s in ('buy', 'long'): return True
        if s in ('sell', 'short'): return False
    return sz > 0

def pick_position(positions, symbol: str, direction: str | None):
    for p in positions:
        if p.get('symbol') != symbol: continue
        sz = pos_size(p)
        if abs(sz) == 0: continue
        long_flag = is_position_long(p, sz)
        if direction == 'LONG' and long_flag: return p
        if direction == 'SHORT' and (not long_flag): return p
    return None

# =========================
# ApiGate
# =========================
class ApiGate:
    def __init__(self, limit: int):
        self.sem = asyncio.Semaphore(limit)

    async def call(self, func, *args, retries=1, retry_sleep=0.05, **kwargs):
        async with self.sem:
            last_err = None
            for _ in range(retries + 1):
                try:
                    return await func(*args, **kwargs)
                except Exception as e:
                    last_err = e
                    await asyncio.sleep(retry_sleep)
            raise last_err

async def fetch_positions_safe(exchange, gate: ApiGate, symbol: str):
    try:
        return await gate.call(exchange.fetch_positions, [symbol], retries=0)
    except:
        try:
            pos_all = await gate.call(exchange.fetch_positions, retries=0)
            if not pos_all: return []
            return [p for p in pos_all if p.get('symbol') == symbol]
        except:
            return []

async def close_remaining(exchange, gate: ApiGate, symbol: str, close_side: str, direction: str):
    """
    用于 TP/SL 触发时的平仓（需要精确判断盈亏，所以仍需查询持仓）
    """
    pos_list = await fetch_positions_safe(exchange, gate, symbol)
    my_pos = pick_position(pos_list, symbol, direction)
    if not my_pos:
        return False
    sz = abs(pos_size(my_pos))
    if sz <= 0:
        return False
    close_qty = float(exchange.amount_to_precision(symbol, sz))
    try:
        await gate.call(
            exchange.create_order,
            symbol, 'market', close_side, close_qty,
            params={'reduceOnly': True},
            retries=1
        )
        return True
    except:
        return False

# =========================
# 核心逻辑
# =========================
async def scan_market(exchange, gate: ApiGate):
    try:
        tickers = await gate.call(exchange.fetch_tickers, retries=0)
        candidates = []
        now_ms = exchange.milliseconds()

        for symbol, ticker in tickers.items():
            if '/USDT' not in symbol and ':USDT' not in symbol: continue
            if any(b in symbol for b in BLACKLIST): continue

            vol = ticker.get('quoteVolume', 0) or 0
            if vol < MIN_VOLUME_24H: continue

            info = ticker.get('info', {}) or {}
            fr_str = info.get('fundingRate')
            next_time_str = info.get('nextFundingTime')
            if fr_str is None or next_time_str is None: continue

            try:
                rate = float(fr_str)
                next_time = int(next_time_str)
            except: continue

            time_left = (next_time - now_ms) / 1000
            # 只在临近结算时关注
            if time_left > 305 or time_left < 0: continue
            if abs(rate) < 0.003: continue

            strategy = get_strategy(rate, is_locked=False)
            if strategy:
                candidates.append({
                    'symbol': symbol,
                    'rate': rate,
                    'direction': 'SHORT' if rate < 0 else 'LONG',
                    'strategy': strategy,
                    'next_time': next_time,
                    'time_left': time_left
                })

        candidates.sort(key=lambda x: abs(x['rate']), reverse=True)
        return candidates[:MAX_TARGETS]
    except Exception as e:
        print(f"扫描报错: {e}")
        return []

async def revalidate_targets(exchange, gate: ApiGate, targets):
    valid = []
    print("\n🔍 临战二次校验...")
    for t in targets:
        try:
            ticker = await gate.call(exchange.fetch_ticker, t['symbol'], retries=1)
            info = ticker.get('info', {}) or {}
            fr = info.get('fundingRate')
            if fr is None: continue

            rate = float(fr)
            strat = get_strategy(rate, is_locked=True)
            if not strat:
                print(f"   ❌ {t['symbol']} 费率跌破阈值，剔除")
                continue

            t['rate'] = rate
            t['strategy'] = strat
            t['direction'] = 'SHORT' if rate < 0 else 'LONG'
            valid.append(t)
            print(f"   ✅ {t['symbol']} OK | Rate: {rate*100:.4f}%")
        except:
            continue
    return valid

async def execute_trade(exchange, gate: ApiGate, target, final_amount_usdt: float, time_offset: float):
    symbol = target['symbol']
    rate = target['rate']
    direction = target['direction']
    strat = target['strategy']
    next_time = target['next_time']

    abs_rate = abs(rate)
    
    # 👇 新增：大于 1.5% (0.015) -> 延迟 18ms
    if abs_rate >= 0.015:
        current_delay = 18
    # 👇 原有逻辑顺延
    elif abs_rate >= 0.01:
        current_delay = 10
    elif abs_rate >= 0.007:
        current_delay = 8
    elif abs_rate >= 0.005:
        current_delay = 5
    else:
        current_delay = 3
    try:
        try: await gate.call(exchange.set_leverage, DEFAULT_LEVERAGE, symbol, retries=1)
        except: pass

        ticker = await gate.call(exchange.fetch_ticker, symbol, retries=1)
        price = float(ticker['last'])
        raw_amount = (final_amount_usdt * DEFAULT_LEVERAGE) / price

        # 市价上限风控
        try:
            market = exchange.market(symbol)
            max_qty = None
            if 'info' in market and market['info'] and 'lotSizeFilter' in market['info']:
                lf = market['info']['lotSizeFilter']
                if 'maxMktOrderQty' in lf: max_qty = float(lf['maxMktOrderQty'])
                elif 'maxTradingQty' in lf: max_qty = float(lf['maxTradingQty'])
            if (not max_qty) and ('limits' in market) and market['limits']:
                max_qty = market['limits']['amount'].get('max', None)
            if max_qty and raw_amount > float(max_qty):
                raw_amount = float(max_qty) * 0.95
        except: pass

        # 计算开仓数量
        amount = float(exchange.amount_to_precision(symbol, raw_amount))
        
        side = 'sell' if direction == 'SHORT' else 'buy'
        close_side = 'buy' if side == 'sell' else 'sell'

        # 计算 TP1 (70%) 数量
        tp1_qty = float(exchange.amount_to_precision(symbol, amount * TP1_RATIO))

        print(f"⚔️ 就绪: {symbol} | {direction} | 额度:{final_amount_usdt:.1f}U | Amt:{amount} | Delay:{current_delay}ms")
        bal_start = await gate.call(exchange.fetch_balance, retries=1)
        usdt_start = float((bal_start.get('total') or {}).get('USDT') or 0)

    except Exception as e:
        print(f"❌ {symbol} 准备失败: {e}")
        return

    # BUSY LOOP
    while True:
        server_now = (time.time() * 1000) + time_offset
        wait_ms = next_time - server_now

        if wait_ms <= -current_delay:
            fire_start = time.time()
            try:
                # 🔥 开仓 (裸发)
                await exchange.create_order(symbol, 'market', side, amount)

                latency_ms = (time.time() - fire_start) * 1000
                print(f"🚀 {symbol} 开火! ({latency_ms:.1f}ms)")

                monitor_start = time.time()
                tp1_done = False
                entry_price = 0.0

                while True:
                    held = time.time() - monitor_start

                    # ✅ 1.0s：尝试平仓 70%
                    if (not tp1_done) and held >= TP1_SECONDS:
                        try:
                            # 盲平 70%
                            await gate.call(
                                exchange.create_order,
                                symbol, 'market', close_side, tp1_qty,
                                params={'reduceOnly': True},
                                retries=1
                            )
                            tp1_done = True
                            print(f"💰 {symbol} 1.0s 止盈 70%")
                        except: pass

                    # ✅ 3.0s：强制清仓 (修改点：直接盲发全量 ReduceOnly)
                    # 无论之前平了多少，这里发 Amount (100%初始量)，Exchange 会自动只平剩余部分
                    if held >= TP2_SECONDS:
                        try:
                            print(f"💀 {symbol} 3s 强平 (Blind Close)")
                            await exchange.create_order(
                                symbol, 'market', close_side, amount,
                                params={'reduceOnly': True} # 关键：只减仓
                            )
                        except Exception as e:
                            print(f"❌ {symbol} 强平发送失败: {e}")
                        break # 无论成功与否，时间到必须退出

                    # TP/SL 逻辑 (仍需查询持仓来判断 PnL)
                    try:
                        pos_list = await fetch_positions_safe(exchange, gate, symbol)
                        my_pos = pick_position(pos_list, symbol, direction)
                        if my_pos:
                            entry_price = float(my_pos.get('avgPrice') or 0)
                            mark = float(my_pos.get('markPrice') or 0)
                            if entry_price > 0 and mark > 0:
                                pnl = (mark - entry_price) / entry_price if side == 'buy' else (entry_price - mark) / entry_price
                                
                                # 如果触发盈损，调用带检查的平仓函数
                                if pnl >= strat['tp'] or pnl <= -strat['sl']:
                                    print(f"⚡ {symbol} 触发 TP/SL ({pnl*100:.2f}%)")
                                    await close_remaining(exchange, gate, symbol, close_side, direction)
                                    break
                    except: pass

                    await asyncio.sleep(MONITOR_SLEEP)

                # 结算
                await asyncio.sleep(3)
                real_open = await get_real_open_price(exchange, symbol, next_time)

                slip_msg = "N/A"
                if real_open and entry_price > 0:
                    diff = abs(entry_price - real_open) / real_open * 100
                    slip_msg = f"{diff:.3f}% (O:{real_open})"

                try:
                    bal_end = await gate.call(exchange.fetch_balance, retries=1)
                    usdt_end = float((bal_end.get('total') or {}).get('USDT') or 0)
                except: usdt_end = 0.0

                profit = usdt_end - usdt_start
                icon = '🟢' if profit >= 0 else '🔴'

                report = (
                    f"📊 <b>战绩报告 (V34.1-BlindClose)</b>\n"
                    f"标的: {symbol} ({direction})\n"
                    f"------------------------\n"
                    f"⏱ <b>延迟:</b> {latency_ms:.1f} ms\n"
                    f"🛡 <b>安全延迟:</b> {current_delay} ms\n"
                    f"📉 <b>滑点:</b> {slip_msg}\n"
                    f"💵 <b>盈亏:</b> {icon} {profit:+.4f} U\n"
                    f"💰 <b>余额:</b> {usdt_end:.2f} U\n"
                    f"------------------------\n"
                    f"策略: {strat['name']}"
                )
                await send_tg_msg(report)
                return

            except Exception as e:
                print(f"❌ {symbol} 交易异常: {e}")
                await send_tg_msg(f"❌ {symbol} 异常: {e}")
                return

        if wait_ms > 2000: await asyncio.sleep(1)
        elif wait_ms > 100: await asyncio.sleep(0.05)
        else: await asyncio.sleep(0.0001)

async def main():
    exchange = ccxt.bybit({
        'apiKey': os.getenv('BYBIT_API_KEY'),
        'secret': os.getenv('BYBIT_SECRET'),
        'enableRateLimit': False,
        'options': {'defaultType': 'swap', 'adjustForTimeDifference': False, 'recvWindow': 5000}
    })

    gate = ApiGate(API_CONCURRENCY)
    await exchange.load_markets()

    try:
        await gate.call(exchange.set_position_mode, False, retries=0)
        print("✅ 已尝试设置单向持仓模式")
    except: pass

    time_offset = await sync_time(exchange)

    start_msg = (f"🚀 <b>新加坡光速猎人 (V34.1 盲平版)</b>\n"
                 f"策略: TP 1s(70%) / 3s(全量盲发) | 双开:{MAX_TARGETS}")
    print(start_msg)
    await send_tg_msg(start_msg)

    locked_targets = []
    notification_sent = False

    while True:
        try:
            # 1. 扫描阶段
            if not locked_targets:
                candidates = await scan_market(exchange, gate)
                if candidates:
                    locked_targets = candidates
                    msg_text = f"🎯 <b>锁定 {len(locked_targets)} 个目标</b>\n"
                    for t in locked_targets:
                        msg_text += f"- {t['symbol']} ({t['rate']*100:.2f}%)\n"
                        print(f"🔒 {t['symbol']} | Rate:{t['rate']*100:.3f}% | T-{int(t['time_left'])}s")
                    if (not notification_sent) and locked_targets[0]['time_left'] <= 300:
                        await send_tg_msg(msg_text)
                        notification_sent = True
                else:
                    if datetime.now().second % 3 == 0:
                        print(f"[{datetime.now().strftime('%H:%M:%S')}] 📡 扫描中 (20M+)...", end='\r')
                    await asyncio.sleep(1)
                    continue

            # 2. 等待阶段
            now_ms = exchange.milliseconds()
            for t in locked_targets:
                t['time_left'] = (t['next_time'] - now_ms) / 1000
            min_left = min(t['time_left'] for t in locked_targets)

            if min_left > 30:
                if int(min_left) % 60 == 30:
                    time_offset = await sync_time(exchange)
                print(f"👀 锁定中 ({len(locked_targets)}) | 最近 T-{int(min_left)}s   ", end='\r')
                await asyncio.sleep(1)
                continue

            # 3. 战斗阶段
            print(f"\n⚔️ 启动战斗 | targets={len(locked_targets)}")
            locked_targets = await revalidate_targets(exchange, gate, locked_targets)
            if not locked_targets:
                print("❌ 目标全部失效，重新扫描")
                notification_sent = False
                continue

            # 资金分配
            bal = await gate.call(exchange.fetch_balance, retries=1)
            total_usdt = float((bal.get('total') or {}).get('USDT') or 0)
            avail_margin = total_usdt * 0.95

            needed_total = len(locked_targets) * AMOUNT_USDT
            if avail_margin >= needed_total:
                per_order_amount = AMOUNT_USDT
            else:
                per_order_amount = avail_margin / len(locked_targets)
                print(f"⚠️ 余额不足，降级为: {per_order_amount:.2f}U/单")

            gc.disable()
            tasks = [
                asyncio.create_task(execute_trade(exchange, gate, t, per_order_amount, time_offset))
                for t in locked_targets
            ]
            await asyncio.gather(*tasks)
            gc.enable()

            print("\n🏁 本轮结束，重新扫描")
            locked_targets = []
            notification_sent = False
            await asyncio.sleep(5)

        except Exception as e:
            try: gc.enable()
            except: pass
            print(f"Main Loop Error: {e}")
            await asyncio.sleep(5)

if __name__ == "__main__":
    asyncio.run(main())