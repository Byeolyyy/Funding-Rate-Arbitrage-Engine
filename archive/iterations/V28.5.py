import asyncio
import ccxt.async_support as ccxt
import time
from datetime import datetime
import os
import requests
import gc
import statistics
from dotenv import load_dotenv

load_dotenv()

# ================= 💰 资金与风控配置 =================
AMOUNT_USDT = 380
DEFAULT_LEVERAGE = 12
MIN_VOLUME_24H = 20000000
FORCE_EXIT_SECONDS = 100  # 1分钟强平

BLACKLIST = ['USDC', 'USDD', 'DAI', 'BTC-PERP', 'ETH-PERP']
MAX_TAKER_FEE = 0.002    # 允许 BEAT

# ================= ✅ 核心参数 =================
LOCK_WINDOW_SECONDS = 900
TG_5MIN_WINDOW_SECONDS = 300
MISSING_TOLERANCE = 3

# ================= 🧠 阶梯止盈配置 (严格按你要求) =================
LADDER_SETTINGS = {
    # 🟢 止盈 (挂单): 比如费率1%，TP1在0.3%的位置
    "TP1_RATIO": 0.80,   "TP1_SIZE": 0.20,  # 20%仓位
    "TP2_RATIO": 1.20,   "TP2_SIZE": 0.30,  # 30%仓位
    "TP3_RATIO": 2.00,                       # 剩余50%仓位
    
    # 🔴 止损 (触发): 
    "SL1_RATIO": 0.50,   "SL1_SIZE": 0.50,
    "SL2_RATIO": 0.80,
    
    "MIN_ROI":   0.0006
}

STRATEGY_TIERS = [
    {"name": "💎 Tier-3 钻石", "rate_threshold": 0.012},
    {"name": "🥇 Tier-2 黄金", "rate_threshold": 0.007},
    {"name": "🥈 Tier-1 标配", "rate_threshold": 0.003},
]

# ================= 🔧 核心防崩工具 (保命符) =================

def safe_float(data, keys_list):
    """
    ✅ 终极防崩：无论API返回什么鬼东西，都绝不报错，只返回0
    """
    if not data: return 0.0
    # 1. 找第一层
    for k in keys_list:
        if k in data and data[k] is not None:
            try: return float(data[k])
            except: pass
    # 2. 找 info 层
    info = data.get('info', {})
    if not info: return 0.0
    for k in keys_list:
        if k in info and info[k] is not None:
            try: return float(info[k])
            except: pass
    return 0.0

def get_pos_size(p):
    # 兼容 Bybit 所有版本的 size 字段
    return safe_float(p, ['contracts', 'size', 'positionAmt', 'qty', 'side'])

def get_entry_price(p):
    # 兼容 Bybit 所有版本的 均价 字段
    return safe_float(p, ['avgPrice', 'entryPrice', 'avgEntryPrice', 'entry_price'])

def get_mark_price(p):
    return safe_float(p, ['markPrice', 'mark_price'])

def get_taker_fee(exchange, symbol: str):
    try:
        m = exchange.market(symbol)
        tk = m.get('taker')
        if tk: return float(tk)
        return safe_float(m, ['takerFeeRate', 'taker_fee_rate'])
    except: return 0.0

async def send_tg_msg(message):
    token = os.getenv('TG_BOT_TOKEN')
    chat_id = os.getenv('TG_CHAT_ID')
    if not token or not chat_id: return
    def _post():
        try:
            url = f"https://api.telegram.org/bot{token}/sendMessage"
            requests.post(url, json={'chat_id': chat_id, 'text': message, 'parse_mode': 'HTML'}, timeout=5)
        except: pass
    loop = asyncio.get_event_loop()
    await loop.run_in_executor(None, _post)

async def sync_time(exchange):
    offsets = []
    for _ in range(5):
        t1 = time.perf_counter()
        try:
            server_time = await exchange.fetch_time()
            t2 = time.perf_counter()
            rtt = (t2 - t1) * 1000
            if rtt < 300:
                estimated_server_now = server_time + (rtt / 2)
                offset = estimated_server_now - (time.time() * 1000)
                offsets.append(offset)
        except: pass
        await asyncio.sleep(0.2)
    if not offsets: return None
    return statistics.median(offsets)

async def get_real_open_price(exchange, symbol, target_time):
    for _ in range(5):
        try:
            ohlcv = await exchange.fetch_ohlcv(symbol, '1m', target_time, 2)
            for candle in ohlcv:
                if candle[0] == target_time: return float(candle[1])
        except: pass
        await asyncio.sleep(1)
    return None

def get_strategy(funding_rate, is_locked=False):
    abs_rate = abs(funding_rate)
    for tier in STRATEGY_TIERS:
        threshold = tier.get('retention_threshold', tier['rate_threshold']) if is_locked else tier['rate_threshold']
        if abs_rate >= threshold: return tier
    return None

async def check_locked_target(exchange, symbol):
    try:
        tk = get_taker_fee(exchange, symbol)
        if tk > MAX_TAKER_FEE: return None
        ticker = await exchange.fetch_ticker(symbol)
        now_ms = exchange.milliseconds()
        info = ticker.get('info', {})
        fr_str = info.get('fundingRate')
        next_time_str = info.get('nextFundingTime')
        if not fr_str or not next_time_str: return None
        rate = float(fr_str)
        next_time = int(next_time_str)
        time_left = (next_time - now_ms) / 1000
        if time_left < 0 or time_left > LOCK_WINDOW_SECONDS: return None
        strategy = get_strategy(rate, is_locked=True)
        if strategy:
            return {
                'symbol': symbol, 'rate': rate,
                'direction': 'SHORT' if rate < 0 else 'LONG',
                'strategy': strategy, 'next_time': next_time, 'time_left': time_left
            }
        return None
    except: return None

async def scan_market(exchange):
    try:
        tickers = await exchange.fetch_tickers()
        candidates = []
        now_ms = exchange.milliseconds()
        for symbol, ticker in tickers.items():
            if '/USDT' not in symbol and ':USDT' not in symbol: continue
            if any(b in symbol for b in BLACKLIST): continue
            vol = ticker.get('quoteVolume', 0)
            if vol < MIN_VOLUME_24H: continue
            tk = get_taker_fee(exchange, symbol)
            if tk > MAX_TAKER_FEE: continue
            info = ticker.get('info', {})
            fr_str = info.get('fundingRate')
            next_time_str = info.get('nextFundingTime')
            if not fr_str or not next_time_str: continue
            try:
                rate = float(fr_str); next_time = int(next_time_str)
            except: continue
            time_left = (next_time - now_ms) / 1000
            if time_left < 0 or time_left > LOCK_WINDOW_SECONDS: continue
            if abs(rate) < 0.003: continue 
            strategy = get_strategy(rate, is_locked=False)
            if strategy:
                candidates.append({
                    'symbol': symbol, 'rate': rate,
                    'direction': 'SHORT' if rate < 0 else 'LONG',
                    'strategy': strategy, 'next_time': next_time, 'time_left': time_left
                })
        candidates.sort(key=lambda x: abs(x['rate']), reverse=True)
        return candidates[0] if candidates else None
    except Exception as e:
        print(f"扫描报错: {e}")
        return None

async def main():
    print("🚀 启动初始化...")
    try:
        exchange = ccxt.bybit({
            'apiKey': os.getenv('BYBIT_API_KEY'),
            'secret': os.getenv('BYBIT_SECRET'),
            'enableRateLimit': False, 
            'options': {'defaultType': 'swap', 'adjustForTimeDifference': False, 'recvWindow': 5000}
        })
        print("🔗 下载交易对信息...")
        await asyncio.wait_for(exchange.load_markets(), timeout=20)
    except Exception as e:
        print(f"❌ 连接失败: {e}")
        return

    time_offset = await sync_time(exchange)
    if time_offset is None: time_offset = 0
    last_sync_timestamp = time.time()
    
    start_msg = (
        f"🚀 <b>新加坡光速猎人 (V28.5 终极无误版)</b>\n"
        f"策略: 挂单止盈(0.3R/0.5R/1.2R)\n"
        f"安全: 双重防崩 + 强平重试"
    )
    print(start_msg)
    await send_tg_msg(start_msg)

    locked_symbol = None
    locked_cache = {}
    final_sync_done = False
    prepared = False
    prepared_order = {}
    in_last_second_zone = False
    missing_count = 0
    tg_lock_sent = False
    tg_5min_sent = False
    
    while True:
        try:
            if time.time() - last_sync_timestamp > 300:
                print("🔄 定时校准...")
                new_offset = await sync_time(exchange)
                if new_offset is not None: time_offset = new_offset
                last_sync_timestamp = time.time()

            target = await check_locked_target(exchange, locked_symbol) if locked_symbol else await scan_market(exchange)
            
            if not target:
                missing_count += 1
                if locked_symbol and missing_count < MISSING_TOLERANCE:
                    print(f"⚠️ 目标短暂缺失({missing_count}/{MISSING_TOLERANCE})...")
                    await asyncio.sleep(0.5)
                    continue
                if locked_symbol:
                    print(f"\n🗑️ 目标 {locked_symbol} 丢失，重置...")
                    locked_symbol = None
                missing_count = 0; final_sync_done = False; prepared = False; prepared_order.clear()
                locked_cache.clear(); in_last_second_zone = False; tg_lock_sent = False; tg_5min_sent = False
                if datetime.now().second % 5 == 0:
                    print(f"[{datetime.now().strftime('%H:%M:%S')}] 📡 扫描中...", end='\r')
                await asyncio.sleep(1)
                continue
            else:
                missing_count = 0

            symbol = target['symbol']; rate = target['rate']; strat = target['strategy']
            next_time = target['next_time']; direction = target['direction']; time_left = target['time_left']

            if symbol != locked_symbol:
                locked_symbol = symbol
                final_sync_done = False; prepared = False; prepared_order.clear(); in_last_second_zone = False
                tg_lock_sent = False; tg_5min_sent = False
                try:
                    mkt = exchange.market(symbol)
                    max_qty = None
                    info = mkt.get('info', {}) or {}
                    lot = info.get('lotSizeFilter', {}) or {}
                    if lot.get('maxMktOrderQty') is not None: max_qty = float(lot['maxMktOrderQty'])
                    elif lot.get('maxTradingQty') is not None: max_qty = float(lot['maxTradingQty'])
                    if not max_qty:
                        lim = mkt.get('limits', {}).get('amount', {})
                        if lim and lim.get('max') is not None: max_qty = float(lim['max'])
                    locked_cache[symbol] = {"max_qty": max_qty}
                except: locked_cache[symbol] = {}
                print(f"\n🎯 锁定: {symbol} (T-{int(time_left)}s) | Rate:{rate*100:.3f}%")

            current_delay = 0

            if not tg_lock_sent:
                lock_msg = f"🎯 <b>锁定</b> {symbol} {rate*100:.3f}%\n模式: 交易所挂单止盈"
                await send_tg_msg(lock_msg)
                tg_lock_sent = True

            if (not tg_5min_sent) and time_left <= TG_5MIN_WINDOW_SECONDS:
                msg = f"🔔 <b>进入5分钟窗口</b>\n{symbol} T-{int(time_left)}s"
                await send_tg_msg(msg)
                tg_5min_sent = True
                try: await exchange.set_leverage(DEFAULT_LEVERAGE, symbol)
                except: pass

            if (not final_sync_done) and (time_left <= 30) and (time_left > 1.0):
                new_offset = await sync_time(exchange)
                if new_offset: time_offset = new_offset
                final_sync_done = True
                print(f"🛡️ [T-30s] 时间校准完毕")

            if time_left > 30: 
                print(f"👀 {symbol} | Rate:{rate*100:.3f}% | T-{int(time_left)}s   ", end='\r')
                await asyncio.sleep(1)
                continue

            print(f"\n⚔️ 进入发射序列: {symbol}")

            if (not prepared) and (time_left <= 5.0) and (time_left > 1.0):
                try:
                    bal = await exchange.fetch_balance()
                    usdt = float(bal['total']['USDT']) if 'USDT' in bal['total'] else 0
                    ticker = await exchange.fetch_ticker(symbol)
                    price = ticker['last']
                    
                    avail_margin = usdt * 0.95
                    qty_usdt = min(AMOUNT_USDT, avail_margin)
                    raw_amount = (qty_usdt * DEFAULT_LEVERAGE) / price
                    
                    try:
                        max_qty = (locked_cache.get(symbol, {}) or {}).get("max_qty", None)
                        if max_qty and raw_amount > max_qty: raw_amount = max_qty * 0.95
                    except: pass

                    amount = exchange.amount_to_precision(symbol, raw_amount)
                    amount_float = float(amount)
                    
                    # 计算分仓
                    qty_tp1 = float(exchange.amount_to_precision(symbol, amount_float * LADDER_SETTINGS["TP1_SIZE"]))
                    qty_tp2 = float(exchange.amount_to_precision(symbol, amount_float * LADDER_SETTINGS["TP2_SIZE"]))
                    qty_tp3 = float(exchange.amount_to_precision(symbol, amount_float - qty_tp1 - qty_tp2))
                    
                    side = 'sell' if direction == 'SHORT' else 'buy'
                    close_side = 'buy' if side == 'sell' else 'sell'
                    
                    prepared_order = {
                        "symbol": symbol, "direction": direction, "strat": strat,
                        "next_time": next_time, "current_delay": current_delay,
                        "usdt": usdt, "amount": amount,
                        "qty_tp1": qty_tp1, "qty_tp2": qty_tp2, "qty_tp3": qty_tp3,
                        "side": side, "close_side": close_side,
                    }
                    prepared = True
                    print(f"✅ [T-5s] 预备完成: {amount} (TP1:{qty_tp1} TP2:{qty_tp2} TP3:{qty_tp3})")
                except Exception as e:
                    print(f"❌ 预备失败: {e}")
                    prepared = False

            if time_left <= 1.0 and not in_last_second_zone:
                in_last_second_zone = True
                gc.disable()

            if (not prepared) and (time_left > 1.05):
                await asyncio.sleep(0.01)
                continue
            if (not prepared) and (time_left <= 1.05):
                gc.enable()
                print("❌ 未完成T-5预备，放弃本轮")
                locked_symbol = None
                await asyncio.sleep(1)
                continue

            # ================= 🔥 BUSY LOOP =================
            while True:
                server_now = (time.time() * 1000) + time_offset
                wait_ms = prepared_order["next_time"] - server_now
                
                if wait_ms <= 0:
                    fire_start = time.time()
                    try:
                        # 1. 开火
                        await exchange.create_order(
                            prepared_order["symbol"], 'market', 
                            prepared_order["side"], prepared_order["amount"]
                        )
                        latency_ms = (time.time() - fire_start) * 1000
                        gc.enable()
                        print(f"\n🚀 <b>开火!</b> 耗时: {latency_ms:.2f}ms")
                        
                        monitor_start = time.time()
                        entry_price = 0.0
                        
                        # 解包
                        symbol = prepared_order["symbol"]; close_side = prepared_order["close_side"]
                        amount = prepared_order["amount"]; side = prepared_order["side"]
                        direction = prepared_order["direction"]
                        qty_tp1 = prepared_order["qty_tp1"]; qty_tp2 = prepared_order["qty_tp2"]
                        qty_tp3 = prepared_order["qty_tp3"]

                        # 2. 获取均价 (不死不休)
                        print("⏳ 获取均价...")
                        for _ in range(15):
                            positions = await exchange.fetch_positions([symbol])
                            my_pos = next((p for p in positions if get_pos_size(p) > 0), None)
                            if my_pos:
                                entry_price = get_entry_price(my_pos)
                                if entry_price > 0: break
                            await asyncio.sleep(0.05)
                        
                        if entry_price == 0:
                            entry_price = float((await exchange.fetch_ticker(symbol))['last'])

                        # 3. 计算目标价
                        abs_rate = abs(rate)
                        min_move = LADDER_SETTINGS["MIN_ROI"]
                        
                        pct_tp1 = max(abs_rate * LADDER_SETTINGS["TP1_RATIO"], min_move)
                        pct_tp2 = max(abs_rate * LADDER_SETTINGS["TP2_RATIO"], min_move + 0.001)
                        pct_tp3 = max(abs_rate * LADDER_SETTINGS["TP3_RATIO"], min_move + 0.002)
                        pct_sl1 = max(abs_rate * LADDER_SETTINGS["SL1_RATIO"], min_move)
                        pct_sl2 = max(abs_rate * LADDER_SETTINGS["SL2_RATIO"], min_move + 0.002)

                        if side == 'sell':
                            p_tp1 = entry_price * (1 - pct_tp1)
                            p_tp2 = entry_price * (1 - pct_tp2)
                            p_tp3 = entry_price * (1 - pct_tp3)
                            p_sl1 = entry_price * (1 + pct_sl1)
                            p_sl2 = entry_price * (1 + pct_sl2)
                        else:
                            p_tp1 = entry_price * (1 + pct_tp1)
                            p_tp2 = entry_price * (1 + pct_tp2)
                            p_tp3 = entry_price * (1 + pct_tp3)
                            p_sl1 = entry_price * (1 - pct_sl1)
                            p_sl2 = entry_price * (1 - pct_sl2)

                        # 4. 挂单 (三道金牌)
                        print(f"⚡ 挂止盈单: {p_tp1:.4f} / {p_tp2:.4f} / {p_tp3:.4f}")
                        try:
                            p1_s = exchange.price_to_precision(symbol, p_tp1)
                            p2_s = exchange.price_to_precision(symbol, p_tp2)
                            p3_s = exchange.price_to_precision(symbol, p_tp3)
                            
                            tasks = [
                                exchange.create_order(symbol, 'limit', close_side, qty_tp1, p1_s, {'reduceOnly': True}),
                                exchange.create_order(symbol, 'limit', close_side, qty_tp2, p2_s, {'reduceOnly': True}),
                                exchange.create_order(symbol, 'limit', close_side, qty_tp3, p3_s, {'reduceOnly': True})
                            ]
                            await asyncio.gather(*tasks)
                            print("✅ 止盈单挂出！")
                        except Exception as e:
                            print(f"❌ 挂单失败: {e}")

                        # 5. 监控循环 (不死鸟逻辑)
                        while True:
                            held = time.time() - monitor_start

                            # 强平逻辑：超时则不断尝试平仓，直到仓位归零
                            if held >= FORCE_EXIT_SECONDS:
                                print(f"\n💀 <b>Time Up</b> -> 强平重试中...")
                                try:
                                    await exchange.cancel_all_orders(symbol)
                                    await asyncio.sleep(0.2)
                                    await exchange.create_order(symbol, 'market', close_side, amount, params={'reduceOnly': True})
                                except Exception as e: 
                                    print(f"⚠️ 强平请求出错(继续重试): {e}")
                                # 注意：这里不break，依靠下面的 position check 来决定是否 break
                            
                            try:
                                positions = await exchange.fetch_positions([symbol])
                                my_pos = next((p for p in positions if get_pos_size(p) > 0), None)
                                
                                if my_pos:
                                    entry = get_entry_price(my_pos)
                                    mark = get_mark_price(my_pos)
                                    if entry > 0 and mark > 0:
                                        if side == 'buy': pnl = (mark - entry) / entry
                                        else: pnl = (entry - mark) / entry
                                        
                                        print(f"💎 {held:.1f}s | PnL:{pnl*100:.2f}% | Orders Placed  ", end='\r')
                                        
                                        if pnl <= -pct_sl2:
                                            print(f"\n🛑 SL2 触发 -> 强平")
                                            try:
                                                await exchange.cancel_all_orders(symbol)
                                                await asyncio.sleep(0.1)
                                                await exchange.create_order(symbol, 'market', close_side, amount, params={'reduceOnly': True})
                                            except: pass
                                            # 同样不break，等待仓位确认消失
                                else:
                                    print(f"\n🎉 仓位已空 (任务完成)")
                                    break # 唯一出口：仓位真的没了
                                        
                            except Exception as e:
                                # 遇到网络错误也不退出，死循环重试
                                print(f"⚠️ 监控连接波动: {e}") 
                                await asyncio.sleep(0.5)
                            
                            await asyncio.sleep(0.2) 
                            
                        print("\n🧾 结算中...")
                        await asyncio.sleep(3) 
                        
                        real_open = await get_real_open_price(exchange, symbol, next_time)
                        final_bal = await exchange.fetch_balance()
                        final_usdt = float(final_bal['total']['USDT']) if 'USDT' in final_bal['total'] else 0
                        profit = final_usdt - prepared_order["usdt"]
                        
                        slip_msg = "N/A"
                        if real_open and entry_price > 0:
                            diff_pct = (abs(entry_price - real_open) / real_open) * 100
                            slip_msg = f"{diff_pct:.3f}% (O:{real_open})"
                        elif entry_price > 0: slip_msg = f"Unknown (Act: {entry_price})"
                        
                        report = (
                            f"📊 <b>战绩报告 (V28.5)</b>\n"
                            f"标的: {symbol} ({direction})\n"
                            f"------------------------\n"
                            f"⏱ 延迟: {latency_ms:.1f} ms\n"
                            f"🛡 安全延迟: {current_delay} ms\n"
                            f"📉 滑点: {slip_msg}\n"
                            f"💵 盈亏: {'🟢' if profit>=0 else '🔴'} {profit:+.4f} U\n"
                            f"💰 余额: {final_usdt:.2f} U\n"
                            f"------------------------\n"
                            f"策略: {strat['name']}"
                        )
                        await send_tg_msg(report)
                        
                        locked_symbol = None; final_sync_done = False; prepared = False; prepared_order.clear()
                        locked_cache.clear(); in_last_second_zone = False; missing_count = 0
                        tg_lock_sent = False; tg_5min_sent = False
                        break 

                    except Exception as e:
                        gc.enable()
                        print(f"❌ 异常: {e}")
                        await send_tg_msg(f"❌ 异常: {e}")
                        break

                elif wait_ms > 1200: await asyncio.sleep(0.05)
                elif wait_ms > 200: await asyncio.sleep(0.001)
                else: await asyncio.sleep(0)

        except Exception as main_e:
            print(f"Main Loop Error: {main_e}")
            await asyncio.sleep(5)

if __name__ == "__main__":
    asyncio.run(main())