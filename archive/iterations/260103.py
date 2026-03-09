# -*- coding: utf-8 -*-
import asyncio
import ccxt.async_support as ccxt
import time
from datetime import datetime
import os
import requests
import gc
import statistics
from dotenv import load_dotenv

# Load env
load_dotenv()

# ================= 💰 资金与风控配置 =================
AMOUNT_USDT = 350           # 单次开仓金额 (USDT)
DEFAULT_LEVERAGE = 12       # 杠杆倍数
MIN_VOLUME_24H = 20000000   # 最小24H成交量过滤
FORCE_EXIT_SECONDS = 150    # 【强平时间】: 180秒后不管盈亏强制市价平仓

BLACKLIST = ['USDC', 'USDD', 'DAI', 'BTC-PERP', 'ETH-PERP']
MAX_TAKER_FEE = 0.002       # 最大允许 Taker 费率

# ================= ✅ 核心参数 =================
LOCK_WINDOW_SECONDS = 900
TG_5MIN_WINDOW_SECONDS = 300
MISSING_TOLERANCE = 3

# ================= 🧠 止盈止损配置 =================
LADDER_SETTINGS = {
    # 🟢 挂单止盈 (Limit ReduceOnly)
    "TP1_RATIO": 0.80,   "TP1_SIZE": 0.20,  # 已修复: 补逗号
    "TP2_RATIO": 1.10,   "TP2_SIZE": 0.30,  # 已修复: 补逗号
    "TP3_RATIO": 1.50,   "TP3_SIZE": 0.40,
    "TP4_RATIO": 2.00,   # 剩余部分
    
    # 🔴 交易所止损 (SetTradingStop)
    "SL_RATIO": 0.35,    # 已修复: 补逗号
    
    "MIN_ROI":   0.0006  # 最小波动保护
}

STRATEGY_TIERS = [
    {"name": "💎 Tier-3 钻石", "rate_threshold": 0.012},
    {"name": "🥇 Tier-2 黄金", "rate_threshold": 0.007},
    {"name": "🥈 Tier-1 标配", "rate_threshold": 0.003},
]

# ================= 🔧 核心工具函数 =================

def safe_float(data, keys_list):
    if not data: return 0.0
    for k in keys_list:
        if k in data and data[k] is not None:
            try: return float(data[k])
            except: pass
    info = data.get('info', {})
    if not info: return 0.0
    for k in keys_list:
        if k in info and info[k] is not None:
            try: return float(info[k])
            except: pass
    return 0.0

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
        for i in range(3):
            try:
                url = f"https://api.telegram.org/bot{token}/sendMessage"
                resp = requests.post(url, json={'chat_id': chat_id, 'text': message, 'parse_mode': 'HTML'}, timeout=10)
                if resp.status_code == 200: break
            except: time.sleep(1)
                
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

# ================= 📡 市场扫描逻辑 =================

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
        print(f"Scan Error: {e}")
        return None

# ================= 🚀 主程序 =================

async def main():
    print(">>> BOT STARTING (FINAL VERSION)...")
    try:
        exchange = ccxt.bybit({
            'apiKey': os.getenv('BYBIT_API_KEY'),
            'secret': os.getenv('BYBIT_SECRET'),
            'enableRateLimit': False, 
            'options': {
                'defaultType': 'swap', 
                'adjustForTimeDifference': False, 
                'recvWindow': 5000,
                'positionIdx': 0 # Force One-Way Mode
            }
        })
        print(">>> Connected.")
        await asyncio.wait_for(exchange.load_markets(), timeout=20)
    except Exception as e:
        print(f"Connect Fail: {e}")
        return

    time_offset = await sync_time(exchange)
    if time_offset is None: time_offset = 0
    last_sync_timestamp = time.time()
    
    await send_tg_msg(f"🛡️ <b>光速猎人 (在线)</b>\n配置: {AMOUNT_USDT}U x {DEFAULT_LEVERAGE}\n强平: {FORCE_EXIT_SECONDS}s")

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
            # 1. Sync Time
            if time.time() - last_sync_timestamp > 300:
                new_offset = await sync_time(exchange)
                if new_offset is not None: time_offset = new_offset
                last_sync_timestamp = time.time()

            # 2. Scan
            target = await check_locked_target(exchange, locked_symbol) if locked_symbol else await scan_market(exchange)
            
            if not target:
                missing_count += 1
                if locked_symbol and missing_count < MISSING_TOLERANCE:
                    await asyncio.sleep(0.5)
                    continue
                if locked_symbol:
                    print(f"\nTarget Lost: {locked_symbol}")
                    locked_symbol = None
                missing_count = 0; final_sync_done = False; prepared = False; prepared_order.clear()
                locked_cache.clear(); in_last_second_zone = False; tg_lock_sent = False; tg_5min_sent = False
                if datetime.now().second % 5 == 0:
                    print(f"[{datetime.now().strftime('%H:%M:%S')}] Scanning...", end='\r')
                await asyncio.sleep(1)
                continue
            else:
                missing_count = 0

            symbol = target['symbol']; rate = target['rate']; strat = target['strategy']
            next_time = target['next_time']; direction = target['direction']; time_left = target['time_left']

            # 3. Lock Target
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
                print(f"\n>>> Locked: {symbol} (T-{int(time_left)}s) | Rate:{rate*100:.3f}%")

            # 4. Notify
            if not tg_lock_sent:
                await send_tg_msg(f"🎯 <b>锁定目标</b> {symbol} {rate*100:.3f}%")
                tg_lock_sent = True

            if (not tg_5min_sent) and time_left <= TG_5MIN_WINDOW_SECONDS:
                await send_tg_msg(f"🔔 <b>5分钟预警</b>\n{symbol} T-{int(time_left)}s")
                tg_5min_sent = True
                try: await exchange.set_leverage(DEFAULT_LEVERAGE, symbol)
                except: pass

            # 5. Countdown
            if (not final_sync_done) and (time_left <= 30) and (time_left > 1.0):
                new_offset = await sync_time(exchange)
                if new_offset: time_offset = new_offset
                final_sync_done = True
                print(f"T-30s Sync Done")

            if time_left > 30: 
                print(f"Watching {symbol} | Rate:{rate*100:.3f}% | T-{int(time_left)}s   ", end='\r')
                await asyncio.sleep(1)
                continue

            print(f"\n>>> Launch Sequence: {symbol}")

            # 6. Prepare Order (T-5s)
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
                    
                    qty_tp1 = float(exchange.amount_to_precision(symbol, amount_float * LADDER_SETTINGS["TP1_SIZE"]))
                    qty_tp2 = float(exchange.amount_to_precision(symbol, amount_float * LADDER_SETTINGS["TP2_SIZE"]))
                    qty_tp3 = float(exchange.amount_to_precision(symbol, amount_float * LADDER_SETTINGS["TP3_SIZE"]))
                    qty_tp4 = float(exchange.amount_to_precision(symbol, amount_float - qty_tp1 - qty_tp2 - qty_tp3))
                    
                    side = 'sell' if direction == 'SHORT' else 'buy'
                    close_side = 'buy' if side == 'sell' else 'sell'
                    
                    # 关键修复：获取 ID
                    market_info = exchange.market(symbol)
                    raw_symbol_id = market_info['id'] 
                    
                    prepared_order = {
                        "symbol": symbol, "direction": direction, "strat": strat,
                        "next_time": next_time, 
                        "usdt": usdt, "amount": amount,
                        "qty_tp1": qty_tp1, "qty_tp2": qty_tp2, "qty_tp3": qty_tp3, "qty_tp4": qty_tp4,
                        "side": side, "close_side": close_side,
                        "raw_symbol": raw_symbol_id 
                    }
                    prepared = True
                    print(f"✅ Prepared: {amount} {symbol} (Raw: {raw_symbol_id})")
                except Exception as e:
                    print(f"Prepare Fail: {e}")
                    prepared = False

            if time_left <= 1.0 and not in_last_second_zone:
                in_last_second_zone = True
                gc.disable()

            if (not prepared) and (time_left > 1.05):
                await asyncio.sleep(0.01)
                continue
            if (not prepared) and (time_left <= 1.05):
                gc.enable()
                print("Skipped (Not Prepared)")
                locked_symbol = None
                await asyncio.sleep(1)
                continue

            # ================= FIRE LOOP =================
            while True:
                server_now = (time.time() * 1000) + time_offset
                wait_ms = prepared_order["next_time"] - server_now
                
                if wait_ms <= 0:
                    fire_start = time.time()
                    try:
                        # -----------------------------------------------------------
                        # A. FIRE
                        # -----------------------------------------------------------
                        symbol = prepared_order["symbol"]
                        raw_symbol = prepared_order["raw_symbol"]
                        
                        await exchange.create_order(
                            symbol, 'market', 
                            prepared_order["side"], prepared_order["amount"],
                            params={'positionIdx': 0} 
                        )
                        latency_ms = (time.time() - fire_start) * 1000
                        gc.enable()
                        print(f"\n🚀 FIRED! Latency: {latency_ms:.2f}ms")
                        
                        monitor_start = time.time()
                        
                        # -----------------------------------------------------------
                        # B. WAIT FOR POSITION SYNC
                        # -----------------------------------------------------------
                        print("⏳ Waiting for Position Sync...")
                        confirmed_pos = None
                        entry_price = 0.0
                        
                        for _ in range(16):
                            try:
                                raw = await exchange.private_get_v5_position_list({
                                    'category': 'linear',
                                    'symbol': raw_symbol
                                })
                                if 'result' in raw and 'list' in raw['result']:
                                    for p in raw['result']['list']:
                                        if int(p['positionIdx']) == 0 and float(p['size']) > 0:
                                            confirmed_pos = p
                                            entry_price = float(p['avgPrice'])
                                            break
                            except: pass
                            
                            if confirmed_pos: break
                            await asyncio.sleep(0.5)
                        
                        if not confirmed_pos or entry_price == 0:
                            print("⚠️ Warning: Position fetch timeout. Using Ticker Price.")
                            try:
                                cur_ticker = await exchange.fetch_ticker(symbol)
                                entry_price = float(cur_ticker['last'])
                            except: pass
                        else:
                            print(f"✅ Position Synced. Entry: {entry_price}")

                        # -----------------------------------------------------------
                        # C. SET STOP LOSS
                        # -----------------------------------------------------------
                        sl_success = False
                        if entry_price > 0:
                            abs_rate = abs(rate)
                            min_move = LADDER_SETTINGS["MIN_ROI"]
                            pct_sl = max(abs_rate * LADDER_SETTINGS["SL_RATIO"], min_move)
                            
                            if prepared_order["side"] == 'sell':
                                p_sl = entry_price * (1 + pct_sl)
                            else:
                                p_sl = entry_price * (1 - pct_sl)
                                
                            sl_str = exchange.price_to_precision(symbol, p_sl)
                            
                            # Method 1: Native V5
                            try:
                                await exchange.private_post_v5_position_trading_stop({
                                    'category': 'linear', 'symbol': raw_symbol,
                                    'stopLoss': sl_str, 'positionIdx': 0, 'tpslMode': 'Full'
                                })
                                print(f"✅ Native SL Set: {sl_str}")
                                sl_success = True
                            except Exception as e:
                                print(f"⚠️ Native SL Failed: {e}")

                            # Method 2: Trigger Fallback
                            if not sl_success:
                                print("👉 Setting Fallback SL...")
                                try:
                                    await exchange.create_order(symbol, 'market', prepared_order["close_side"], 
                                        prepared_order["amount"], 
                                        params={
                                            'stopPrice': sl_str, 'basePrice': str(entry_price),
                                            'reduceOnly': True, 'positionIdx': 0, 'triggerBy': 'LastPrice'
                                        })
                                    print(f"✅ Fallback SL Set: {sl_str}")
                                    sl_success = True
                                except Exception as e:
                                    print(f"❌ ALL SL FAILED: {e}")
                                    await send_tg_msg(f"🆘 <b>止损设置失败</b> {symbol}\nAPI Error: {str(e)[:50]}")
                        else:
                             print("❌ Fatal: Entry Price is 0. Cannot set SL.")

                        # -----------------------------------------------------------
                        # D. SET TAKE PROFIT
                        # -----------------------------------------------------------
                        if entry_price > 0:
                            print("⚡ Setting TPs...")
                            try:
                                pct_tp1 = max(abs_rate * LADDER_SETTINGS["TP1_RATIO"], min_move)
                                pct_tp2 = max(abs_rate * LADDER_SETTINGS["TP2_RATIO"], min_move + 0.001)
                                pct_tp3 = max(abs_rate * LADDER_SETTINGS["TP3_RATIO"], min_move + 0.002)
                                pct_tp4 = max(abs_rate * LADDER_SETTINGS["TP4_RATIO"], min_move + 0.003)

                                if prepared_order["side"] == 'sell':
                                    p_tp1 = entry_price * (1 - pct_tp1); p_tp2 = entry_price * (1 - pct_tp2)
                                    p_tp3 = entry_price * (1 - pct_tp3); p_tp4 = entry_price * (1 - pct_tp4)
                                else:
                                    p_tp1 = entry_price * (1 + pct_tp1); p_tp2 = entry_price * (1 + pct_tp2)
                                    p_tp3 = entry_price * (1 + pct_tp3); p_tp4 = entry_price * (1 + pct_tp4)

                                tp_params = {'reduceOnly': True, 'positionIdx': 0} 
                                tasks = [
                                    exchange.create_order(symbol, 'limit', prepared_order["close_side"], prepared_order["qty_tp1"], exchange.price_to_precision(symbol, p_tp1), tp_params),
                                    exchange.create_order(symbol, 'limit', prepared_order["close_side"], prepared_order["qty_tp2"], exchange.price_to_precision(symbol, p_tp2), tp_params),
                                    exchange.create_order(symbol, 'limit', prepared_order["close_side"], prepared_order["qty_tp3"], exchange.price_to_precision(symbol, p_tp3), tp_params),
                                    exchange.create_order(symbol, 'limit', prepared_order["close_side"], prepared_order["qty_tp4"], exchange.price_to_precision(symbol, p_tp4), tp_params)
                                ]
                                await asyncio.gather(*tasks, return_exceptions=True)
                                print("✅ TPs Set.")
                            except Exception as e:
                                print(f"TP Fail: {e}")

                        # -----------------------------------------------------------
                        # E. MONITOR
                        # -----------------------------------------------------------
                        print("🛡️ Monitoring...")
                        while True:
                            held = time.time() - monitor_start

                            # Force Exit
                            if held >= FORCE_EXIT_SECONDS:
                                print(f"\n💀 Timeout ({held:.1f}s) -> Force Closing!")
                                try:
                                    try: await exchange.cancel_all_orders(symbol, params={'category': 'linear'})
                                    except: pass
                                    
                                    check_pos = await exchange.private_get_v5_position_list({'category':'linear','symbol':raw_symbol})
                                    size = 0
                                    for p in check_pos['result']['list']:
                                        if int(p['positionIdx']) == 0: size = float(p['size'])
                                    
                                    if size == 0: size = float(prepared_order["amount"])

                                    await exchange.create_order(symbol, 'market', prepared_order["close_side"], size, params={'reduceOnly': True, 'positionIdx': 0})
                                    print("✅ Force Close Sent.")
                                    break
                                except Exception as e:
                                    print(f"Force Close Error: {e}")
                                    break
                            
                            try:
                                check_pos = await exchange.private_get_v5_position_list({'category':'linear','symbol':raw_symbol})
                                size = 0
                                pnl = 0
                                for p in check_pos['result']['list']:
                                    if int(p['positionIdx']) == 0: 
                                        size = float(p['size'])
                                        pnl = float(p['unrealizedPnl'])
                                
                                if size == 0:
                                    print(f"\n🎉 Position Closed.")
                                    break
                                else:
                                    print(f"💎 {held:.1f}s | PnL: {pnl} | SL: {'✅' if sl_success else '❌'} ", end='\r')
                            except: pass
                            await asyncio.sleep(0.5) 

                        # -----------------------------------------------------------
                        # F. REPORT
                        # -----------------------------------------------------------
                        print("\n🧾 Generating Report...")
                        await asyncio.sleep(2) 
                        real_open = await get_real_open_price(exchange, symbol, next_time)
                        final_bal = await exchange.fetch_balance()
                        final_usdt = float(final_bal['total']['USDT']) if 'USDT' in final_bal['total'] else 0
                        profit = final_usdt - prepared_order["usdt"]
                        
                        slip_msg = "N/A"
                        if real_open and entry_price > 0:
                            diff_pct = (abs(entry_price - real_open) / real_open) * 100
                            slip_msg = f"{diff_pct:.3f}%"
                        
                        report = (
                            f"📊 <b>交易结束</b>\n"
                            f"标的: {symbol} ({direction})\n"
                            f"⏱ 延迟: {latency_ms:.1f} ms\n"
                            f"🛡 止损设置: {'✅' if sl_success else '❌'}\n"
                            f"📉 滑点: {slip_msg}\n"
                            f"💵 盈亏: {'🟢' if profit>=0 else '🔴'} {profit:+.4f} U\n"
                            f"💰 余额: {final_usdt:.2f} U"
                        )
                        await send_tg_msg(report)
                        locked_symbol = None; final_sync_done = False; prepared = False; prepared_order.clear()
                        locked_cache.clear(); in_last_second_zone = False; missing_count = 0
                        tg_lock_sent = False; tg_5min_sent = False
                        break 

                    except Exception as e:
                        gc.enable()
                        print(f"\n❌ CRITICAL EXCEPTION: {e}")
                        await send_tg_msg(f"❌ CRITICAL: {e}")
                        try: await exchange.cancel_all_orders(prepared_order.get("symbol"))
                        except: pass
                        break

                elif wait_ms > 1200: await asyncio.sleep(0.05)
                elif wait_ms > 200: await asyncio.sleep(0.001)
                else: await asyncio.sleep(0)

        except Exception as main_e:
            print(f"Main Loop Error: {main_e}")
            await asyncio.sleep(5)

if __name__ == "__main__":
    asyncio.run(main())