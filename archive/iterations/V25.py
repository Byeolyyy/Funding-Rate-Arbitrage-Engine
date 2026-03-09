import asyncio
import ccxt.async_support as ccxt
import time
from datetime import datetime
import os
import requests
import gc 
import statistics
from dotenv import load_dotenv

# 加载 .env
load_dotenv()

# ================= 💰 资金与风控配置 =================
AMOUNT_USDT = 300           # 单次开仓本金
DEFAULT_LEVERAGE = 12       # 杠杆倍数

# ✅ 筛选回滚(V22)：只看成交额，门槛 2000万
MIN_VOLUME_24H = 20000000   

FORCE_EXIT_SECONDS = 3      # 3秒强平

# 🚫 黑名单
BLACKLIST = ['USDC', 'USDD', 'DAI', 'BTC-PERP', 'ETH-PERP']

# ================= 🧠 策略配置 =================
STRATEGY_TIERS = [
    {
        "name": "💎 Tier-3 钻石",
        "rate_threshold": 0.012,
        "tp": 0.015, "tp_step": 0.008, "sl": 0.008
    },
    {
        "name": "🥇 Tier-2 黄金",
        "rate_threshold": 0.007,
        "tp": 0.010, "tp_step": 0.005, "sl": 0.006
    },
    {
        "name": "🥈 Tier-1 标配",
        "rate_threshold": 0.003,        # 门槛 0.3%
        "retention_threshold": 0.002,   
        "tp": 0.008, "tp_step": 0.004, "sl": 0.005
    }
]

async def send_tg_msg(message):
    token = os.getenv('TG_BOT_TOKEN')
    chat_id = os.getenv('TG_CHAT_ID')
    if not token or not chat_id: return
    def _post():
        try:
            url = f"https://api.telegram.org/bot{token}/sendMessage"
            payload = {'chat_id': chat_id, 'text': message, 'parse_mode': 'HTML'}
            requests.post(url, json=payload, timeout=5)
        except: pass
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
        except: pass
        await asyncio.sleep(0.15)
    
    if not offsets: return 0
    final_offset = statistics.median(offsets)
    print(f"✅ 校准完成 | 偏移修正: {final_offset:+.2f}ms")
    return final_offset

# ✅ 修复滑点 N/A：改用 1m K线
async def get_real_open_price(exchange, symbol, target_time):
    print(f"🔍 正在获取 {symbol} 理论开盘价...")
    for i in range(5):
        try:
            ohlcv = await exchange.fetch_ohlcv(symbol, '1m', target_time, 2)
            for candle in ohlcv:
                if candle[0] == target_time:
                    return float(candle[1])
        except Exception: pass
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
        ticker = await exchange.fetch_ticker(symbol)
        now_ms = exchange.milliseconds()
        info = ticker.get('info', {})
        fr_str = info.get('fundingRate')
        next_time_str = info.get('nextFundingTime')
        if not fr_str or not next_time_str: return None
        rate = float(fr_str)
        next_time = int(next_time_str)
        time_left = (next_time - now_ms) / 1000
        if time_left < 0: return None
        
        strategy = get_strategy(rate, is_locked=True)
        if strategy:
            return {
                'symbol': symbol, 'rate': rate,
                'direction': 'SHORT' if rate < 0 else 'LONG',
                'strategy': strategy, 'next_time': next_time, 'time_left': time_left
            }
        else: return None
    except: return None

async def scan_market(exchange):
    try:
        tickers = await exchange.fetch_tickers()
        candidates = []
        now_ms = exchange.milliseconds()
        
        for symbol, ticker in tickers.items():
            if '/USDT' not in symbol and ':USDT' not in symbol: continue
            
            is_black = False
            for b in BLACKLIST:
                if b in symbol: is_black = True; break
            if is_black: continue

            # ✅ 回滚：只检查成交额 (2000万)
            vol = ticker.get('quoteVolume', 0)
            if vol < MIN_VOLUME_24H: continue
            
            info = ticker.get('info', {})
            fr_str = info.get('fundingRate')
            next_time_str = info.get('nextFundingTime')
            if not fr_str or not next_time_str: continue
            try:
                rate = float(fr_str)
                next_time = int(next_time_str)
            except: continue
            
            time_left = (next_time - now_ms) / 1000
            if time_left > 305 or time_left < 0: continue
            
            if abs(rate) < 0.003: continue 
            
            strategy = get_strategy(rate, is_locked=False)
            if strategy:
                candidates.append({
                    'symbol': symbol, 'rate': rate,
                    'direction': 'SHORT' if rate < 0 else 'LONG',
                    'strategy': strategy, 'next_time': next_time, 'time_left': time_left
                })
        
        candidates.sort(key=lambda x: abs(x['rate']), reverse=True)
        
        # ✅ 回滚：不再检查盘口深度，直接返回第一名
        if candidates: return candidates[0]
        return None
    except Exception as e:
        print(f"扫描报错: {e}")
        return None

async def main():
    # ✅ 回滚：使用默认网络配置 (不强制指定URL)
    exchange = ccxt.bybit({
        'apiKey': os.getenv('BYBIT_API_KEY'),
        'secret': os.getenv('BYBIT_SECRET'),
        'enableRateLimit': False, 
        'options': {
            'defaultType': 'swap', 
            'adjustForTimeDifference': False,
            'recvWindow': 5000
        }
    })

    await exchange.load_markets()
    time_offset = await sync_time(exchange)
    
    start_msg = f"🚀 <b>新加坡光速猎人 (V25.0 定制版)</b>\n筛选: 20M+只看量 | 延迟: 11/5/3ms"
    print(start_msg)
    await send_tg_msg(start_msg)

    locked_symbol = None
    notification_sent = False
    
    while True:
        try:
            target = None
            if locked_symbol:
                target = await check_locked_target(exchange, locked_symbol)
            else:
                target = await scan_market(exchange)
            
            if not target:
                if locked_symbol:
                    print(f"\n🗑️ 目标 {locked_symbol} 丢失...")
                    locked_symbol = None
                    notification_sent = False
                
                if datetime.now().second == 30: 
                     time_offset = await sync_time(exchange)
                
                if datetime.now().second % 3 == 0:
                    print(f"[{datetime.now().strftime('%H:%M:%S')}] 📡 扫描中 (门槛0.3% / 20M)...", end='\r')
                await asyncio.sleep(1)
                continue

            symbol = target['symbol']
            rate = target['rate']
            strat = target['strategy']
            next_time = target['next_time']
            direction = target['direction']
            time_left = target['time_left']

            if symbol != locked_symbol:
                locked_symbol = symbol
                notification_sent = False
                print(f"\n🎯 <b>锁定: {symbol}</b> (T-{int(time_left)}s) | {direction} | Rate: {rate*100:.3f}%")
            
            # ✅ 定制：三级延迟逻辑 (严格执行你的要求)
            abs_rate = abs(rate)
            if abs_rate > 0.01:
                current_delay = 11      # > 1% : 11ms
            elif abs_rate >= 0.005:
                current_delay = 5       # 0.5% - 1% : 5ms
            else:
                current_delay = 3       # < 0.5% : 3ms (保留3ms缓冲)

            if not notification_sent and time_left <= 300:
                msg = (
                    f"🔔 <b>目标锁定 (T-{int(time_left)}s)</b>\n"
                    f"标的: <code>{symbol}</code>\n"
                    f"方向: <b>{direction}</b>\n"
                    f"费率: <b>{rate*100:.4f}%</b>\n"
                    f"计划延迟: {current_delay} ms"
                )
                await send_tg_msg(msg)
                notification_sent = True
                try: await exchange.set_leverage(DEFAULT_LEVERAGE, symbol)
                except: pass

            if time_left > 30: 
                if int(time_left) % 60 == 30: 
                    time_offset = await sync_time(exchange)
                print(f"👀 {symbol} | Rate:{rate*100:.3f}% | T-{int(time_left)}s   ", end='\r')
                await asyncio.sleep(1)
                continue

            # ================= ⚔️ 战斗序列 =================
            print(f"\n⚔️ <b>进入发射序列: {symbol}</b>")
            await exchange.fetch_time()

            bal = await exchange.fetch_balance()
            usdt = float(bal['total']['USDT']) if 'USDT' in bal['total'] else 0
            ticker = await exchange.fetch_ticker(symbol)
            price = ticker['last']
            
            avail_margin = usdt * 0.95
            qty_usdt = min(AMOUNT_USDT, avail_margin)
            raw_amount = (qty_usdt * DEFAULT_LEVERAGE) / price
            
            # ✅ 修复 10001 报错：优先检查市价单上限
            try:
                market = exchange.market(symbol)
                max_qty = None
                
                # 优先 maxMktOrderQty
                if 'info' in market and 'lotSizeFilter' in market['info']:
                    if 'maxMktOrderQty' in market['info']['lotSizeFilter']:
                        max_qty = float(market['info']['lotSizeFilter']['maxMktOrderQty'])
                    elif 'maxTradingQty' in market['info']['lotSizeFilter']:
                        max_qty = float(market['info']['lotSizeFilter']['maxTradingQty'])
                
                if not max_qty and 'limits' in market and 'amount' in market['limits']:
                    max_qty = market['limits']['amount']['max']
                
                # 超限自动修正 (打95折)
                if max_qty and raw_amount > max_qty:
                    raw_amount = max_qty * 0.95
                    print(f"⚠️ [风控触发] 数量修正: {raw_amount}")
            except Exception as e:
                print(f"⚠️ 风控警告: {e}")

            amount = exchange.amount_to_precision(symbol, raw_amount)
            # ✅ 定制：止盈 80% (你的要求)
            half_amount = float(amount) * 0.7
            half_amount_str = exchange.amount_to_precision(symbol, half_amount)
            
            side = 'sell' if direction == 'SHORT' else 'buy'
            close_side = 'buy' if side == 'sell' else 'sell'
            
            print(f"📝 预备: {side} {amount} | Delay: {current_delay}ms | Offset: {time_offset:.2f}ms")
            print("🚫 <b>禁用垃圾回收 (GC Disabled)</b>")
            gc.disable()

            # 🔥 BUSY LOOP 🔥
            while True:
                server_now = (time.time() * 1000) + time_offset
                wait_ms = next_time - server_now
                
                if wait_ms <= -current_delay:
                    fire_start = time.time()
                    try:
                        order = await exchange.create_order(symbol, 'market', side, amount)
                        latency_ms = (time.time() - fire_start) * 1000
                        gc.enable()
                        print(f"\n🚀 <b>开火!</b> 耗时: {latency_ms:.2f}ms | GC已恢复")
                        
                        # ================= 🛡️ 生存模式 =================
                        monitor_start = time.time()
                        step1_done = False
                        entry_price = 0.0
                        
                        while True:
                            held = time.time() - monitor_start
                            
                            # ✅ 1s 盲平 70%
                            if held >= 1.0 and not step1_done:
                                try:
                                    await exchange.create_order(symbol, 'market', close_side, half_amount_str, params={'reduceOnly': True})
                                    step1_done = True
                                    print(f"\n💰 1.0s 盲平 70%")
                                except: pass

                            # 强平
                            if held >= FORCE_EXIT_SECONDS:
                                print(f"\n💀 <b>Time Up</b>")
                                try: await exchange.create_order(symbol, 'market', close_side, amount, params={'reduceOnly': True})
                                except: pass
                                break
                            
                            # 监控
                            try:
                                positions = await exchange.fetch_positions([symbol])
                                my_pos = next((p for p in positions if float(p['size']) > 0), None)
                                
                                if my_pos:
                                    entry_price = float(my_pos['avgPrice'])
                                    mark = float(my_pos['markPrice'])
                                    
                                    if side == 'buy': pnl_pct = (mark - entry_price) / entry_price
                                    else: pnl_pct = (entry_price - mark) / entry_price
                                    
                                    print(f"💎 {held:.2f}s | PnL: {pnl_pct*100:.2f}% | 80%Done: {step1_done}  ", end='\r')
                                    
                                    if pnl_pct >= strat['tp']:
                                        await exchange.create_order(symbol, 'market', close_side, amount, params={'reduceOnly': True})
                                        print("\n🚀 完美止盈")
                                        break
                                        
                                    if pnl_pct <= -strat['sl']:
                                        await exchange.create_order(symbol, 'market', close_side, amount, params={'reduceOnly': True})
                                        print("\n🛑 止损")
                                        break
                            except: await asyncio.sleep(0.01)
                            await asyncio.sleep(0.01)
                            
                        # ================= 📊 结算 =================
                        print("\n🧾 结算中...")
                        await asyncio.sleep(3) 
                        real_open = await get_real_open_price(exchange, symbol, next_time)
                        
                        final_bal = await exchange.fetch_balance()
                        final_usdt = float(final_bal['total']['USDT']) if 'USDT' in final_bal['total'] else 0
                        profit = final_usdt - usdt 
                        
                        slip_msg = "N/A"
                        if real_open and entry_price > 0:
                            diff_pct = (abs(entry_price - real_open) / real_open) * 100
                            slip_msg = f"{diff_pct:.3f}% (O:{real_open})"
                        elif entry_price > 0:
                            slip_msg = f"Unknown (Act: {entry_price})"
                        
                        report = (
                            f"📊 <b>战绩报告 (V25.0)</b>\n"
                            f"标的: {symbol} ({direction})\n"
                            f"------------------------\n"
                            f"⏱ <b>延迟:</b> {latency_ms:.1f} ms\n"
                            f"🛡 <b>安全延迟:</b> {current_delay} ms\n"
                            f"📉 <b>滑点:</b> {slip_msg}\n"
                            f"💵 <b>盈亏:</b> {'🟢' if profit>=0 else '🔴'} {profit:+.4f} U\n"
                            f"💰 <b>余额:</b> {final_bal['total']['USDT']:.2f} U\n"
                            f"------------------------\n"
                            f"策略: {strat['name']}"
                        )
                        await send_tg_msg(report)
                        
                        locked_symbol = None
                        notification_sent = False
                        break 

                    except Exception as e:
                        gc.enable()
                        print(f"❌ 异常: {e}")
                        await send_tg_msg(f"❌ 异常: {e}")
                        break

                elif wait_ms > 1500:
                    await asyncio.sleep(0.1)
                else:
                    pass 

        except Exception as main_e:
            print(f"Main Loop Error: {main_e}")
            await asyncio.sleep(5)

if __name__ == "__main__":
    loop = asyncio.get_event_loop()
    loop.run_until_complete(main())