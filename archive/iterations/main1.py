import asyncio
import ccxt.pro as ccxt
import time
from datetime import datetime
import os
import requests
from dotenv import load_dotenv

# 加载 .env 文件
load_dotenv()

# ================= 💰 资金与风控配置 =================
AMOUNT_USDT = 80          
DEFAULT_LEVERAGE = 12     
MIN_VOLUME_24H = 10000000 
DRY_RUN = False           

# ================= 🧠 定制化分层策略 =================
STRATEGY_TIERS = [
    {
        "name": "Tier-3 极品 (付费狙击)",
        "rate_threshold": 0.012,    
        "tp": 0.020,                
        "sl": 0.010,                
        "breakeven": 0.005,
        "pre_fire_ms": 100,         # 提前 100ms 抢跑
        "melt_limit": 1.00          # 抢跑不设熔断
    },
    {
        "name": "Tier-2 黄金 (宽容追单)",
        "rate_threshold": 0.007,    
        "tp": 0.008,                
        "sl": 0.005,                
        "breakeven": 0.003,
        "pre_fire_ms": 0,           
        "melt_limit": 0.006         # 允许跌 0.8% 追单
    },
    {
        "name": "Tier-1 标配 (严格防守)",
        "rate_threshold": 0.003,    
        "tp": 0.004,                
        "sl": 0.003,                
        "breakeven": 0.0015,
        "pre_fire_ms": 0,           
        "melt_limit": 0.003         # 跌超 0.3% 不追
    }
]

def send_tg_msg(message):
    token = os.getenv('TG_BOT_TOKEN')
    chat_id = os.getenv('TG_CHAT_ID')
    if not token or not chat_id: return
    try:
        url = f"https://api.telegram.org/bot{token}/sendMessage"
        payload = {'chat_id': chat_id, 'text': message, 'parse_mode': 'HTML'}
        requests.post(url, json=payload, timeout=5)
    except: pass

def get_strategy(funding_rate):
    abs_rate = abs(funding_rate)
    for tier in STRATEGY_TIERS:
        if abs_rate >= tier['rate_threshold']: return tier
    return None

async def get_wallet_balance(exchange):
    try:
        bal = await exchange.fetch_balance()
        if 'USDT' in bal['total']: return float(bal['total']['USDT'])
        elif 'USDT' in bal and 'total' in bal['USDT']: return float(bal['USDT']['total'])
        return 0.0
    except: return 0.0

async def scan_market(exchange):
    try:
        tickers = await exchange.fetch_tickers()
        candidates = []
        now_ms = exchange.milliseconds()
        
        for symbol, ticker in tickers.items():
            if '/USDT' not in symbol and ':USDT' not in symbol: continue
            if ticker.get('quoteVolume', 0) < MIN_VOLUME_24H: continue
            
            info = ticker.get('info', {})
            fr_str = info.get('fundingRate')
            next_time_str = info.get('nextFundingTime')
            if not fr_str or not next_time_str: continue
            
            try:
                rate = float(fr_str)
                next_time = int(next_time_str)
            except: continue
            
            time_left = (next_time - now_ms) / 1000
            if time_left > 15 * 60 or time_left < 0: continue
            if abs(rate) < 0.003: continue 
            
            direction = 'SHORT' if rate < 0 else 'LONG'
            strategy = get_strategy(rate)
            
            if strategy:
                candidates.append({
                    'symbol': symbol,
                    'rate': rate,
                    'direction': direction,
                    'strategy': strategy,
                    'next_time': next_time,
                    'time_left': time_left,
                    'current_price': ticker['last']
                })
        
        candidates.sort(key=lambda x: abs(x['rate']), reverse=True)
        if candidates: return candidates[0]
        return None
    except Exception as e:
        print(f"❌ 扫描报错: {e}")
        return None

async def main():
    # 尝试启用 uvloop 加速 (如果环境支持)
    try:
        import uvloop
        asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
        print("🚀 uvloop 高性能模式已开启")
    except: 
        print("⚠️ 未检测到 uvloop，使用标准 asyncio")

    exchange = ccxt.bybit({
        'apiKey': os.getenv('BYBIT_API_KEY'),
        'secret': os.getenv('BYBIT_SECRET'),
        'enableRateLimit': True,
        'options': {'defaultType': 'swap'}
    })

    print("🔄 加载市场数据...")
    await exchange.load_markets()
    send_tg_msg(f"🤖 <b>定制猎人 (精度修复版) 已启动</b>\n服务器: AWS Tokyo")
    
    last_symbol_log = None 

    while True:
        try:
            # 1. 巡航
            target = await scan_market(exchange)
            
            if not target:
                print(f"[{datetime.now().strftime('%H:%M:%S')}] 💤 暂无目标，休息 30秒...", end='\r')
                await asyncio.sleep(30)
                continue
            
            symbol = target['symbol']
            rate = target['rate']
            direction = target['direction']
            strat = target['strategy']
            next_time = target['next_time']
            time_left = target['time_left']
            baseline_price = target['current_price']
            
            if time_left > 60:
                icon = "🟥做空" if direction == 'SHORT' else "🟩做多"
                log_msg = f"👀 {icon}: {symbol} | 费率: {rate*100:.4f}% | 倒计时: {int(time_left/60)}分"
                if symbol != last_symbol_log:
                    print(f"\n✨ {log_msg}")
                    last_symbol_log = symbol
                else:
                    print(f"{log_msg}          ", end='\r')
                await asyncio.sleep(10)
                continue 
            
            # 2. 锁定
            pre_fire = strat.get('pre_fire_ms', 0)
            melt_limit = strat.get('melt_limit', 0.003)
            
            warn = f"⚠️ <b>付费抢跑 (-{pre_fire}ms)</b>" if pre_fire > 0 else f"🛡️ 熔断阈值 {melt_limit*100}%"
            icon = "📉空" if direction == 'SHORT' else "📈多"
            
            print(f"\n🔒 <b>锁定 {symbol}</b> ({warn})")
            start_balance = await get_wallet_balance(exchange)
            try: await exchange.set_leverage(DEFAULT_LEVERAGE, symbol)
            except: pass
            
            msg = (
                f"🔒 <b>锁定 (T-{int(time_left)}s)</b>\n"
                f"标的: {symbol} ({direction})\n"
                f"费率: {rate*100:.4f}%\n"
                f"模式: {warn}\n"
                f"余额: {start_balance:.2f} U"
            )
            send_tg_msg(msg)

            # 3. 战斗循环
            while True:
                now_ms = time.time() * 1000
                trigger_time = next_time - pre_fire
                wait_sec = (trigger_time - now_ms) / 1000
                
                if wait_sec > 1:
                    print(f"⏳ 倒计时: {wait_sec:.2f}s | 抢跑: {pre_fire}ms    ", end='\r')
                    await asyncio.sleep(0.1)
                    continue
                
                if wait_sec < -5:
                    print("\n✅ 时间已过。")
                    break
                
                # >>> 开火 <<<
                if now_ms >= trigger_time:
                    print(f"\n🚀 {symbol} 开火！")
                    
                    if not DRY_RUN:
                        ticker_now = await exchange.fetch_ticker(symbol)
                        price_now = ticker_now['last']
                        
                        # === 熔断检查 ===
                        if pre_fire == 0:
                            change_pct = (price_now - baseline_price) / baseline_price
                            is_safe = True
                            
                            if direction == 'SHORT' and change_pct < -melt_limit:
                                is_safe = False
                                reason = f"已暴跌 {change_pct*100:.2f}% (>{melt_limit*100}%)"
                            
                            if direction == 'LONG' and change_pct > melt_limit:
                                is_safe = False
                                reason = f"已暴涨 +{change_pct*100:.2f}% (>{melt_limit*100}%)"
                            
                            if not is_safe:
                                fail_msg = f"🛑 <b>拒绝接盘 (熔断)</b>\n{symbol} {reason}\n超过当前Tier容忍度。"
                                send_tg_msg(fail_msg)
                                await asyncio.sleep(5)
                                break 
                        
                        # === 修复点 1：数量精度 ===
                        raw_amount = (AMOUNT_USDT * DEFAULT_LEVERAGE) / price_now
                        amount = exchange.amount_to_precision(symbol, raw_amount)
                        
                        t_start = time.time()
                        
                        # === 修复点 2：价格精度 (Price Precision) ===
                        # 计算原始限价
                        raw_limit_price = price_now * (1 - 0.005) if direction == 'SHORT' else price_now * (1 + 0.005)
                        # 强制转换为交易所接受的精度 (返回字符串或浮点数)
                        limit_price = float(exchange.price_to_precision(symbol, raw_limit_price))
                        
                        side = 'sell' if direction == 'SHORT' else 'buy'
                        
                        try:
                            order = await exchange.create_order(
                                symbol, 'limit', side, amount, 
                                price=limit_price, params={'timeInForce': 'IOC'}
                            )
                        except Exception as e:
                            print(f"❌ 下单异常: {e}")
                            send_tg_msg(f"❌ 下单失败: {e}")
                            break
                        t_end = time.time()
                        
                        # 检查成交
                        if order['status'] == 'canceled' or order.get('filled', 0) == 0:
                            send_tg_msg(f"🛡️ <b>IOC撤单</b>\n滑点过大，资金安全")
                            break

                        latency = (t_end - t_start) * 1000
                        
                        # 获取均价
                        price_act = order.get('average')
                        if not price_act:
                            await asyncio.sleep(0.2)
                            try:
                                o = await exchange.fetch_order(order['id'], symbol)
                                price_act = o.get('average')
                            except: pass
                        if not price_act: price_act = price_now
                        
                        slippage = abs((price_act - price_now) / price_now)
                        tip = " (已付费)" if pre_fire > 0 else ""
                        
                        send_tg_msg(f"🔫 <b>开单成功{tip}</b>\n成交: {price_act}\n延迟: {latency:.2f}ms")
                        
                        # 5. 极速风控 (1秒)
                        TIME_STOP = 1 
                        print(f"🛡️ 风控启动: {TIME_STOP}s 强制离场")
                        start_hold = time.time()
                        
                        while True:
                            # 超时平仓
                            if time.time() - start_hold > TIME_STOP:
                                close_side = 'buy' if direction == 'SHORT' else 'sell'
                                try:
                                    # 必须使用 precision 后的 amount
                                    await exchange.create_order(symbol, 'market', close_side, amount)
                                    send_tg_msg(f"⏱️ <b>{TIME_STOP}秒离场</b>")
                                except Exception as e:
                                    print(f"平仓重试: {e}")
                                    continue # 失败就重试
                                break
                            
                            await asyncio.sleep(0.1)
                            try:
                                curr = (await exchange.fetch_ticker(symbol))['last']
                                if direction == 'SHORT': pnl = (price_act - curr) / price_act
                                else: pnl = (curr - price_act) / price_act
                                
                                log = f"价: {curr} | 盈: {pnl*100:.2f}%"
                                print(log, end='\r')
                                
                                if pnl > strat['tp']:
                                    close_side = 'buy' if direction == 'SHORT' else 'sell'
                                    await exchange.create_order(symbol, 'market', close_side, amount)
                                    send_tg_msg(f"💰 止盈: {pnl*100:.2f}%")
                                    break
                                if pnl < -strat['sl']:
                                    close_side = 'buy' if direction == 'SHORT' else 'sell'
                                    await exchange.create_order(symbol, 'market', close_side, amount)
                                    send_tg_msg(f"🛑 止损: {pnl*100:.2f}%")
                                    break
                            except: pass
                        
                        # 结算
                        await asyncio.sleep(2)
                        end_balance = await get_wallet_balance(exchange)
                        profit = end_balance - start_balance
                        send_tg_msg(f"🧾 余额: {end_balance:.2f} U (盈亏: {profit:+.2f})")
                        
                    else:
                        send_tg_msg(f"🧪 模拟: {direction} (抢跑{pre_fire}ms)")
                    
                    await asyncio.sleep(5)
                    break 
                
                pass
            
            last_symbol_log = None
            print("\n💤 本轮结束...")
            await asyncio.sleep(120)

        except Exception as e:
            print(f"\n❌ 报错: {e}")
            await asyncio.sleep(5)

if __name__ == "__main__":
    # 使用新标准启动 loop
    asyncio.run(main())