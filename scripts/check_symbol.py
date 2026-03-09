import asyncio
import ccxt.pro as ccxt

async def main():
    exchange = ccxt.bybit({'options': {'defaultType': 'swap'}})
    print("正在连接 Bybit 加载所有合约...")
    await exchange.load_markets()
    
    # 搜索包含 QTUM 的合约
    print("\n=== 找到以下 QTUM 合约 ===")
    for symbol in exchange.markets:
        if 'QTUM' in symbol and exchange.markets[symbol]['contract']:
            print(f"合约代码: '{symbol}' (ID: {exchange.markets[symbol]['id']})")

    await exchange.close()

if __name__ == "__main__":
    asyncio.run(main())