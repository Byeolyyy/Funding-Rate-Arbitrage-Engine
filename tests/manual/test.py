# -*- coding: utf-8 -*-
import asyncio
import ccxt.async_support as ccxt
import time
import os
import statistics
from dotenv import load_dotenv

load_dotenv()

# ================= CONFIG =================
TEST_SYMBOL = 'BTC/USDT:USDT'
TEST_COUNTS = 10
SAFE_DISCOUNT = 0.5
MIN_QTY = 0.001

async def test_network_latency(exchange):
    """Test basic network RTT"""
    print("Testing basic network latency (RTT)...")
    rtts = []
    for i in range(5):
        start = time.perf_counter()
        await exchange.fetch_time()
        end = time.perf_counter()
        latency = (end - start) * 1000
        rtts.append(latency)
        print(f"Ping #{i+1}: {latency:.2f}ms")
        await asyncio.sleep(0.2)

    avg_rtt = statistics.mean(rtts)
    print(f"Average RTT: {avg_rtt:.2f}ms\n")
    return avg_rtt

async def test_order_latency(exchange):
    """Test real order create latency"""
    print("Testing create order latency...")

    ticker = await exchange.fetch_ticker(TEST_SYMBOL)
    current_price = ticker['last']
    safe_price = int(current_price * SAFE_DISCOUNT)
    print(f"Current price: {current_price}, test price: {safe_price}\n")

    latencies = []

    for i in range(TEST_COUNTS):
        order_id = None
        try:
            start = time.perf_counter()

            order = await exchange.create_order(
                symbol=TEST_SYMBOL,
                type='limit',
                side='buy',
                amount=MIN_QTY,
                price=safe_price
            )

            end = time.perf_counter()
            latency = (end - start) * 1000
            latencies.append(latency)

            order_id = order['id']
            status = order.get('status', 'unknown')

            print(f"Test #{i+1}: {latency:.2f}ms | OrderID: {order_id} | Status: {status}")

        except Exception as e:
            print(f"Test #{i+1}: FAILED - {e}")

        finally:
            if order_id:
                try:
                    await exchange.cancel_order(order_id, TEST_SYMBOL)
                except:
                    pass

        await asyncio.sleep(0.5)

    if not latencies:
        print("All tests failed.")
        return

    avg_lat = statistics.mean(latencies)
    min_lat = min(latencies)
    max_lat = max(latencies)
    stdev = statistics.stdev(latencies) if len(latencies) > 1 else 0.0

    print("\n===== TEST REPORT =====")
    print(f"Exchange: Bybit")
    print(f"Symbol: {TEST_SYMBOL}")
    print(f"Samples: {len(latencies)}")
    print("------------------------")
    print(f"Average latency: {avg_lat:.2f} ms")
    print(f"Fastest: {min_lat:.2f} ms")
    print(f"Slowest: {max_lat:.2f} ms")
    print(f"Std deviation: {stdev:.2f} ms")
    print("========================\n")

    evaluate(avg_lat)

def evaluate(latency):
    print("Conclusion:")
    if latency < 20:
        print("Excellent latency level.")
    elif latency < 50:
        print("Good latency level.")
    elif latency < 150:
        print("Normal latency.")
    elif latency < 300:
        print("Below average, consider improving network.")
    else:
        print("Very poor latency, not suitable for high-frequency trading.")

async def main():
    exchange = ccxt.bybit({
        'apiKey': os.getenv('BYBIT_API_KEY'),
        'secret': os.getenv('BYBIT_SECRET'),
        'enableRateLimit': False,
        'options': {
            'defaultType': 'swap',
            'adjustForTimeDifference': True
        }
    })

    try:
        await exchange.load_markets()
        await test_network_latency(exchange)
        await test_order_latency(exchange)
    except Exception as e:
        print(f"Program error: {e}")
    finally:
        await exchange.close()

if __name__ == "__main__":
    asyncio.run(main())
