import time
import json
import logging
import uuid # <--- Đã thêm theo yêu cầu
import schedule # <--- Thư viện lập lịch
import requests
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError

# --- CẤU HÌNH LOGGING ---
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# --- CẤU HÌNH COIN ---
COIN_CONFIG = {
    'BTC':  {'binance': 'BTCUSDT', 'coinbase': 'BTC-USD', 'kraken': 'XBTUSD', 'kucoin': 'BTC-USDT', 'coingecko': 'bitcoin'},
    'ETH':  {'binance': 'ETHUSDT', 'coinbase': 'ETH-USD', 'kraken': 'ETHUSD', 'kucoin': 'ETH-USDT', 'coingecko': 'ethereum'},
    'BNB':  {'binance': 'BNBUSDT', 'coinbase': 'BNB-USD', 'kraken': 'BNBUSD', 'kucoin': 'BNB-USDT', 'coingecko': 'binancecoin'},
    'SOL':  {'binance': 'SOLUSDT', 'coinbase': 'SOL-USD', 'kraken': 'SOLUSD', 'kucoin': 'SOL-USDT', 'coingecko': 'solana'},
    'ADA':  {'binance': 'ADAUSDT', 'coinbase': 'ADA-USD', 'kraken': 'ADAUSD', 'kucoin': 'ADA-USDT', 'coingecko': 'cardano'},
    'DOGE': {'binance': 'DOGEUSDT', 'coinbase': 'DOGE-USD','kraken': 'XDGUSD', 'kucoin': 'DOGE-USDT', 'coingecko': 'dogecoin'},
    'SHIB': {'binance': 'SHIBUSDT', 'coinbase': 'SHIB-USD','kraken': 'SHIBUSD','kucoin': 'SHIB-USDT', 'coingecko': 'shiba-inu'},
    'XRP':  {'binance': 'XRPUSDT', 'coinbase': 'XRP-USD', 'kraken': 'XRPUSD', 'kucoin': 'XRP-USDT', 'coingecko': 'ripple'},
    'LTC':  {'binance': 'LTCUSDT', 'coinbase': 'LTC-USD', 'kraken': 'LTCUSD', 'kucoin': 'LTC-USDT', 'coingecko': 'litecoin'},
    'DOT':  {'binance': 'DOTUSDT', 'coinbase': 'DOT-USD', 'kraken': 'DOTUSD', 'kucoin': 'DOT-USDT', 'coingecko': 'polkadot'},
    'LINK': {'binance': 'LINKUSDT','coinbase': 'LINK-USD','kraken': 'LINKUSD','kucoin': 'LINK-USDT', 'coingecko': 'chainlink'},
    'MATIC':{'binance': 'MATICUSDT','coinbase': 'MATIC-USD','kraken': 'MATICUSD','kucoin': 'MATIC-USDT','coingecko': 'matic-network'}
}

# --- HÀM HỖ TRỢ CHUẨN HÓA ---
def create_record(source, symbol, price, volume=0.0, market_cap=0.0, high=0.0, low=0.0):
    """Tạo ra một bản ghi dữ liệu chuẩn"""
    return {
        "id": str(uuid.uuid4()),  # <--- ID duy nhất cho mỗi record
        "timestamp": int(datetime.utcnow().timestamp()),
        "source": source,
        "symbol": symbol,
        "price": float(price),
        "volume_24h": float(volume),
        "market_cap": float(market_cap),
        "high_24h": float(high),
        "low_24h": float(low)
    }

# --- CÁC HÀM GỌI API ---
def fetch_binance():
    url = "https://data-api.binance.vision/api/v3/ticker/24hr"
    results = []
    try:
        logger.info("Fetching Binance...")
        for symbol, config in COIN_CONFIG.items():
            params = {'symbol': config['binance']}
            res = requests.get(url, params=params, timeout=5)
            if res.status_code == 200:
                d = res.json()
                results.append(create_record(
                    source='binance', symbol=symbol, price=d['lastPrice'],
                    volume=d['quoteVolume'], high=d['highPrice'], low=d['lowPrice']
                ))
    except Exception as e:
        logger.error(f"Binance Error: {e}")
    return results

def fetch_coinbase():
    base_url = "https://api.exchange.coinbase.com/products"
    results = []
    try:
        logger.info("Fetching Coinbase...")
        for symbol, config in COIN_CONFIG.items():
            url = f"{base_url}/{config['coinbase']}/stats"
            res = requests.get(url, timeout=5)
            if res.status_code == 200:
                d = res.json()
                results.append(create_record(
                    source='coinbase', symbol=symbol, price=d['last'],
                    volume=float(d['volume']) * float(d['last']), high=d['high'], low=d['low']
                ))
    except Exception as e:
        logger.error(f"Coinbase Error: {e}")
    return results

def fetch_kraken():
    base_url = "https://api.kraken.com/0/public/Ticker"
    results = []
    try:
        logger.info("Fetching Kraken...")
        for symbol, config in COIN_CONFIG.items():
            pair = config['kraken']
            res = requests.get(base_url, params={'pair': pair}, timeout=5)
            if res.status_code == 200:
                data = res.json()
                if not data.get('error'):
                    key = list(data['result'].keys())[0]
                    d = data['result'][key]
                    results.append(create_record(
                        source='kraken', symbol=symbol, price=d['c'][0],
                        volume=float(d['v'][1]) * float(d['c'][0]), high=d['h'][1], low=d['l'][1]
                    ))
    except Exception as e:
        logger.error(f"Kraken Error: {e}")
    return results

def fetch_kucoin():
    base_url = "https://api.kucoin.com/api/v1/market/stats"
    results = []
    try:
        logger.info("Fetching KuCoin...")
        for symbol, config in COIN_CONFIG.items():
            params = {'symbol': config['kucoin']}
            res = requests.get(base_url, params=params, timeout=5)
            if res.status_code == 200:
                d = res.json().get('data')
                if d:
                    # FIX LỖI: Dùng hàm float(x or 0) để nếu None thì thành 0
                    results.append(create_record(
                        source='kucoin',
                        symbol=symbol,
                        price=d.get('last') or 0,
                        volume=d.get('volValue') or 0, # KuCoin hay bị None chỗ này
                        high=d.get('high') or 0,
                        low=d.get('low') or 0
                    ))
    except Exception as e:
        logger.error(f"KuCoin Error: {e}")
    return results

def fetch_coingecko():
    ids = ",".join([cfg['coingecko'] for cfg in COIN_CONFIG.values()])
    url = "https://api.coingecko.com/api/v3/simple/price"
    params = {'ids': ids, 'vs_currencies': 'usd', 'include_market_cap': 'true', 'include_24hr_vol': 'true', 'include_24hr_change': 'true'}
    results = []
    try:
        logger.info("Fetching CoinGecko...")
        res = requests.get(url, params=params, timeout=10)
        if res.status_code == 200:
            data = res.json()
            for symbol, config in COIN_CONFIG.items():
                cg_id = config['coingecko']
                if cg_id in data:
                    item = data[cg_id]
                    # FIX LỖI: Kiểm tra key 'usd' có tồn tại không
                    if 'usd' not in item:
                        continue 
                        
                    results.append(create_record(
                        source='coingecko',
                        symbol=symbol,
                        price=item.get('usd', 0),
                        volume=item.get('usd_24h_vol', 0),
                        market_cap=item.get('usd_market_cap', 0),
                        high=item.get('usd', 0),
                        low=item.get('usd', 0)
                    ))
    except Exception as e:
        logger.error(f"CoinGecko Error: {e}")
    return results

# --- JOB CHÍNH (THAY THẾ DAG) ---
def run_pipeline():
    """Hàm này sẽ chạy mỗi lần đến lịch"""
    logger.info("--- BẮT ĐẦU CHẠY JOB ---")
    all_data = []

    # 1. Thu thập dữ liệu
    all_data.extend(fetch_binance())
    all_data.extend(fetch_coinbase())
    all_data.extend(fetch_kraken())
    all_data.extend(fetch_kucoin())
    all_data.extend(fetch_coingecko())

    if not all_data:
        logger.warning("Không lấy được dữ liệu nào cả!")
        return

    logger.info(f"Tổng hợp được {len(all_data)} bản ghi. Đang gửi vào Kafka...")

    # 2. Gửi vào Kafka
    producer = None
    try:
        # Lưu ý: bootstrap_servers='kafka:9092' (khớp với docker-compose mới)
        producer = KafkaProducer(
            bootstrap_servers=['kafka:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            request_timeout_ms=10000
        )

        for record in all_data:
            producer.send('cryptoData', record)
        
        producer.flush()
        logger.info("Đã gửi dữ liệu vào Kafka thành công.")

    except Exception as e:
        logger.error(f"Lỗi khi gửi Kafka: {e}")
    finally:
        if producer:
            producer.close()
    
    logger.info("--- KẾT THÚC JOB ---\n")

# --- MAIN LOOP ---
if __name__ == "__main__":
    logger.info("KHỞI ĐỘNG SERVICE DATA PRODUCER (SCHEDULE MODE)...")
    
    # Chạy ngay một lần đầu tiên khi khởi động để test
    run_pipeline()

    # Cấu hình lịch chạy: Mỗi 2 phút
    schedule.every(2).minutes.do(run_pipeline)
    
    logger.info("Đã lên lịch chạy mỗi 2 phút. Đang chờ...")
    
    while True:
        schedule.run_pending()
        time.sleep(1) # Ngủ 1 giây để đỡ tốn CPU