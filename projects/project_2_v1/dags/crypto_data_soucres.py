import uuid
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowException
from kafka.errors import KafkaError
import requests
import json
from kafka import KafkaProducer
import time
import logging

# --- CẤU HÌNH CHUNG ---
default_args = {
    'owner': 'duchoang',
    'start_date': datetime(2023, 9, 3, 10, 00),
    'retries': 2,
    'retry_delay': timedelta(seconds=30)
}

# Danh sách 12 đồng coin và mã tương ứng trên 5 sàn
# Lưu ý: Kraken dùng XBT thay cho BTC
COIN_CONFIG = {
    'BTC':  {'binance': 'BTCUSDT', 'coinbase': 'BTC-USD', 'kraken': 'XBTUSD', 'kucoin': 'BTC-USDT', 'coingecko': 'bitcoin'},
    'ETH':  {'binance': 'ETHUSDT', 'coinbase': 'ETH-USD', 'kraken': 'ETHUSD', 'kucoin': 'ETH-USDT', 'coingecko': 'ethereum'},
    'BNB':  {'binance': 'BNBUSDT', 'coinbase': 'BNB-USD', 'kraken': 'BNBUSD', 'kucoin': 'BNB-USDT', 'coingecko': 'binancecoin'}, # Coinbase ít hỗ trợ BNB, code sẽ tự handle nếu lỗi
    'SOL':  {'binance': 'SOLUSDT', 'coinbase': 'SOL-USD', 'kraken': 'SOLUSD', 'kucoin': 'SOL-USDT', 'coingecko': 'solana'},
    'ADA':  {'binance': 'ADAUSDT', 'coinbase': 'ADA-USD', 'kraken': 'ADAUSD', 'kucoin': 'ADA-USDT', 'coingecko': 'cardano'},
    'DOGE': {'binance': 'DOGEUSDT', 'coinbase': 'DOGE-USD','kraken': 'XDGUSD', 'kucoin': 'DOGE-USDT', 'coingecko': 'dogecoin'}, # Kraken dùng XDG
    'SHIB': {'binance': 'SHIBUSDT', 'coinbase': 'SHIB-USD','kraken': 'SHIBUSD','kucoin': 'SHIB-USDT', 'coingecko': 'shiba-inu'},
    'XRP':  {'binance': 'XRPUSDT', 'coinbase': 'XRP-USD', 'kraken': 'XRPUSD', 'kucoin': 'XRP-USDT', 'coingecko': 'ripple'},
    'LTC':  {'binance': 'LTCUSDT', 'coinbase': 'LTC-USD', 'kraken': 'LTCUSD', 'kucoin': 'LTC-USDT', 'coingecko': 'litecoin'},
    'DOT':  {'binance': 'DOTUSDT', 'coinbase': 'DOT-USD', 'kraken': 'DOTUSD', 'kucoin': 'DOT-USDT', 'coingecko': 'polkadot'},
    'LINK': {'binance': 'LINKUSDT','coinbase': 'LINK-USD','kraken': 'LINKUSD','kucoin': 'LINK-USDT', 'coingecko': 'chainlink'},
    'MATIC':{'binance': 'MATICUSDT','coinbase': 'MATIC-USD','kraken': 'MATICUSD','kucoin': 'MATIC-USDT','coingecko': 'matic-network'}
}

# --- HÀM HỖ TRỢ CHUẨN HÓA (NORMALIZATION) ---
def create_record(source, symbol, price, volume=0.0, market_cap=0.0, high=0.0, low=0.0):
    """Tạo ra một bản ghi dữ liệu chuẩn thống nhất cho tất cả các nguồn"""
    return {
        "timestamp": int(datetime.utcnow().timestamp()),
        "source": source,
        "symbol": symbol,       # Tên chuẩn (BTC, ETH...)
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
    print("Fetching Binance...")
    for symbol, config in COIN_CONFIG.items():
        try:
            params = {'symbol': config['binance']}
            res = requests.get(url, params=params, timeout=5)
            if res.status_code == 200:
                d = res.json()
                results.append(create_record(
                    source='binance',
                    symbol=symbol,
                    price=d['lastPrice'],
                    volume=d['quoteVolume'], # Dùng quoteVolume để lấy volume theo USD
                    high=d['highPrice'],
                    low=d['lowPrice']
                ))
        except Exception as e:
            print(f"Binance Error {symbol}: {e}")
    return results

def fetch_coinbase():
    base_url = "https://api.exchange.coinbase.com/products"
    results = []
    print("Fetching Coinbase...")
    for symbol, config in COIN_CONFIG.items():
        try:
            # Endpoint: /products/BTC-USD/stats
            url = f"{base_url}/{config['coinbase']}/stats"
            res = requests.get(url, timeout=5)
            if res.status_code == 200:
                d = res.json()
                results.append(create_record(
                    source='coinbase',
                    symbol=symbol,
                    price=d['last'],
                    volume=float(d['volume']) * float(d['last']), # Volume của Coinbase là theo coin, nhân giá để ra USD
                    high=d['high'],
                    low=d['low']
                ))
        except Exception as e:
            print(f"Coinbase Error {symbol}: {e}") # Có thể lỗi với BNB vì Coinbase không list BNB
    return results

def fetch_kraken():
    base_url = "https://api.kraken.com/0/public/Ticker"
    results = []
    print("Fetching Kraken...")
    # Kraken cho phép gọi nhiều cặp 1 lúc, nhưng để code đơn giản ta gọi loop hoặc gom nhóm
    # Để an toàn và dễ debug, ta loop (lượng request thấp chấp nhận được)
    for symbol, config in COIN_CONFIG.items():
        try:
            pair = config['kraken']
            res = requests.get(base_url, params={'pair': pair}, timeout=5)
            if res.status_code == 200:
                data = res.json()
                if not data['error']:
                    # Kraken trả về key rất dị (ví dụ XXBTZUSD), ta phải lấy key dynamic
                    key = list(data['result'].keys())[0]
                    d = data['result'][key]
                    # Format: c: [price, lot_vol], v: [today, 24h], h: [today, 24h], l: [today, 24h]
                    price = d['c'][0]
                    vol_coin = float(d['v'][1])
                    high = d['h'][1]
                    low = d['l'][1]
                    
                    results.append(create_record(
                        source='kraken',
                        symbol=symbol,
                        price=price,
                        volume=vol_coin * float(price), # Ước lượng volume USD
                        high=high,
                        low=low
                    ))
        except Exception as e:
            print(f"Kraken Error {symbol}: {e}")
    return results

def fetch_kucoin():
    base_url = "https://api.kucoin.com/api/v1/market/stats"
    results = []
    print("Fetching KuCoin...")
    for symbol, config in COIN_CONFIG.items():
        try:
            params = {'symbol': config['kucoin']}
            res = requests.get(base_url, params=params, timeout=5)
            if res.status_code == 200:
                d = res.json()['data']
                if d:
                    results.append(create_record(
                        source='kucoin',
                        symbol=symbol,
                        price=d['last'],
                        volume=d['volValue'], # Kucoin có sẵn volume theo Value (USD)
                        high=d['high'],
                        low=d['low']
                    ))
        except Exception as e:
            print(f"KuCoin Error {symbol}: {e}")
    return results

def fetch_coingecko():
    # CoinGecko lấy được Market Cap -> Rất quan trọng
    # Dùng Bulk Request để tiết kiệm API
    ids = ",".join([cfg['coingecko'] for cfg in COIN_CONFIG.values()])
    url = f"https://api.coingecko.com/api/v3/simple/price"
    params = {
        'ids': ids,
        'vs_currencies': 'usd',
        'include_market_cap': 'true',
        'include_24hr_vol': 'true',
        'include_24hr_change': 'true'
    }
    results = []
    print("Fetching CoinGecko...")
    try:
        res = requests.get(url, params=params, timeout=10)
        if res.status_code == 200:
            data = res.json()
            for symbol, config in COIN_CONFIG.items():
                cg_id = config['coingecko']
                if cg_id in data:
                    item = data[cg_id]
                    results.append(create_record(
                        source='coingecko',
                        symbol=symbol,
                        price=item['usd'],
                        volume=item.get('usd_24h_vol', 0),
                        market_cap=item.get('usd_market_cap', 0),
                        # CoinGecko simple API không trả về High/Low, ta chấp nhận để 0 hoặc dùng giá hiện tại
                        high=item['usd'], 
                        low=item['usd']
                    ))
    except Exception as e:
        print(f"CoinGecko Error: {e}")
    return results

# --- TASKS CHÍNH TRONG DAG ---

def get_and_transform_data(**kwargs):
    """
    Task này thực hiện cả Extract (Lấy) và Transform (Chuẩn hóa)
    """
    all_data = []
    
    # Lần lượt gọi 5 sàn
    all_data.extend(fetch_binance())
    all_data.extend(fetch_coinbase())
    all_data.extend(fetch_kraken())
    all_data.extend(fetch_kucoin())
    all_data.extend(fetch_coingecko())
    
    if len(all_data) > 0:
        print(f"Successfully fetched {len(all_data)} records.")
        kwargs['ti'].xcom_push(key='normalized_crypto_data', value=all_data)
        return all_data
    else:
        raise AirflowException("No data fetched from any source!")

def load_to_kafka(**kwargs):
    """Task đẩy dữ liệu đã chuẩn hóa vào Kafka"""
    try:
        producer = KafkaProducer(
            bootstrap_servers=['broker:29092'],
            max_block_ms=5000,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        data_list = kwargs['ti'].xcom_pull(task_ids='extract_transform_task', key='normalized_crypto_data')
        
        if not data_list:
            print("No data to send")
            return

        for record in data_list:
            producer.send('cryptoData', record)
            
        producer.flush()
        print(f"Sent {len(data_list)} records to Kafka topic 'cryptoData'")
        
    except KafkaError as e:
        raise Exception(f'Kafka Error: {e}')

# --- DAG DEFINITION ---

with DAG('multi_source_crypto_pipeline',
         default_args=default_args,
         schedule_interval='*/2 * * * *', # Chạy mỗi 2 phút
         catchup=False) as dag:

    extract_transform_task = PythonOperator(
        task_id='extract_transform_task',
        python_callable=get_and_transform_data,
        provide_context=True,
        dag=dag,
    )

    load_task = PythonOperator(
        task_id="load_to_kafka_task",
        python_callable=load_to_kafka,
        provide_context=True,
        dag=dag
    )

    extract_transform_task >> load_task