import logging
import time
from cassandra.cluster import Cluster
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

# --- CẤU HÌNH ---
KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "cryptoData"
CASSANDRA_HOST = "cassandra"
CASSANDRA_PORT = 9042 # Port là số (int)
KEYSPACE = "crypto"
TABLE = "market_data"

# Cấu hình Logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def setup_cassandra():
    """Hàm này chạy trước Spark để tạo Keyspace và Table nếu chưa có"""
    logger.info("--- ĐANG KHỞI TẠO CẤU TRÚC CASSANDRA ---")
    session = None
    cluster = None
    try:
        # Thử kết nối (Retry vài lần nếu Cassandra chưa lên kịp)
        for i in range(5):
            try:
                cluster = Cluster([CASSANDRA_HOST], port=CASSANDRA_PORT)
                session = cluster.connect()
                logger.info("Đã kết nối thành công đến Cassandra!")
                break
            except Exception:
                logger.warning(f"Chưa kết nối được Cassandra, thử lại lần {i+1}...")
                time.sleep(5)
        
        if not session:
            raise Exception("Không thể kết nối đến Cassandra sau 5 lần thử.")

        # 1. Tạo Keyspace
        session.execute(f"""
            CREATE KEYSPACE IF NOT EXISTS {KEYSPACE}
            WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}};
        """)

        # 2. Tạo Table (Thiết kế tối ưu cho Time-series)
        # Primary Key = ((symbol), timestamp, source)
        # -> Giúp truy vấn lịch sử giá của 1 coin cực nhanh
        session.execute(f"""
            CREATE TABLE IF NOT EXISTS {KEYSPACE}.{TABLE} (
                id text,
                symbol text,
                timestamp timestamp,
                source text,
                price double,
                volume_24h double,
                market_cap double,
                high_24h double,
                low_24h double,
                PRIMARY KEY ((symbol), timestamp, source)
            ) WITH CLUSTERING ORDER BY (timestamp DESC, source ASC);
        """)
        logger.info("--- CẤU TRÚC BẢNG ĐÃ SẴN SÀNG ---")

    except Exception as e:
        logger.error(f"Lỗi khi khởi tạo Cassandra: {e}")
    finally:
        if session: session.shutdown()
        if cluster: cluster.shutdown()

def create_spark_session():
    return SparkSession.builder \
        .appName("CryptoRealTimePipeline") \
        .config("spark.cassandra.connection.host", CASSANDRA_HOST) \
        .config("spark.cassandra.connection.port", str(CASSANDRA_PORT)) \
        .getOrCreate()

def get_schema():
    return StructType([
        StructField("id", StringType(), False),
        StructField("timestamp", LongType(), False),
        StructField("source", StringType(), False),
        StructField("symbol", StringType(), False),
        StructField("price", DoubleType(), False),
        StructField("volume_24h", DoubleType(), False),
        StructField("market_cap", DoubleType(), False),
        StructField("high_24h", DoubleType(), False),
        StructField("low_24h", DoubleType(), False)
    ])

if __name__ == "__main__":
    # BƯỚC 1: Tự động tạo bảng trước
    setup_cassandra()

    # BƯỚC 2: Khởi động Spark Streaming
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    logger.info("--- BẮT ĐẦU SPARK STREAMING ---")

    # Đọc Kafka
    df_kafka = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .load()

    # Parse JSON
    schema = get_schema()
    df_processed = df_kafka.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("data")) \
        .select("data.*") \
        .withColumn("timestamp", to_timestamp(col("timestamp"))) # Convert int -> timestamp

    # Ghi vào Cassandra
    query = df_processed.writeStream \
        .outputMode("append") \
        .format("org.apache.spark.sql.cassandra") \
        .option("keyspace", KEYSPACE) \
        .option("table", TABLE) \
        .option("checkpointLocation", "/tmp/spark_checkpoint") \
        .start()

    query.awaitTermination()