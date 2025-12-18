import logging
from datetime import datetime

# Import Cassandra Driver để tạo bảng trước khi Spark chạy
from cassandra.cluster import Cluster

# Import Spark
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, TimestampType

# Cấu hình Logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# --- CẤU HÌNH KẾT NỐI ---
KAFKA_BOOTSTRAP_SERVERS = "broker:29092"  # Tên service Kafka trong docker-compose
KAFKA_TOPIC = "cryptoData"
CASSANDRA_HOST = "cassandra"              # Tên service Cassandra trong docker-compose
CASSANDRA_PORT = "9042"
KEYSPACE = "crypto"
TABLE = "crypto_market_data"

def create_cassandra_connection():
    """Tạo kết nối trực tiếp đến Cassandra để khởi tạo bảng"""
    try:
        cluster = Cluster([CASSANDRA_HOST], port=int(CASSANDRA_PORT))
        session = cluster.connect()
        return session
    except Exception as e:
        logger.error(f"Could not create cassandra connection: {e}")
        return None

def setup_cassandra_schema(session):
    """Tạo Keyspace và Table chuẩn cho Data Warehouse"""
    try:
        # 1. Tạo Keyspace
        session.execute(f"""
            CREATE KEYSPACE IF NOT EXISTS {KEYSPACE}
            WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': '1'}};
        """)
        logger.info("Keyspace created successfully!")

        # 2. Tạo Table với Primary Key tối ưu cho Time-series
        # Partition Key: symbol (gom nhóm theo coin)
        # Clustering Key: timestamp (sắp xếp thời gian), source (phân biệt nguồn)
        session.execute(f"""
            CREATE TABLE IF NOT EXISTS {KEYSPACE}.{TABLE} (
                symbol TEXT,
                timestamp TIMESTAMP,
                source TEXT,
                price DOUBLE,
                volume_24h DOUBLE,
                market_cap DOUBLE,
                high_24h DOUBLE,
                low_24h DOUBLE,
                PRIMARY KEY ((symbol), timestamp, source)
            ) WITH CLUSTERING ORDER BY (timestamp DESC, source ASC);
        """)
        logger.info("Table created successfully!")
    except Exception as e:
        logger.error(f"Error setting up Cassandra schema: {e}")

def create_spark_session():
    """Tạo Spark Session với các packages cần thiết"""
    try:
        # Lưu ý: Phiên bản packages phải khớp với phiên bản Spark trong Docker Image
        # Ở đây giả định dùng Spark 3.x và Scala 2.12 (standard)
        spark = SparkSession.builder \
            .appName('CryptoRichDataStreaming') \
            .config('spark.jars.packages', 
                    "com.datastax.spark:spark-cassandra-connector_2.12:3.5.0,"
                    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
            .config('spark.cassandra.connection.host', CASSANDRA_HOST) \
            .config('spark.cassandra.connection.port', CASSANDRA_PORT) \
            .getOrCreate()

        spark.sparkContext.setLogLevel("ERROR")
        logger.info("Spark session created successfully!")
        return spark
    except Exception as e:
        logger.error(f"Couldn't create the spark session: {e}")
        return None

def connect_to_kafka(spark):
    """Đọc dữ liệu Stream từ Kafka"""
    try:
        df = spark.readStream \
            .format('kafka') \
            .option('kafka.bootstrap.servers', KAFKA_BOOTSTRAP_SERVERS) \
            .option('subscribe', KAFKA_TOPIC) \
            .option('startingOffsets', 'latest') \
            .load()
        logger.info("Kafka dataframe created successfully")
        return df
    except Exception as e:
        logger.warning(f"Kafka dataframe could not be created: {e}")
        return None

def process_data(df):
    """Giải mã JSON và chuẩn hóa kiểu dữ liệu"""
    # Schema này PHẢI khớp 100% với JSON từ Airflow gửi sang
    schema = StructType([
        StructField("timestamp", LongType(), False), # Nhận vào là Unix Timestamp (số giây)
        StructField("source", StringType(), False),
        StructField("symbol", StringType(), False),
        StructField("price", DoubleType(), False),
        StructField("volume_24h", DoubleType(), False),
        StructField("market_cap", DoubleType(), False),
        StructField("high_24h", DoubleType(), False),
        StructField("low_24h", DoubleType(), False)
    ])

    # 1. Parse JSON từ cột 'value' của Kafka
    sel = df.selectExpr("CAST(value AS STRING)") \
            .select(from_json(col('value'), schema).alias('data')) \
            .select("data.*")
    
    # 2. Quan trọng: Convert Unix Timestamp (Long) -> Cassandra Timestamp
    sel = sel.withColumn("timestamp", col("timestamp").cast(TimestampType()))

    return sel

if __name__ == "__main__":
    # BƯỚC 1: Chuẩn bị Database (Cassandra)
    # Chúng ta dùng thư viện python-driver để tạo bảng trước,
    # tránh việc Spark chèn dữ liệu vào mà bảng chưa có.
    session = create_cassandra_connection()
    if session:
        setup_cassandra_schema(session)
        # Đóng session python-driver để giải phóng resource
        session.shutdown()
    
    # BƯỚC 2: Khởi động Spark Streaming
    spark = create_spark_session()
    
    if spark:
        # Đọc Kafka
        kafka_df = connect_to_kafka(spark)
        
        if kafka_df:
            # Xử lý dữ liệu
            final_df = process_data(kafka_df)
            
            # Ghi vào Cassandra
            logger.info("Starting streaming query...")
            streaming_query = (final_df.writeStream
                               .format("org.apache.spark.sql.cassandra")
                               .option('checkpointLocation', '/tmp/checkpoint')
                               .option('keyspace', KEYSPACE)
                               .option('table', TABLE)
                               .outputMode("append") # Chỉ ghi thêm, không ghi đè
                               .start())

            streaming_query.awaitTermination()