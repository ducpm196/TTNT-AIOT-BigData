# MỤC TIÊU DỰ ÁN (PROJECT CONTEXT)
Tôi đang xây dựng Đồ án cuối kỳ môn Big Data: "Hệ thống gợi ý sản phẩm Âm nhạc Amazon (Musical Instruments)".
Hệ thống sử dụng luồng: Kafka (nhận sự kiện) -> Spark Streaming (xử lý & dự đoán bằng ALS) -> Cassandra (Lưu trữ) -> Demo Script.

# YÊU CẦU KỸ THUẬT & BEST PRACTICES
1. Ngôn ngữ: Python 3.10+, PySpark 3.x.
2. Coding Standard: Clean code, có Type Hinting, Docstrings (Chuẩn Google) cho mọi hàm, xử lý Exception đầy đủ (Try/Catch).
3. Kiến trúc Local: Cung cấp `docker-compose.yml` để dựng Kafka và Cassandra nội bộ. PySpark sẽ chạy ở chế độ `local[*]`.

# CẤU TRÚC THƯ MỤC CẦN TẠO
Hãy giúp tôi tạo cấu trúc thư mục sau và viết code cho từng file:
project_root/
├── data/                  # Chứa file Musical_Instruments.csv (user_id, parent_asin, rating, timestamp)
├── docker-compose.yml     # Khởi tạo Kafka và Cassandra
├── requirements.txt       # Các thư viện: pyspark, kafka-python, cassandra-driver, pandas
├── src/
│   ├── config.py          # Chứa các hằng số: KAFKA_BROKER, CASSANDRA_HOST, MODEL_PATH
│   ├── 1_batch_train.py   # Load CSV, xử lý StringIndexer, Train ALS, lưu PipelineModel
│   ├── 2_kafka_producer.py# Đọc file CSV, giả lập đẩy từng record rating vào Kafka topic 'amazon_ratings'
│   ├── 3_streaming_app.py # Đọc Kafka, Load PipelineModel ALS, dự đoán, ghi kết quả xuống Cassandra
│   └── 4_demo_query.py    # Nhập user_id (string), truy vấn Cassandra, in ra Top 5 gợi ý.

# CHI TIẾT TỪNG BƯỚC (STEP-BY-STEP IMPLEMENTATION)
Hãy viết code cho tôi theo từng bước sau. Đợi tôi xác nhận bước trước hoạt động tốt mới viết bước tiếp theo.

## BƯỚC 1: HẠ TẦNG & CẤU HÌNH (Infrastructure)
- Viết `docker-compose.yml` chứa 1 node Zookeeper, 1 node Kafka, 1 node Cassandra.
- Viết file `src/config.py` định nghĩa tất cả đường dẫn, thông số kết nối.
- Cung cấp file CQL script (hoặc lệnh Python) để tạo Keyspace `amazon_rs` và table `recommendations (user_id TEXT PRIMARY KEY, recommended_items LIST<TEXT>)` trong Cassandra.

## BƯỚC 2: OFFLINE TRAINING (1_batch_train.py)
- Khởi tạo SparkSession. Đọc file CSV.
- Sử dụng `StringIndexer` để mã hóa `user_id` thành `user_index` và `parent_asin` thành `item_index`. Nhớ giữ lại các cột gốc.
- Định nghĩa mô hình `ALS` (Alternating Least Squares) từ `pyspark.ml.recommendation`. Cấu hình: userCol="user_index", itemCol="item_index", ratingCol="rating", coldStartStrategy="drop".
- Đưa `StringIndexer` và `ALS` vào một `pyspark.ml.Pipeline`.
- Huấn luyện mô hình, tính toán đánh giá RMSE trên tập Test.
- LƯU Ý QUAN TRỌNG: Lưu `PipelineModel` xuống thư mục `models/als_pipeline` để dùng lại ở bước streaming. Lưu lại mapping của IndexToString nếu cần để phục hồi lại chuỗi ID ban đầu.

## BƯỚC 3: GIẢ LẬP KAFKA (2_kafka_producer.py)
- Dùng `kafka-python`. Đọc file CSV bằng Pandas (chỉ lấy khoảng 1000 dòng để test).
- Lặp qua từng dòng, chuyển thành JSON format: `{"user_id": "...", "parent_asin": "...", "rating": 5.0, "timestamp": 123456}`.
- Đẩy vào topic `amazon_ratings`, time.sleep(1) giữa các tin nhắn để giả lập luồng thời gian thực.

## BƯỚC 4: REAL-TIME STREAMING & CASSANDRA (3_streaming_app.py)
- Khởi tạo SparkSession có tích hợp package kết nối Kafka và Cassandra (`--packages org.apache.spark:spark-sql-kafka-0-10_2.12:...,com.datastax.spark:spark-cassandra-connector_2.12:...`).
- Load luồng Structured Streaming từ Kafka topic `amazon_ratings`. Parse JSON schema.
- Load `PipelineModel` đã lưu ở Bước 2.
- Transform luồng dữ liệu bằng mô hình này để có `prediction` rating.
- Lấy top 5 `parent_asin` có prediction cao nhất cho user đó. (Sử dụng `foreachBatch` là dễ nhất đối với luồng phức tạp hoặc ghi trực tiếp bằng Cassandra format).
- Ghi đè hoặc cập nhật vào bảng Cassandra `recommendations`.

## BƯỚC 5: DEMO SCRIPT (4_demo_query.py)
- Dùng `cassandra-driver`.
- Nhận input từ terminal: `Enter User ID: `
- Truy vấn Cassandra table `recommendations` và in ra kết quả đẹp mắt ra màn hình console (ASCII table).

Bây giờ, hãy bắt đầu bằng việc phân tích hiểu yêu cầu và cung cấp cho tôi BƯỚC 1 (docker-compose và config.py).