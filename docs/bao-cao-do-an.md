# BÁO CÁO ĐỒ ÁN MÔN BIG DATA

## Hệ thống gợi ý sản phẩm Amazon — Musical Instruments

**Pipeline:** Apache Kafka → Apache Spark (batch + Structured Streaming) → Apache Cassandra  
**Mô hình:** ALS (Alternating Least Squares) trong PySpark MLlib, Pipeline `StringIndexer` × 2 + ALS  

---

**Ghi chú định dạng và độ dài**

- Tài liệu này soạn bằng Markdown; có thể xuất sang PDF/Word (Pandoc, VS Code, Google Docs) với **khổ A4**, font **12 pt**, giãn dòng **1.15–1.5**, lề chuẩn.
- **Ước lượng độ dài:** khoảng **20–28 trang** khi in (~250–350 từ/trang, cộng bảng và sơ đồ). **Giới hạn tối đa 40 trang A4:** nếu bản xuất PDF vượt ngưỡng, hãy rút **Chương 2** (giữ bảng và định nghĩa ngắn), bỏ một số khối Mermaid, rút **Phần bổ sung** hoặc **Phụ lục E**.

---

## MỤC LỤC

1. [Giới thiệu](#chương-1-giới-thiệu)  
2. [Cơ sở lý thuyết tối giản](#chương-2-cơ-sở-lý-thuyết-tối-giản)  
3. [Kiến trúc và thiết kế hệ thống](#chương-3-kiến-trúc-và-thiết-kế-hệ-thống)  
4. [Môi trường triển khai và cài đặt](#chương-4-môi-trường-triển-khai-và-cài-đặt)  
5. [Hạ tầng Docker (Kafka, Zookeeper, Cassandra)](#chương-5-hạ-tầng-docker-kafka-zookeeper-cassandra)  
6. [Dữ liệu và cấu hình tập trung](#chương-6-dữ-liệu-và-cấu-hình-tập-trung)  
7. [Khởi tạo schema Cassandra](#chương-7-khởi-tạo-schema-cassandra)  
8. [Huấn luyện batch và lưu mô hình](#chương-8-huấn-luyện-batch-và-lưu-mô-hình)  
9. [Producer Kafka (giả lập luồng thời gian thực)](#chương-9-producer-kafka-giả-lập-luồng-thời-gian-thực)  
10. [Structured Streaming, ALS và ghi Cassandra](#chương-10-structured-streaming-als-và-ghi-cassandra)  
11. [Demo truy vấn người dùng](#chương-11-demo-truy-vấn-người-dùng)  
12. [Kết luận và hướng phát triển](#chương-12-kết-luận-và-hướng-phát-triển)  
[Phần bổ sung: Làm lại trên máy trắng](#phần-bổ-sung-làm-lại-trên-máy-trắng-không-giả-định-kiến-thức-trước)  
[Phụ lục](#phụ-lục)

*(Điền trang khi hoàn tất bản in.)*

---

## CHƯƠNG 1: GIỚI THIỆU

### 1.1. Đặt vấn đề

**Mục tiêu:** Xây dựng một hệ thống gợi ý sản phẩm trong phạm vi danh mục **Musical Instruments** trên Amazon, dựa trên lịch sử đánh giá (**rating**) của người dùng đối với sản phẩm (định danh `parent_asin`).

Trong bối cảnh **Big Data**, dữ liệu đánh giá có thể đến **liên tục** (luồng sự kiện). Đồ án mô phỏng điều này bằng cách: đọc file CSV cố định và **đẩy từng bản ghi** lên **Apache Kafka** như các sự kiện; **Apache Spark Structured Streaming** tiêu thụ luồng, áp dụng mô hình học máy **ALS** để sinh **Top-5** gợi ý sản phẩm cho người dùng xuất hiện trong luồng; kết quả được **lưu vào Apache Cassandra** để tra cứu nhanh theo `user_id`; cuối cùng, script Python dùng **cassandra-driver** để **demo** trên terminal.

### 1.2. Phạm vi đồ án

- **Triển khai cục bộ:** Spark chạy `local[*]` (đa luồng trên một máy); Kafka và Cassandra chạy trong **Docker Compose** một nút (single-node).
- **Không** triển khai cluster Spark/YARN/Kubernetes trong phạm vi mô tả mã nguồn hiện tại.
- **Ngôn ngữ:** Python 3.10+, PySpark 3.5.1 (khớp `requirements.txt`).

### 1.3. Vì sao chọn kiến trúc này?

| Thành phần | Vai trò trong đồ án |
|------------|---------------------|
| **Kafka** | Đệm và phân phối luồng tin nhắn JSON (rating), tách **sản xuất** dữ liệu (producer) và **tiêu thụ** (Spark streaming). |
| **Spark Batch** | Huấn luyện ALS trên toàn bộ (hoặc phần) CSV, đánh giá RMSE, **xuất PipelineModel** để tái sử dụng. |
| **Spark Streaming** | Xử lý **theo lô nhỏ** (micro-batch), cập nhật gợi ý khi có sự kiện rating mới trên topic. |
| **Cassandra** | Lưu kết quả gợi ý theo khóa `user_id`, phù hợp đọc **theo khóa phân vùng** cho demo. |

### 1.4. Cấu trúc báo cáo

Các chương tiếp theo đi theo **thứ tự thực hiện** trên máy: cài môi trường → Docker → schema DB → train → chạy streaming → producer → truy vấn demo. Mỗi phần lớn gồm: **Mục tiêu** → **Chuẩn bị** → **Thao tác** → **Vì sao** → **Kiểm tra** → **Sự cố thường gặp**.

### 1.5. Ai nên đọc báo cáo này và đọc thế nào?

- **Sinh viên lần đầu làm đồ án Big Data:** đọc tuần tự từ Chương 1 đến 11; khi gõ lệnh, mở song song **README.md** tại thư mục gốc project để đối chiếu lệnh từng bước.
- **Người chỉ cần “làm lại demo”:** đọc Phụ lục A và C trước, sau đó chỉ đọc các chương 5–11 tương ứng lỗi gặp phải.
- **Giảng viên / hội đồng:** Chương 3 và 10 mô tả **kiến trúc** và **logic streaming** trùng với mã nguồn (`3_streaming_app.py`).

---

## CHƯƠNG 2: CƠ SỞ LÝ THUYẾT TỐI GIẢN

### 2.1. Gợi ý lọc cộng tác và ALS

**Ý tưởng:** Ma trận quan hệ người dùng–sản phẩm chứa điểm rating (hoặc tương đương). ALS (**Alternating Least Squares**) phân rã xấp xỉ ma trận này thành hai ma trận nhân tử hạng thấp (đặc trưng tiềm ẩn của user và item), rồi dùng để **dự đoán** hoặc **xếp hạng** item cho user.

**Vì sao cần “phân rã” ma trận?** Bảng user–item thực tế **thưa** (mỗi user chỉ rating vài sản phẩm). Ta muốn suy ra “sở thích ẩn” từ các cặp đã quan sát. ALS luân phiên tối ưu theo user rồi theo item nên tên gọi *Alternating*.

Trong PySpark MLlib, `ALS` yêu cầu cột user và item kiểu **số nguyên**. Vì `user_id` và `parent_asin` trong dữ liệu là **chuỗi**, đồ án dùng **`StringIndexer`** để ánh xạ chuỗi → chỉ số (`user_index`, `item_index`) trước khi huấn luyện. Thứ tự **user indexer trước, item indexer sau** phải **giữ nguyên** khi tạo `Pipeline` vì các stage index 0/1/2 được mã streaming giả định cố định.

**RMSE (Root Mean Square Error):** đo sai số giữa rating thực và rating dự đoán trên **tập kiểm tra** sau khi chia dữ liệu; giá trị càng nhỏ thường càng tốt (trong cùng điều kiện thử nghiệm). RMSE **không** phải chỉ số duy nhất cho ranking Top-K trong production, nhưng đủ cho báo cáo học phần đánh giá offline đơn giản.

### 2.2. Apache Kafka (khái niệm tối thiểu)

- **Topic:** tên kênh tin nhắn (đồ án dùng `amazon_ratings`).
- **Producer:** gửi tin nhắn (ở đây là JSON byte) vào topic.
- **Consumer:** Spark Structured Streaming đóng vai consumer, đọc offset và nhận tin.

### 2.3. Spark: batch và Structured Streaming

- **Batch:** đọc CSV một lần, huấn luyện/evaluate, lưu model — script `1_batch_train.py`.
- **Structured Streaming:** đọc Kafka như một **bảng vô hạn**, Spark chia **micro-batch** theo trigger thời gian (`STREAM_TRIGGER_SECONDS` trong `config.py`), xử lý từng batch trong `foreachBatch`.

### 2.4. Checkpoint

Spark Streaming ghi **metadata** tiến trình (offset Kafka, trạng thái query) vào thư mục **checkpoint** để phục hồi sau lỗi. Đường dẫn mặc định: `checkpoints/streaming/`.

### 2.5. Apache Cassandra

**Keyspace** (ví dụ `amazon_rs`) chứa các **bảng**. Bảng `recommendations` có khóa chính `user_id` (text) và cột `recommended_items` (danh sách text) — phù hợp truy vấn “cho tôi gợi ý của user X”.

### 2.6. “Micro-batch” là gì (một cách hình dung)

Structured Streaming không xử lý **từng tin nhắn một** trong Python thuần; Spark gom tin trong một khoảng thời gian (ví dụ mỗi 5 giây) thành một **DataFrame batch nhỏ**. Bạn có thể hình dung như “mỗi 5 giây, Spark lấy hết thư mới trong hộp thư Kafka và xử lý một lượt”. Vì vậy sau khi producer gửi xong, cần **chờ ít nhất một vài chu kỳ** trigger trước khi truy vấn Cassandra.

### 2.7. Checkpoint và offset Kafka (ý niệm)

**Offset** là “số thứ tự đọc” trên mỗi partition của topic. Spark Streaming lưu offset và trạng thái query vào thư mục **checkpoint**. Khi restart, nó có thể **tiếp tục** từ offset đã lưu (tùy cấu hình `startingOffsets`). Trong đồ án, lần đầu thường dùng `earliest` để không bỏ tin cũ trên topic; khi thử nghiệm lặp lại, nếu hành vi đọc không như mong đợi, có thể cần **xóa checkpoint** (Chương 10.7) — hiểu rằng đây là thao tác “quên tiến độ cũ”.

---

## CHƯƠNG 3: KIẾN TRÚC VÀ THIẾT KẾ HỆ THỐNG

### 3.1. Sơ đồ luồng dữ liệu tổng quan

```mermaid
flowchart LR
  csv[data_Musical_Instruments_csv]
  batch[1_batch_train_py]
  model[models_als_pipeline]
  prod[2_kafka_producer_py]
  kafka[Kafka_topic_amazon_ratings]
  stream[3_streaming_app_py]
  cas[Cassandra_recommendations]
  demo[4_demo_query_py]

  csv --> batch
  batch --> model
  csv --> prod
  prod --> kafka
  kafka --> stream
  model -. load PipelineModel .-> stream
  stream --> cas
  cas --> demo
```

**Phiên bản chỉ dùng ký tự ASCII** (khi chèn vào Word không hỗ trợ Mermaid):

```text
Musical_Instruments.csv ──► 1_batch_train.py ──► models/als_pipeline/
        │
        └──► 2_kafka_producer.py ──► Kafka (amazon_ratings) ──► 3_streaming_app.py
                                                      │
models/als_pipeline/ ───────────────(load)───────────┘
                                                      │
                                                      ▼
                                            Cassandra (recommendations)
                                                      │
                                                      ▼
                                            4_demo_query.py
```

### 3.2. Thứ tự phụ thuộc (quan trọng)

1. **Docker** chạy Kafka và Cassandra **trước** mọi lệnh kết nối broker hoặc CQL.
2. **Schema Cassandra** (`init_cassandra_schema.py`) **trước** khi streaming ghi bảng (tránh lỗi bảng không tồn tại).
3. **`1_batch_train.py`** chạy **trước** `3_streaming_app.py`, vì streaming **bắt buộc** có thư mục `models/als_pipeline/metadata/`.
4. **Streaming** nên **đang chạy** trước hoặc ngay khi **producer** gửi dữ liệu, để tin nhắn được tiêu thụ đúng kỳ vọng (tránh hiểu nhầm “mất” dữ liệu do chưa consumer).

### 3.3. Thiết kế xử lý streaming (điểm then chốt)

Luồng runtime **không** chỉ `transform` Pipeline để có cột `prediction` cho từng dòng rating. Thiết kế thực tế trong `3_streaming_app.py`:

1. Load **`PipelineModel`** đã train (gồm 2 `StringIndexer` + `ALSModel`).
2. Trong mỗi micro-batch: lấy **danh sách `user_id` distinct**, chuyển sang `user_index` bằng indexer người dùng.
3. Gọi **`ALSModel.recommendForUserSubset(..., 5)`** để lấy Top-5 **theo chỉ số item**.
4. Map chỉ số item → chuỗi **`parent_asin`** nhờ mảng **`labels`** của `StringIndexer` sản phẩm (stage thứ hai).
5. Ghi các hàng `(user_id, recommended_items)` xuống Cassandra.

Điều này khớp mô hình MLlib: gợi ý là **Top-K item** từ ma trận tiềm ẩn, không nhất thiết là “dự đoán rating của đúng một dòng sự kiện vừa đến”.

### 3.4. Ánh xạ thành phần ↔ tệp trong repository

Bảng sau giúp người đọc **biết đọc mã ở đâu** khi báo cáo hoặc trình bày trước hội đồng:

| Thành phần | Đường dẫn / tệp | Vai trò ngắn |
|------------|-----------------|--------------|
| Hằng số & kết nối | `src/config.py` | Broker Kafka, topic, đường dẫn CSV/model/checkpoint, `SPARK_PACKAGES`, siêu tham số ALS, factory Cassandra |
| Stack Docker | `docker-compose.yml` | Zookeeper + Kafka + Cassandra, cổng và healthcheck |
| Khởi tạo CQL | `scripts/init_cassandra_schema.py` | Keyspace `amazon_rs`, bảng `recommendations` |
| Train batch | `src/1_batch_train.py` | Đọc CSV, Pipeline StringIndexer×2 + ALS, RMSE, `PipelineModel.save` |
| Producer | `src/2_kafka_producer.py` | Pandas đọc CSV, KafkaProducer, JSON |
| Streaming | `src/3_streaming_app.py` | `readStream(kafka)`, `foreachBatch`, `recommendForUserSubset`, ghi Cassandra |
| Demo | `src/4_demo_query.py` | `cassandra-driver`, in bảng ASCII |
| Winutils (Windows) | `scripts/verify_winutils.py` | Kiểm tra môi trường Hadoop giả lập trước train |

**Gợi ý đọc mã cho báo cáo:** (1) `config.py` để nắm **toàn bộ hằng số**; (2) `1_batch_train.py` để hiểu **pipeline và RMSE**; (3) `3_streaming_app.py` tập trung vào `build_foreach_batch_handler` và `build_streaming_query` — đây là **phần khác biệt** so với nhiều tutorial chỉ `transform` và in prediction.

---

## CHƯƠNG 4: MÔI TRƯỜNG TRIỂN KHAI VÀ CÀI ĐẶT

### 4.1. Mục tiêu

Cài **JDK**, **Python** và **venv**, cài dependency từ `requirements.txt`, đảm bảo PySpark chạy được trên máy **Linux/WSL** hoặc **Windows**.

### 4.2. Chuẩn bị

- **Python 3.10+**; **Java** JDK 8, 11 hoặc 17 (PySpark cần JVM).
- **Docker** + Compose v2 (`docker compose`).
- **RAM** khuyến nghị ≥ 8 GB.

**Ubuntu/WSL (ví dụ):**

```bash
sudo apt update
sudo apt install -y openjdk-17-jdk python3-venv python3-pip
```

### 4.3. Thao tác: virtualenv và gói Python

Từ **thư mục gốc project** (cùng cấp `requirements.txt`):

```bash
cd /đường/dẫn/tới/Amazon_Musical_Instruments
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -U pip
pip install -r requirements.txt
```

**Windows (PowerShell):** `python -m venv .venv` rồi `.\.venv\Scripts\Activate.ps1`, sau đó `pip install -r requirements.txt`.

**Vì sao:** cô lập phiên bản thư viện; `requirements.txt` cố định **PySpark 3.5.1** để khớp phiên bản JAR Kafka và Cassandra connector trong `config.SPARK_PACKAGES`.

**Kiểm tra:**

```bash
java -version
python -c "import pyspark; print(pyspark.__version__)"
```

Kỳ vọng: Java hiển thị phiên bản; PySpark in `3.5.1`.

### 4.3b. Thực hành WSL2 và vị trí thư mục project

Trên **WSL2**, nên đặt project dưới **`$HOME/...`** (filesystem ext4) thay vì chỉ làm việc trên **`/mnt/c/...`** (NTFS): Spark và Docker bind mount thường **chậm hơn** và dễ gặp vấn đề **khóa file** khi nhiều file nhỏ (Ivy JAR, checkpoint). Điều này không thay đổi mã nguồn nhưng giảm lỗi “khó hiểu” khi sinh viên mới triển khai.

### 4.4. Windows native và winutils

Spark khi ghi **checkpoint** và **`PipelineModel.save`** trên Windows dùng Hadoop FS API — thường cần **`winutils.exe`** và **`HADOOP_HOME`**. Project gọi `prepare_local_spark_environment()` trong `src/config.py`: trên Windows tải winutils vào `.hadoop_home/bin/`; trên Linux/WSL chỉ cần thư mục `.hadoop_home` tồn tại.

**Thao tác (Windows native, trước train):**

```bash
python scripts/verify_winutils.py
```

**Vì sao:** tránh lỗi ghi file model/checkpoint. **WSL2** thường đơn giản hơn (không cần winutils). **Không** dùng chung thư mục `.venv` copy từ Windows sang WSL.

### 4.5. Sự cố thường gặp

| Hiện tượng | Hướng xử lý |
|------------|-------------|
| `ensurepip` khi tạo venv | Cài `python3-venv` (Ubuntu). |
| Spark không chạy | Kiểm tra `java -version`. |
| Lỗi ghi model trên Windows | winutils / chuyển WSL2 (xem README mục 5). |
| Worker Python lệch phiên bản | Project set `PYSPARK_PYTHON` / `PYSPARK_DRIVER_PYTHON` theo `sys.executable`. |

---

## CHƯƠNG 5: HẠ TẦNG DOCKER (KAFKA, ZOOKEEPER, CASSANDRA)

### 5.1. Mục tiêu

Chạy **Zookeeper**, **Kafka**, **Cassandra** cục bộ, cổng chuẩn để ứng dụng Python kết nối `localhost`.

### 5.2. Chuẩn bị

Docker đang chạy; terminal ở thư mục gốc project.

### 5.3. Thao tác

```bash
docker compose up -d
docker compose ps
```

**Vì sao đợi healthy:** Cassandra lần đầu có thể mất ~1 phút sau `up -d` mới sẵn sàng; Kafka phụ thuộc Zookeeper.

### 5.4. Cổng và vai trò (theo `docker-compose.yml`)

| Dịch vụ | Cổng host | Ghi chú |
|---------|-----------|---------|
| Zookeeper | 2181 | Điều phối Kafka |
| Kafka | 9092 | Producer + Spark consumer (`KAFKA_ADVERTISED_LISTENERS` có `localhost:9092`) |
| Cassandra | 9042 | CQL / driver |

### 5.5. Kiểm tra

`docker compose ps` — cột STATUS có **healthy** (hoặc ít nhất dịch vụ bạn sắp dùng đã lên).

### 5.6. Sự cố

- Kafka lỗi / Zookeeper `NodeExists`: thử `docker compose down` rồi `up -d` lại (README mục 6.4).

### 5.7. Gợi ý đọc `docker-compose` với Kafka (listener)

File Compose đặt **`KAFKA_ADVERTISED_LISTENERS`** gồm hai listener: một cho **giao tiếp nội bộ container** (`kafka:29092`), một cho **ứng dụng trên máy host** (`localhost:9092`). **Vì sao:** producer và Spark chạy **ngoài** container nhưng broker Kafka chạy **trong** container — client phải nhận địa chỉ **advertise** đúng để kết nối lại sau handshake. Sinh viên chỉ cần nhớ: trên máy dev, biến `KAFKA_BOOTSTRAP_SERVERS=localhost:9092` là khớp với cấu hình này.

---

## CHƯƠNG 6: DỮ LIỆU VÀ CẤU HÌNH TẬP TRUNG

### 6.1. Mục tiêu

Hiểu file CSV và file **`src/config.py`** — mọi script dùng chung hằng số để không lệch broker, topic, đường dẫn model.

### 6.2. Định dạng dữ liệu

Đặt file **`data/Musical_Instruments.csv`**. Dòng đầu là header:

```text
user_id,parent_asin,rating,timestamp
```

- **`user_id`**, **`parent_asin`:** chuỗi định danh.
- **`rating`:** điểm (số thực).
- **`timestamp`:** số nguyên (epoch, thường **milliseconds** — tùy dataset).

**Ví dụ minh họa (dữ liệu giả, chỉ để hiểu cấu trúc):**

```text
A3BC..., B08XYZ..., 5.0, 1590000000000
```

Cột 1–4 lần lượt khớp header; khi producer đọc bằng Pandas, một hàng được biến thành dict JSON và serialize UTF-8 làm **payload** Kafka.

### 6.3. Các hằng số quan trọng trong `config.py`

| Biến / hằng | Ý nghĩa |
|-------------|---------|
| `DATA_CSV_PATH` | `data/Musical_Instruments.csv` |
| `MODEL_DIR` | `models/als_pipeline` |
| `KAFKA_BOOTSTRAP_SERVERS` | Mặc định `localhost:9092` (hoặc env) |
| `KAFKA_TOPIC_RATINGS` | `amazon_ratings` |
| `CHECKPOINT_DIR` | `checkpoints/streaming` |
| `SPARK_PACKAGES` | `spark-sql-kafka` + `spark-cassandra-connector` khớp PySpark 3.5.1 / Scala 2.12 |
| `STREAM_TRIGGER_SECONDS` | Mặc định `"5 seconds"` |
| `ALS_RANK`, `ALS_MAX_ITER`, `ALS_REG_PARAM`, `TEST_FRACTION`, `RANDOM_SEED` | Siêu tham số ALS và chia tập |

### 6.4. Vì sao tập trung config?

Một nơi thay đổi — toàn pipeline (train, producer, streaming, demo) nhất quán; giảm lỗi gõ sai topic hoặc đường dẫn model.

### 6.5. Kiểm tra

- File CSV tồn tại và mở được.
- Sau khi train, `models/als_pipeline/metadata/` tồn tại.

---

## CHƯƠNG 7: KHỞI TẠO SCHEMA CASSANDRA

### 7.1. Mục tiêu

Tạo **keyspace** `amazon_rs` và bảng **`recommendations`** trước khi Spark ghi dữ liệu.

### 7.2. Chuẩn bị

Container **amazon-cassandra** đã healthy.

### 7.3. Thao tác

```bash
source .venv/bin/activate
python scripts/init_cassandra_schema.py
```

### 7.4. DDL logic (theo script)

- `CREATE KEYSPACE IF NOT EXISTS ... SimpleStrategy, replication_factor=1` (phù hợp demo một nút).
- `CREATE TABLE IF NOT EXISTS ... ( user_id text PRIMARY KEY, recommended_items list<text> )`

**Vì sao `IF NOT EXISTS`:** chạy lại an toàn khi làm lại từ đầu.

### 7.5. Kiểm tra

Log script báo schema ready. Có thể dùng `cqlsh` trong container (tùy chọn, README có gợi ý).

### 7.6. Sự cố

**Connection refused:** Cassandra chưa sẵn sàng — đợi healthy, kiểm tra cổng 9042.

---

## CHƯƠNG 8: HUẤN LUYỆN BATCH VÀ LƯU MÔ HÌNH

### 8.1. Mục tiêu

Học **`Pipeline(StringIndexer_user, StringIndexer_item, ALS)`**, đánh giá **RMSE** trên tập test, lưu **`PipelineModel`** vào `models/als_pipeline/`.

### 8.2. Chuẩn bị

- CSV có mặt tại `DATA_CSV_PATH`.
- Java OK; trên Windows đã xử lý winutils nếu cần.

### 8.3. Thao tác

```bash
source .venv/bin/activate
cd /thư/mục/gốc/project
python src/1_batch_train.py
```

### 8.4. Xử lý trong mã (tóm tắt)

1. **`SparkSession`** `local[*]`, log WARN.
2. Đọc CSV với **schema cố định** (`RATINGS_SCHEMA`), bỏ dòng thiếu `user_id` / `parent_asin` / `rating`.
3. **`randomSplit`** train/test theo `TEST_FRACTION`.
4. **`pipeline.fit(train_df)`**, **`transform(test_df)`**, **`RegressionEvaluator`** RMSE.
5. **`pipeline_model.write().overwrite().save(MODEL_DIR)`**.
6. Ghi **`models/als_pipeline_meta.json`** (RMSE, số label, đường dẫn).

**StringIndexer:** `handleInvalid="keep"` — giữ user/item lạ ở bucket đặc biệt nếu có (streaming vẫn cần logic ALS phù hợp user đã biết trong train).

**ALS:** `coldStartStrategy="drop"` khi fit — bỏ user/item lạ trong ma trận huấn luyện.

**Bảng vai trò các stage trong `Pipeline` (sau khi fit):**

| Thứ tự stage | Lớp | Vai trò |
|--------------|-----|--------|
| 0 | `StringIndexer` (user) | `user_id` → `user_index` (0…N-1) |
| 1 | `StringIndexer` (item) | `parent_asin` → `item_index`; **labels** dùng để đổi ngược index → ASIN khi streaming |
| 2 | `ALSModel` | Ma trận tiềm ẩn; `recommendForUserSubset` sinh Top-K **theo chỉ số item** |

### 8.5. Vì sao phải lưu PipelineModel?

Structured Streaming **load cùng một pipeline đã fit**: các indexer và ALSModel đồng bộ với tập đã học; không train lại trên luồng trong demo này.

### 8.6. Kiểm tra

```bash
ls models/als_pipeline/metadata
```

Phải có thư mục **`metadata/`**. Log cuối có dạng `Training finished. Test RMSE = ...` và `Model directory: ...`.

### 8.7. Sự cố

- **`PipelineModel.save` lỗi (Windows):** xem Chương 4 và README §5.
- **CSV rỗng / không đọc được:** đường dẫn, quyền file.

---

## CHƯƠNG 9: PRODUCER KAFKA (GIẢ LẬP LUỒNG THỜI GIAN THỰC)

### 9.1. Mục tiêu

Đọc CSV bằng **Pandas**, gửi mỗi dòng là một tin JSON tới topic **`amazon_ratings`**.

### 9.2. Chuẩn bị

Kafka đang chạy; biến môi trường (nếu đổi) khớp broker.

### 9.3. Thao tác

```bash
source .venv/bin/activate
python src/2_kafka_producer.py --max-rows 200 --sleep 0.15
```

Tham số:

- **`--max-rows`:** số dòng tối đa (mặc định 1000).
- **`--sleep`:** giây nghỉ giữa hai tin (mặc định 1.0); giảm để demo nhanh hơn.

### 9.4. Chi tiết kỹ thuật

- **`KafkaProducer`** với `value_serializer` = JSON UTF-8.
- **`acks=all`**, **`retries=3`** — an toàn hơn khi gửi.
- Payload: `user_id`, `parent_asin`, `rating`, `timestamp` (int, thiếu thì 0).

### 9.5. Vì sao?

Tách **sinh luồng** khỏi Spark — dễ tái tạo lỗi/mô phỏng tốc độ.

### 9.6. Kiểm tra

Log dòng `Sent user=... item=...` và cuối cùng `Finished sending ... messages`.

---

## CHƯƠNG 10: STRUCTURED STREAMING, ALS VÀ GHI CASSANDRA

### 10.1. Mục tiêu

Đọc topic Kafka, parse JSON, cho mỗi micro-batch: tính Top-5 `parent_asin` gợi ý cho các user xuất hiện, **ghi Cassandra**.

### 10.2. Chuẩn bị

- Đã train và có `models/als_pipeline/metadata/`.
- Docker Kafka + Cassandra healthy.
- Đã chạy `init_cassandra_schema.py`.

### 10.3. Thao tác

**Terminal 1 (giữ chạy):**

```bash
source .venv/bin/activate
python src/3_streaming_app.py
```

**Lần đầu:** Spark có thể tải JAR qua Ivy — cần **mạng**, vài phút.

**Sau đó (Terminal 2):** chạy producer như Chương 9.

**Đợi** ít nhất một vài chu kỳ trigger (mặc định 5 giây) sau khi producer gửi — rồi mới query demo.

### 10.4. Cấu hình Spark Session (ý chính)

- `spark.jars.packages` = `SPARK_PACKAGES` (Kafka + Cassandra connector).
- `spark.cassandra.connection.host` = danh sách host từ config.
- `spark.driver.extraJavaOptions`: `-Dhadoop.home.dir`, `-Dhadoop.tmp.dir` trỏ `.hadoop_home` và `.spark_tmp` — ổn định checkpoint/FS trên máy dev.

### 10.5. Luồng query streaming

1. `readStream.format("kafka")` — `subscribe` = `KAFKA_TOPIC_RATINGS`, `startingOffsets` = `earliest` (xem `config.KAFKA_STARTING_OFFSETS`).
2. Parse **`value`** chuỗi sang struct với **`from_json`** và `JSON_SCHEMA`.
3. **`writeStream`** — `foreachBatch`, `checkpointLocation` = `CHECKPOINT_DIR`, trigger `processingTime` = `STREAM_TRIGGER_SECONDS`.

### 10.6. Logic `foreachBatch` (trọng tâm đồ án)

Không lặp lại toàn bộ mã; mô tả đúng thuật toán trong repo:

1. Nếu batch rỗng → return.
2. `users` = distinct `user_id` khác null.
3. `indexed = user_indexer.transform(users)` — thêm `user_index`.
4. `als_model.recommendForUserSubset(user_vectors, 5)` — kết quả có cột `recommendations` (danh sách struct chứa `item_index`).
5. Join ngược với `user_id`.
6. Với mỗi user, duyệt `recommendations`, đổi `item_index` → **`parent_asin`** bằng `item_labels[idx]` ( `item_labels` = `pipeline_model.stages[1].labels` ).
7. **`write`** format `org.apache.spark.sql.cassandra`, mode **append**, keyspace/table từ config.

**Ghi chép:** gợi ý phụ thuộc user đã có trong **tập đã index khi train**; user hoàn toàn lạ có thể không có vector hợp lệ — README đã nêu.

### 10.7. Làm sạch checkpoint (tùy chọn)

Khi đổi topic/logic và muốn bắt đầu sạch:

```bash
rm -rf checkpoints/streaming
mkdir -p checkpoints/streaming
```

### 10.8. Kiểm tra

- Log: `Structured Streaming đã start` và sau khi có dữ liệu: `Batch ... wrote ... user recommendation rows to Cassandra`.

### 10.9. Sự cố

| Hiện tượng | Gợi ý |
|------------|--------|
| Thiếu `metadata/` | Chạy `1_batch_train.py`. |
| Không ghi Cassandra | Train OK? Streaming chạy? Producer gửi user có trong ngữ cảnh indexer? |
| Mất offset / dữ liệu cũ | Hiểu `startingOffsets` và checkpoint; reset checkpoint nếu cần (cẩn trọng). |

### 10.10. Gói JAR (Ivy) và lần đầu chạy streaming

`SparkSession` cấu hình `spark.jars.packages` trỏ tới:

- **spark-sql-kafka-0-10** — nguồn Structured Streaming đọc Kafka.
- **spark-cassandra-connector** — ghi DataFrame vào Cassandra bằng format `org.apache.spark.sql.cassandra`.

Spark (qua Ivy) có thể **tải các JAR** lần đầu — cần **internet**. Sau khi cache, các lần sau thường nhanh hơn. Nếu máy **offline**, cần chiến lược khác (prefetch JAR, mirror nội bộ) nằm ngoài phạm vi đồ án demo.

### 10.11. `failOnDataLoss=false`

Trong mã, `readStream` đặt `failOnDataLoss` = `false` để giảm crash khi metadata Kafka/offset không khớp trong môi trường dev. **Trade-off:** có thể bỏ sót hoặc đọc không an toàn trong production — đồ án **không** khuyến nghị bật vô điều kiện trên hệ thống thật.

### 10.12. Ghi Cassandra `append` và khóa chính

Bảng `recommendations` có **PRIMARY KEY** `user_id`. Mỗi lần streaming ghi **append**, nếu cùng `user_id` xuất hiện lại, Cassandra có thể **từ chối** hoặc gây lỗi tùy phiên bản/cấu hình — trong thực tế người ta thường dùng **UPSERT** (`INSERT` với cùng key) hoặc thiết kế bảng/time-window. Code demo dùng **append**; trong luồng lab, thường mỗi user được ghi khi có batch mới và ít trùng lặp nếu demo một vòng. Nếu gặp lỗi khi chạy lặp, xem xét **truncate** bảng hoặc đổi key/timeuuid trong phiên bản sau.

### 10.13. Vì sao dùng `collect()` trong `foreachBatch`?

Vòng lặp Python trên kết quả `collect()` đưa dữ liệu về driver — **không** scale cho batch cực lớn. Với demo **hàng trăm–vài nghìn** user/batch trên máy cá nhân, cách này **đơn giản để hiểu**. Để scale, cần viết logic hoàn toàn distributed (ví dụ join với broadcast labels, hoặc API khác của Spark MLlib phù hợp).

### 10.14. Đồng bộ schema JSON với producer

Schema `JSON_SCHEMA` trong `3_streaming_app.py` phải **khớp** khóa JSON mà `2_kafka_producer.py` gửi (`user_id`, `parent_asin`, `rating`, `timestamp`). Nếu đổi tên cột hoặc kiểu mà không đổi cả hai phía, parse `from_json` sẽ **null** hoặc sai — streaming vẫn chạy nhưng **không** sinh gợi ý đúng.

---

## CHƯƠNG 11: DEMO TRUY VẤN NGƯỜI DÙNG

### 11.1. Mục tiêu

Nhập **`user_id`**, đọc bảng `recommendations`, in **Top 5** `parent_asin` dạng bảng ASCII.

### 11.2. Thao tác

Tương tác:

```bash
source .venv/bin/activate
python src/4_demo_query.py
```

Nhập `user_id` khi được hỏi.

**Không tương tác (pipe):**

```bash
USER=$(tail -n +2 data/Musical_Instruments.csv | head -1 | cut -d, -f1)
printf '%s\n' "$USER" | python src/4_demo_query.py
```

**Windows PowerShell (pipe một user cố định hoặc đọc từ file):**

```powershell
Get-Content data\Musical_Instruments.csv -TotalCount 2 | Select-Object -Last 1
# Copy user_id cột 1, sau đó:
"YOUR_USER_ID" | python src/4_demo_query.py
```

**Vì sao lấy user từ đầu file:** producer với `--max-rows` nhỏ chỉ gửi các dòng đầu CSV — user đó chắc chắn nằm trong luồng demo.

### 11.3. Kiểm tra

Bảng in ra với cột `#` và `parent_asin (recommended)`. Nếu không có dữ liệu: xem lại streaming/producer/user id (README mục 11).

---

## CHƯƠNG 12: KẾT LUẬN VÀ HƯỚNG PHÁT TRIỂN

### 12.1. Kết luận

Đồ án đã lắp ráp pipeline **Kafka → Spark Structured Streaming + ALS PipelineModel → Cassandra**, có bước **huấn luyện offline**, **đánh giá RMSE**, và **demo truy vấn** — đáp ứng kiến trúc Big Data cục bộ trong phạm vi môn học.

### 12.2. Hạn chế

- Triển khai **đơn nút**, không HA cho Kafka/Cassandra.
- ALS và indexer cố định sau train — không mô tả **online learning** đầy đủ.
- Spark **collect()** trên batch nhỏ trong `foreachBatch` — phù hợp demo, cần tối ưu khi dữ liệu lớn.

### 12.3. Hướng phát triển

- Triển khai cluster, giám sát (Prometheus/Grafana), bảo mật Kafka (SASL/SSL).
- Tối ưu ghi Cassandra (batch size, TTL, compaction).
- Thử nghiệm siêu tham số ALS và đánh giá ngoài RMSE (precision@K, v.v.) nếu có nhãn thích hợp.

---

## PHẦN BỔ SUNG: LÀM LẠI TRÊN MÁY “TRẮNG” (KHÔNG GIẢ ĐỊNH KIẾN THỨC TRƯỚC)

Phần này là **checklist một luồng** — bạn chỉ cần làm lần lượt từ trên xuống; nếu một bước fail, **dừng** và xử lý theo cột “Nếu lỗi” trước khi sang bước kế.

### B1. Bạn sẽ cài những gì?

| Thứ cần có | Kiểm tra | Nếu lỗi |
|------------|----------|---------|
| Git / thư mục project đã giải nén | `ls` thấy `requirements.txt`, `src/` | Clone/unzip lại đúng cấu trúc README §10 |
| Python 3.10+ | `python3 --version` | Cài Python từ python.org hoặc apt |
| Java (JDK) | `java -version` | `sudo apt install openjdk-17-jdk` |
| Docker | `docker --version` và `docker compose version` | Cài Docker Desktop / Engine theo OS |

### B2. Tạo venv và cài thư viện

```bash
cd /đường/dẫn/Amazon_Musical_Instruments
python3 -m venv .venv
source .venv/bin/activate
pip install -U pip
pip install -r requirements.txt
```

**Kỳ vọng:** không có dòng `ERROR` đỏ; cuối cùng `Successfully installed ...`.

**Nếu lỗi:** thiếu `venv` → cài `python3-venv`. Thiếu compiler cho wheel hiếm → trên Linux có thể cần `build-essential` (ít gặp với stack này).

### B3. Đặt file dữ liệu

Tải hoặc copy **`Musical_Instruments.csv`** vào `data/`. Mở 3 dòng đầu bằng editor:

- Dòng 1 phải là `user_id,parent_asin,rating,timestamp`.
- Dòng 2 trở đi có dữ liệu (không được để trống toàn file).

### B4. Khởi động Docker

```bash
docker compose up -d
docker compose ps
```

**Kỳ vọng:** sau vài chục giây, các service chuyển **healthy** hoặc ít nhất **Up**. Cassandra có thể chậm nhất.

**Nếu lỗi:** Docker daemon không chạy → khởi động Docker Desktop / `sudo service docker start`. Cổng bận → đổi map cổng trong `docker-compose.yml` (nhớ đổi luôn env Kafka/Cassandra khi kết nối).

### B5. Schema Cassandra

```bash
source .venv/bin/activate
python scripts/init_cassandra_schema.py
```

**Kỳ vọng:** log báo schema ready.

### B6. Train (bắt buộc có model)

```bash
python src/1_batch_train.py
ls models/als_pipeline/metadata
```

**Kỳ vọng:** RMSE in ra; thư mục `metadata` tồn tại.

**Windows native:** chạy `python scripts/verify_winutils.py` **trước B6**. Nếu save model fail → README §5.

### B7. Hai terminal cho demo luồng

**Terminal A**

```bash
cd .../Amazon_Musical_Instruments && source .venv/bin/activate
python src/3_streaming_app.py
```

Đợi dòng kiểu **Structured Streaming đã start**. Giữ cửa sổ này.

**Terminal B** (mới)

```bash
cd .../Amazon_Musical_Instruments && source .venv/bin/activate
python src/2_kafka_producer.py --max-rows 200 --sleep 0.15
```

**Kỳ vọng:** Terminal B in `Finished sending ...`; Terminal A sau vài giây in `Batch ... wrote ... rows`.

### B8. Query

**Terminal C**

```bash
cd .../Amazon_Musical_Instruments && source .venv/bin/activate
USER=$(tail -n +2 data/Musical_Instruments.csv | head -1 | cut -d, -f1)
printf '%s\n' "$USER" | python src/4_demo_query.py
```

**Kỳ vọng:** bảng ASCII Top 5.

**Nếu “No recommendations”:** đợi thêm 30 giây; kiểm tra Terminal A có ghi batch không; thử user khác từ các dòng đầu CSV.

### B9. Dọn dẹp an toàn

- Terminal A: **Ctrl+C** dừng streaming.
- `docker compose down` nếu không cần stack nữa.

---

## PHỤ LỤC

### A. Trình tự terminal khuyến nghị (sơ đồ thứ tự)

**Dạng liệt kê (dán vào Word/PDF):**

```text
1. cd project && source .venv/bin/activate
2. docker compose up -d  &&  docker compose ps   (đợi healthy)
3. python scripts/init_cassandra_schema.py
4. [Windows native] python scripts/verify_winutils.py
5. python src/1_batch_train.py
6. ls models/als_pipeline/metadata
7. Terminal A: python src/3_streaming_app.py   (giữ chạy)
8. Terminal B: python src/2_kafka_producer.py --max-rows 200 --sleep 0.15
9. Đợi ~15–30 giây (micro-batch)
10. Terminal C: python src/4_demo_query.py
11. Ctrl+C trên Terminal A khi xong
```

**Mermaid (tùy chọn):**

```mermaid
sequenceDiagram
  participant Dev as Nguoi_dung
  participant Docker as Docker_Compose
  participant CasInit as init_cassandra_schema
  participant Train as 1_batch_train
  participant Stream as 3_streaming_app
  participant Prod as 2_kafka_producer
  participant Demo as 4_demo_query

  Dev->>Docker: up -d, ps healthy
  Dev->>CasInit: python script
  Dev->>Train: python 1_batch_train
  Dev->>Stream: start (blocking)
  Dev->>Prod: gui Kafka
  Note over Stream: foreachBatch ghi Cassandra
  Dev->>Demo: truy van user_id
```

### B. Biến môi trường (theo README §9)

| Biến | Mặc định | Ý nghĩa |
|------|----------|---------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Broker Kafka |
| `CASSANDRA_HOSTS` | `127.0.0.1` | Danh sách host, phân tách dấu phẩy |
| `CASSANDRA_PORT` | `9042` | Cổng CQL |
| `CASSANDRA_PROTOCOL_VERSION` | `5` | Native protocol cho Cassandra 4.x |
| `CASSANDRA_LOCAL_DC` | `datacenter1` | Khớp image `cassandra:4.1` |

### C. Tham chiếu lệnh nhanh (copy-paste)

```bash
cd ~/projects/Amazon_Musical_Instruments
source .venv/bin/activate

docker compose up -d
docker compose ps

python scripts/init_cassandra_schema.py
python src/1_batch_train.py
ls models/als_pipeline/metadata

# Terminal A
python src/3_streaming_app.py

# Terminal B
python src/2_kafka_producer.py --max-rows 200 --sleep 0.15

# Terminal C (sau 15–30 giây)
USER=$(tail -n +2 data/Musical_Instruments.csv | head -1 | cut -d, -f1)
printf '%s\n' "$USER" | python src/4_demo_query.py
```

### D. Bảng xử lý sự cố tổng hợp (rút từ README §11)

| Hiện tượng | Hướng xử lý |
|------------|-------------|
| `java` không tìm thấy | Cài JDK; kiểm tra PATH. |
| Lỗi `PipelineModel.save` / checkpoint (Windows) | winutils hoặc WSL2. |
| Python worker không kết nối | Cùng Python driver/worker (`PYSPARK_*`). |
| Kafka không consume | `docker compose ps`, broker đúng, firewall. |
| Cassandra Connection refused | Đợi healthy; cổng 9042. |
| Streaming không ghi | Train thành công; user trong ngữ cảnh ALS/indexer. |
| No recommendations for user_id | User phải có trong luồng đã gửi; đợi thêm micro-batch. |

### E. Thuật ngữ Anh–Việt (tra nhanh)

| Thuật ngữ | Giải thích ngắn |
|-----------|-----------------|
| Topic | Tên “kênh” tin nhắn trong Kafka. |
| Producer / Consumer | Chương trình gửi / nhận tin trên topic. |
| Bootstrap servers | Danh sách broker Kafka (host:port) để client kết nối lần đầu. |
| Micro-batch | Gom tin trong một khoảng thời gian trigger để xử lý một DataFrame. |
| Checkpoint | Thư mục Spark lưu offset/trạng thái streaming. |
| Pipeline / PipelineModel | Chuỗi bước ML (indexer + ALS) — model đã fit để lưu/load. |
| StringIndexer | Biến chuỗi category thành chỉ số 0…N-1; có thuộc tính `labels`. |
| RMSE | Căn bậc hai trung bình bình phương sai số (đánh giá offline). |
| Keyspace | “Database logic” trong Cassandra chứa các bảng. |
| Primary key | Khóa định danh một hàng; ở đây `user_id`. |

### F. Tài liệu tham khảo gợi ý (điền đủ thông tin theo quy định trích dẫn)

1. Tài liệu Apache Spark — Structured Streaming Programming Guide (Apache Software Foundation).  
2. Tài liệu PySpark MLlib — Collaborative Filtering (ALS).  
3. Apache Kafka Documentation — Introduction.  
4. Apache Cassandra Documentation — CQL.  
5. README và mã nguồn project **Amazon_Musical_Instruments** (thư mục gốc repository).

---

**Hết báo cáo nội dung kỹ thuật.** Điền **trang bìa, lời cảm ơn, tài liệu tham khảo, lời cam đoan** theo quy định khoa/giảng viên.
