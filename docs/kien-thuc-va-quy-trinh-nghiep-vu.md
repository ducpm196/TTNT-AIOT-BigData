# Kiến thức và quy trình nghiệp vụ — onboarding đồ án Amazon Musical Instruments

Tài liệu này hỗ trợ **người mới** nắm **quy trình nghiệp vụ end-to-end**, **hợp đồng kỹ thuật** khớp mã nguồn, và **lộ trình học** có mục tiêu. Không thay thế báo cáo hay README; ba nguồn bổ sung cho nhau.

| Nguồn | Vai trò |
|--------|---------|
| [README.md](../README.md) | Lệnh cài đặt, Docker, demo đa terminal, xử lý sự cố thực hành |
| [docs/bao-cao-do-an.md](bao-cao-do-an.md) | Lý thuyết, giải thích từng chương, phụ lục, checklist “máy trắng” |
| [docs/so-do-ham-va-thuc-thi.md](so-do-ham-va-thuc-thi.md) | Sơ đồ gọi hàm, thứ tự thực thi từng script, runtime đa terminal |
| **File này** | Quy trình nghiệp vụ (tiền/hậu kiện), hợp đồng dữ liệu, tra cứu nhanh, tự kiểm |

---

## Mục lục

1. [Lộ trình học tập (module)](#1-lộ-trình-học-tập-module)
2. [Quy trình nghiệp vụ chuẩn (E1–E9)](#2-quy-trình-nghiệp-vụ-chuẩn-e1e9)
3. [Sơ đồ phụ thuộc và luồng dữ liệu](#3-sơ-đồ-phụ-thuộc-và-luồng-dữ-liệu)
4. [Kiến thức kỹ thuật cốt lõi (khớp code)](#4-kiến-thức-kỹ-thuật-cốt-lõi-khớp-code)
5. [Tra cứu nhanh: biến môi trường và file](#5-tra-cứu-nhanh-biến-môi-trường-và-file)
6. [Checklist trước demo và câu tự kiểm](#6-checklist-trước-demo-và-câu-tự-kiểm)

---

## 1. Lộ trình học tập (module)

Mỗi module: **mục tiêu** → **khái niệm tối thiểu** → **thực hành trên repo** → **đọc thêm** trong [bao-cao-do-an.md](bao-cao-do-an.md).

### Module A — Vai trò từng thành phần trong stack

- **Mục tiêu:** Giải thích được vì sao có Kafka, Spark (batch + streaming), Cassandra trong một pipeline gợi ý.
- **Khái niệm:** Tách **sản xuất sự kiện** (producer) và **tiêu thụ** (Spark); lưu kết quả tra cứu theo khóa người dùng (Cassandra).
- **Thực hành:** Đọc sơ đồ trong README mục 1; mở [`src/config.py`](../src/config.py) và liệt kê hằng số Kafka / Cassandra / đường dẫn model.
- **Đọc thêm:** Chương 1–3 báo cáo.

### Module B — ALS, ma trận thưa và Pipeline MLlib

- **Mục tiêu:** Hiểu ALS là phân rã ma trận user–item; biết vì sao cần `StringIndexer` và thứ tự stage cố định.
- **Khái niệm:** `user_id` / `parent_asin` là chuỗi; ALS trong MLlib cần chỉ số nguyên → hai `StringIndexer` + `ALS` trong một `Pipeline`.
- **Thực hành:** Đọc [`src/1_batch_train.py`](../src/1_batch_train.py): `RATINGS_SCHEMA`, `Pipeline`, `RegressionEvaluator` (RMSE), `PipelineModel.save`.
- **Đọc thêm:** Chương 2 (§2.1), Chương 8 báo cáo.

### Module C — Kafka: topic, JSON, producer

- **Mục tiêu:** Nắm topic mặc định, định dạng payload, và tham số CLI producer.
- **Khái niệm:** Topic = kênh tin nhắn; mỗi tin là JSON UTF-8 (`value` của Kafka).
- **Thực hành:** Đọc `row_to_payload` và `produce_ratings` trong [`src/2_kafka_producer.py`](../src/2_kafka_producer.py); chạy producer sau khi Kafka healthy (theo README §6–8).
- **Đọc thêm:** Chương 2 (§2.2), Chương 9 báo cáo.

### Module D — Structured Streaming: micro-batch, checkpoint, offset

- **Mục tiêu:** Giải thích được micro-batch, `startingOffsets`, `checkpointLocation`, và vì sao phải đợi vài chu kỳ trigger sau khi producer gửi.
- **Khái niệm:** Spark gom tin trong cửa sổ thời gian (`STREAM_TRIGGER_SECONDS`); checkpoint lưu metadata để phục hồi / tiếp tục đọc Kafka.
- **Thực hành:** Đọc `build_streaming_query` trong [`src/3_streaming_app.py`](../src/3_streaming_app.py): `readStream`, `from_json`, `foreachBatch`, `trigger(processingTime=...)`.
- **Đọc thêm:** Chương 2 (§2.3, §2.6–2.7), Chương 10 báo cáo.

### Module E — Logic gợi ý trong streaming (điểm khác tutorial thông thường)

- **Mục tiêu:** Nêu được các bước: user distinct → `user_index` → `recommendForUserSubset` → map `item_index` → `parent_asin` qua **labels** của indexer sản phẩm.
- **Khái niệm:** Không chỉ `transform` để có `prediction` cho từng dòng rating; hệ thống sinh **Top-K item** từ mô hình ALS đã học.
- **Thực hành:** Đọc `build_foreach_batch_handler`, `_append_recommendations_to_cassandra`, và `run_until_terminated` (load `pipeline_model.stages[1].labels`) trong [`src/3_streaming_app.py`](../src/3_streaming_app.py).
- **Đọc thêm:** Chương 3 (§3.3), Chương 10 (§10.6) báo cáo.

### Module F — Cassandra schema và demo đọc

- **Mục tiêu:** Giải thích keyspace, bảng, khóa chính; chạy demo query theo `user_id`.
- **Khái niệm:** Partition key `user_id` phục vụ truy vấn “gợi ý của user X”; cột `recommended_items` là `list<text>`.
- **Thực hành:** Chạy [`scripts/init_cassandra_schema.py`](../scripts/init_cassandra_schema.py); đọc [`src/4_demo_query.py`](../src/4_demo_query.py).
- **Đọc thêm:** Chương 2 (§2.5), Chương 7, Chương 11 báo cáo.

### Module G — Chạy end-to-end và đọc log

- **Mục tiêu:** Thực hiện đúng thứ tự terminal; nhận biết log “Structured Streaming đã start”, “Batch … wrote … rows”, “Finished sending …”.
- **Thực hành:** Làm theo README §8 và Phần bổ sung B1–B9 trong báo cáo.
- **Đọc thêm:** Phụ lục A báo cáo (trình tự terminal khuyến nghị).

---

## 2. Quy trình nghiệp vụ chuẩn (E1–E9)

Quy trình dưới đây là **chuẩn vận hành demo** trên máy cục bộ. Không đảo thứ tự tiền điều kiện đã nêu.

| ID | Tác nhân | Tiền điều kiện | Đầu vào | Đầu ra / artifact | Hậu kiểm | Liên kết mã |
|----|----------|----------------|---------|-------------------|----------|-------------|
| **E1** | Dev + Docker | OS có Docker Engine + Compose | Repo đã clone, đủ RAM (~≥8 GB khuyến nghị) | Container Zookeeper, Kafka, Cassandra chạy | `docker compose ps` — service **Up** / **healthy** khi có | [`docker-compose.yml`](../docker-compose.yml) |
| **E2** | Dev | E1; JDK + Python venv + `pip install -r requirements.txt` | — | Môi trường chạy PySpark / kafka-python / cassandra-driver | `java -version`, `python -c "import pyspark"` | [README §2–4](../README.md) |
| **E3** | Dev | E2 | File `data/Musical_Instruments.csv` (header đúng) | CSV sẵn sàng cho train và producer | Mở vài dòng đầu: cột `user_id,parent_asin,rating,timestamp` | [README §3](../README.md) |
| **E4** | `scripts/init_cassandra_schema.py` | E1 — Cassandra healthy | `CASSANDRA_HOSTS`, `CASSANDRA_PORT` (mặc định `127.0.0.1:9042`) | Keyspace `amazon_rs`, bảng `recommendations` | Log `Schema ready: amazon_rs.recommendations` | [`init_cassandra_schema.py`](../scripts/init_cassandra_schema.py) |
| **E5** | Dev (Windows native) | E2 trên Windows | — | `winutils` / `HADOOP_HOME` hợp lệ nếu cần | `python scripts/verify_winutils.py` → OK | [`scripts/verify_winutils.py`](../scripts/verify_winutils.py), [`config.prepare_local_spark_environment`](../src/config.py) |
| **E6** | `src/1_batch_train.py` | E3; E5 nếu Windows | CSV tại `DATA_CSV_PATH` | Thư mục `models/als_pipeline/` có **`metadata/`**, có thể có `als_pipeline_meta.json` | `ls models/als_pipeline/metadata`; log RMSE | [`1_batch_train.py`](../src/1_batch_train.py) |
| **E7** | `src/3_streaming_app.py` | E1, E4, E6; mạng lần đầu (tải JAR Ivy) | Kafka topic (auto-create), model đã lưu | Query streaming chạy; checkpoint dưới `checkpoints/streaming/` | Log `Structured Streaming đã start`; sau có dữ liệu: `Batch … wrote … user recommendation rows to Cassandra` | [`3_streaming_app.py`](../src/3_streaming_app.py) `run_until_terminated`, `build_streaming_query` |
| **E8** | `src/2_kafka_producer.py` | E1; E7 đang chạy hoặc start ngay sau khi streaming đã start | CSV + `--max-rows`, `--sleep` | Tin JSON trên topic `amazon_ratings` | Log `Finished sending N messages`; Kafka không báo lỗi client | [`2_kafka_producer.py`](../src/2_kafka_producer.py) |
| **E9** | `src/4_demo_query.py` | E7 đã xử lý ít nhất một micro-batch có user cần tra cứu | `user_id` (string) | In Top-5 `parent_asin` dạng bảng | Có dòng gợi ý; nếu trống — đợi thêm vài chu kỳ trigger, kiểm tra user có trong luồng demo | [`4_demo_query.py`](../src/4_demo_query.py) |

**Ghi chú nghiệp vụ**

- **E6 trước E7:** Streaming **bắt buộc** có `PipelineModel` (lỗi thiếu `metadata/` nếu chưa train).
- **E4 trước E7:** Tránh lỗi ghi bảng không tồn tại.
- **E7/E8:** Thực hành tốt là **bật streaming trước**, rồi chạy producer; đợi ≥ một vài lần `STREAM_TRIGGER_SECONDS` trước khi kết luận Cassandra chưa có dữ liệu.

---

## 3. Sơ đồ phụ thuộc và luồng dữ liệu

### 3.1. Thứ tự phụ thuộc nghiệp vụ

```mermaid
flowchart TD
  E1[E1_Docker_stack]
  E2[E2_JDK_Python_venv]
  E3[E3_CSV_in_data]
  E4[E4_init_Cassandra_schema]
  E5[E5_winutils_if_Windows]
  E6[E6_batch_train_model]
  E7[E7_streaming_app]
  E8[E8_kafka_producer]
  E9[E9_demo_query]

  E1 --> E2
  E2 --> E3
  E1 --> E4
  E2 --> E5
  E3 --> E6
  E4 --> E7
  E6 --> E7
  E5 --> E6
  E7 --> E8
  E7 --> E9
  E8 --> E9
```

### 3.2. Luồng dữ liệu (artifact)

```mermaid
flowchart LR
  csv[CSV_ratings]
  batch[batch_train]
  model[PipelineModel_dir]
  prod[kafka_producer]
  topic[Kafka_topic]
  stream[streaming_app]
  cas[Cassandra_table]
  demo[demo_query]

  csv --> batch
  batch --> model
  csv --> prod
  prod --> topic
  topic --> stream
  model -. load .-> stream
  stream --> cas
  cas --> demo
```

---

## 4. Kiến thức kỹ thuật cốt lõi (khớp code)

### 4.1. Hợp đồng JSON (Kafka `value`)

Producer tạo payload bằng `row_to_payload` ([`2_kafka_producer.py`](../src/2_kafka_producer.py)):

| Khóa | Kiểu ý nghĩa | Ghi chú |
|------|----------------|---------|
| `user_id` | string | Bắt buộc trong CSV |
| `parent_asin` | string | Bắt buộc trong CSV |
| `rating` | float | Bắt buộc trong CSV |
| `timestamp` | int | Thiếu hoặc lỗi parse → `0` |

Streaming parse bằng `JSON_SCHEMA` trong [`3_streaming_app.py`](../src/3_streaming_app.py): `user_id`/`parent_asin` `StringType`, `rating` `DoubleType`, `timestamp` `LongType`. **Đổi tên cột hoặc kiểu một phía mà không đổi phía kia** → parse sai hoặc null, gợi ý không đúng kỳ vọng (xem báo cáo §10.14).

### 4.2. Pipeline MLlib sau khi fit (thứ tự stage)

| Stage index | Thành phần | Vai trò trong repo |
|-------------|------------|---------------------|
| `stages[0]` | `StringIndexer` (user) | `transform(users)` để có `user_index` trong streaming |
| `stages[1]` | `StringIndexer` (item) | Thuộc tính **`labels`**: map `item_index` → `parent_asin` |
| `stages[2]` | `ALSModel` | `recommendForUserSubset(user_vectors, 5)` |

**Quy tắc:** Thứ tự **user indexer → item indexer → ALS** phải **trùng** giữa [`1_batch_train.py`](../src/1_batch_train.py) và cách truy cập `stages[0|1|2]` trong [`3_streaming_app.py`](../src/3_streaming_app.py). Đổi thứ tự stage khi train mà không cập nhật streaming sẽ sai mapping.

### 4.3. Streaming: cấu hình và trade-off

- **`kafka.bootstrap.servers`:** `config.KAFKA_BOOTSTRAP_SERVERS` (mặc định `localhost:9092`, có thể danh sách qua biến môi trường).
- **`subscribe`:** `config.KAFKA_TOPIC_RATINGS` → `amazon_ratings`.
- **`startingOffsets`:** `config.KAFKA_STARTING_OFFSETS` (mặc định `earliest`).
- **`failOnDataLoss`:** `false` trong mã — giảm crash môi trường dev; **không** coi đây là cấu hình production mặc định (báo cáo §10.11).
- **`checkpointLocation`:** `CHECKPOINT_DIR` (mặc định `checkpoints/streaming/`). Reset khi cần “quên offset” có chủ đích: xóa thư mục checkpoint (cẩn trọng — báo cáo §10.7).
- **Trigger:** `processingTime=config.STREAM_TRIGGER_SECONDS` (mặc định `"5 seconds"` trong [`config.py`](../src/config.py)).
- **`foreachBatch`:** Dùng `collect()` trên kết quả gợi ý — đơn giản cho demo, **không** mục tiêu scale batch cực lớn (báo cáo §10.13).

### 4.4. Cassandra: schema và ghi

- DDL khớp [`init_cassandra_schema.py`](../scripts/init_cassandra_schema.py): `user_id text PRIMARY KEY`, `recommended_items list<text>`.
- Ghi qua connector: `write.format("org.apache.spark.sql.cassandra").mode("append")` trong `_append_recommendations_to_cassandra`. Với **cùng `user_id`**, kiểu demo **append** có thể gây vấn đề khi chạy lặp — xem báo cáo §10.12 (truncate / thiết kế upsert trong phiên bản sau).

### 4.5. Người dùng “lạ” so với indexer

Gợi ý dựa trên vector user trong mô hình đã học. User không xuất hiện trong ngữ cảnh indexer đã fit có thể không cho kết quả hợp lệ / không có hàng ghi — README và báo cáo đã nêu; demo nên dùng `user_id` từ các dòng đầu CSV khi producer chỉ gửi `--max-rows` nhỏ.

---

## 5. Tra cứu nhanh: biến môi trường và file

### 5.1. Biến môi trường (Priority: env → default trong code)

| Biến | Mặc định / ý nghĩa |
|------|---------------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |
| `CASSANDRA_HOSTS` | `127.0.0.1` (có thể nhiều host, phân tách `,`) |
| `CASSANDRA_PORT` | `9042` |
| `CASSANDRA_PROTOCOL_VERSION` | `5` (native protocol Cassandra 4.x) |
| `CASSANDRA_LOCAL_DC` | `datacenter1` |

Toàn bộ định nghĩa: [`src/config.py`](../src/config.py).

### 5.2. Hằng số cố định quan trọng (không qua env)

| Hằng | Giá trị |
|------|---------|
| `KAFKA_TOPIC_RATINGS` | `amazon_ratings` |
| `CASSANDRA_KEYSPACE` | `amazon_rs` |
| `CASSANDRA_TABLE_RECOMMENDATIONS` | `recommendations` |
| `MODEL_DIR` | `models/als_pipeline` |
| `CHECKPOINT_DIR` | `checkpoints/streaming` |
| `STREAM_TRIGGER_SECONDS` | `"5 seconds"` |
| `KAFKA_STARTING_OFFSETS` | `earliest` |
| `SPARK_PACKAGES` | Kafka SQL connector + Cassandra connector (Scala 2.12, khớp PySpark 3.5.1) |

### 5.3. File ↔ trách nhiệm

| File | Trách nhiệm ngắn |
|------|------------------|
| [`src/config.py`](../src/config.py) | Một nguồn hằng số cho toàn project |
| [`docker-compose.yml`](../docker-compose.yml) | Zookeeper 2181, Kafka 9092, Cassandra 9042 |
| [`scripts/init_cassandra_schema.py`](../scripts/init_cassandra_schema.py) | DDL keyspace + bảng |
| [`src/1_batch_train.py`](../src/1_batch_train.py) | Train Pipeline, RMSE, lưu model |
| [`src/2_kafka_producer.py`](../src/2_kafka_producer.py) | CSV → JSON → Kafka |
| [`src/3_streaming_app.py`](../src/3_streaming_app.py) | Kafka streaming → Top-5 → Cassandra |
| [`src/4_demo_query.py`](../src/4_demo_query.py) | Đọc Cassandra theo `user_id` |

---

## 6. Checklist trước demo và câu tự kiểm

### 6.1. Checklist (tick trước khi demo)

- [ ] Docker: `docker compose ps` — Kafka và Cassandra sẵn sàng.
- [ ] `data/Musical_Instruments.csv` tồn tại, header đúng.
- [ ] `source .venv/bin/activate` (hoặc tương đương Windows).
- [ ] Đã chạy `python scripts/init_cassandra_schema.py` thành công.
- [ ] (Windows native) `python scripts/verify_winutils.py` OK.
- [ ] Đã chạy `python src/1_batch_train.py` và có `models/als_pipeline/metadata/`.
- [ ] Terminal 1: `python src/3_streaming_app.py` — thấy log streaming đã start.
- [ ] Terminal 2: `python src/2_kafka_producer.py` với `--max-rows` / `--sleep` phù hợp.
- [ ] Đợi ít nhất vài chu kỳ trigger (ví dụ ≥15–30 giây tùy tải).
- [ ] Terminal 3: `python src/4_demo_query.py` với `user_id` từ đầu file CSV.

### 6.2. Câu tự kiểm (đáp án ngắn)

1. **Vì sao phải train batch trước streaming?** — Streaming load `PipelineModel` đã fit; thiếu `metadata/` thì không chạy được.
2. **Topic Kafka mặc định là gì?** — `amazon_ratings`.
3. **Checkpoint dùng làm gì?** — Lưu trạng thái query streaming / offset liên quan để phục hồi và tiếp tục; reset có chủ đích khi đổi logic hoặc muốn đọc lại từ đầu (xem báo cáo §10.7).
4. **Sau `recommendForUserSubset`, vì sao cần `item_labels`?** — Kết quả Top-K là `item_index`; cần mảng `labels` của item `StringIndexer` để đổi về `parent_asin`.
5. **Vì sao micro-batch có thể khiến Cassandra chưa có dữ liệu ngay sau khi producer kết thúc?** — Trigger theo thời gian; phải chờ batch xử lý.
6. **`failOnDataLoss=false` nghĩa là gì cho production?** — Chỉ là trade-off thân thiện dev; production cần chiến lược offset/monitoring rõ ràng (báo cáo §10.11).
7. **Partition key của bảng recommendations là gì?** — `user_id`.
8. **CSV tối thiểu cho producer cần cột nào?** — `user_id`, `parent_asin`, `rating` (và nên có `timestamp`; thiếu thì gửi `0`).

---

*Tài liệu này căn chỉnh với mã trong nhánh hiện tại của repository. Khi đổi `config.py` hoặc luồng streaming, cập nhật song song file này và [bao-cao-do-an.md](bao-cao-do-an.md) / [README.md](../README.md).*
