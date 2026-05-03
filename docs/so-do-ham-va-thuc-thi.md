# Sơ đồ hàm và thứ tự thực thi — mã nguồn đồ án

Tài liệu trả lời trực tiếp:

1. **Code được gọi theo thứ tự nào** trong từng script (từ entry point xuống helper).
2. **Tiến trình chạy trên máy ra sao** khi demo (blocking, vòng lặp, terminal).

**Đọc kèm:** [README.md](../README.md) (lệnh), [docs/kien-thuc-va-quy-trinh-nghiep-vu.md](kien-thuc-va-quy-trinh-nghiep-vu.md) (tiền điều kiện E1–E9), [src/config.py](../src/config.py) (hằng số).

---

## Mục lục

1. [Bảng entry point](#1-bảng-entry-point)
2. [`scripts/init_cassandra_schema.py`](#2-scriptsinit_cassandra_schemapy)
3. [`src/1_batch_train.py`](#3-src1_batch_trainpy)
4. [`src/2_kafka_producer.py`](#4-src2_kafka_producerpy)
5. [`src/3_streaming_app.py`](#5-src3_streaming_apppy)
6. [`src/4_demo_query.py`](#6-src4_demo_querypy)
7. [`src/config.py` — ai dùng gì](#7-srcconfigpy--ai-dùng-gì)
8. [Trình tự runtime khi demo](#8-trình-tự-runtime-khi-demo)

---

## 1. Bảng entry point

| Lệnh | File | Vai trò | Kết thúc |
|------|------|---------|----------|
| `python scripts/init_cassandra_schema.py` | [`scripts/init_cassandra_schema.py`](../scripts/init_cassandra_schema.py) | Tạo keyspace + bảng Cassandra | Thoát sau DDL |
| `python src/1_batch_train.py` | [`src/1_batch_train.py`](../src/1_batch_train.py) | Train ALS, lưu `PipelineModel`, RMSE | Thoát sau `spark.stop()` |
| `python src/2_kafka_producer.py` | [`src/2_kafka_producer.py`](../src/2_kafka_producer.py) | Đẩy JSON lên Kafka | Thoát sau gửi xong + `producer.close()` |
| `python src/3_streaming_app.py` | [`src/3_streaming_app.py`](../src/3_streaming_app.py) | Streaming Kafka → gợi ý → Cassandra | **Block** tới `Ctrl+C` hoặc lỗi |
| `python src/4_demo_query.py` | [`src/4_demo_query.py`](../src/4_demo_query.py) | Đọc Cassandra, in bảng | Thoát sau in |

**Cách đọc các sơ đồ Mermaid dưới đây:** mỗi mục có **chuỗi đánh số** (1→2→…) khớp luồng trong sơ đồ `flowchart`; ID node chỉ dùng chữ/ký tự an toàn cho Mermaid (không khoảng trắng trong ID).

---

## 2. `scripts/init_cassandra_schema.py`

**Thứ tự gọi:**

1. `main()`
2. `config.cassandra_cluster_factory()` → `Cluster(...)` + `cluster.connect()`
3. `session.execute(CREATE_KEYSPACE_CQL % keyspace)`
4. `session.set_keyspace(...)`
5. `session.execute(CREATE_TABLE_CQL % ...)`
6. `cluster.shutdown()` trong `finally`

```mermaid
flowchart TD
  entry[main]
  factory[cassandra_cluster_factory]
  connect[cluster_connect]
  ks[execute_create_keyspace]
  useks[set_keyspace]
  tbl[execute_create_table]
  shut[cluster_shutdown]

  entry --> factory
  factory --> connect
  connect --> ks
  ks --> useks
  useks --> tbl
  tbl --> shut
```

---

## 3. `src/1_batch_train.py`

**Thứ tự gọi:**

1. `main()` → `train_and_save()` (hoặc xử lý lỗi / `sys.exit`)
2. `create_spark_session()` → bên trong gọi `config.prepare_local_spark_environment(_ROOT)` rồi `SparkSession.builder...getOrCreate()`
3. `load_ratings_csv(spark, config.DATA_CSV_PATH)` — đọc CSV, `dropna` cột bắt buộc
4. `df.randomSplit(...)` → `train_df`, `test_df`
5. `build_als_pipeline()` → `Pipeline(stages=[user_indexer, item_indexer, als])` (**chưa** fit)
6. `pipeline.fit(train_df)` → `pipeline_model`
7. `pipeline_model.transform(test_df)` → `predictions`
8. `compute_rmse(predictions)` → `RegressionEvaluator` RMSE
9. `pipeline_model.write().overwrite().save(str(config.MODEL_DIR))`
10. Ghi `models/als_pipeline_meta.json` (cạnh thư mục `als_pipeline/`, đường dẫn: `config.MODEL_DIR.parent / "als_pipeline_meta.json"`)
11. `finally`: `spark.stop()`

```mermaid
flowchart TD
  m[main]
  t[train_and_save]
  css[create_spark_session]
  prep[prepare_local_spark_environment]
  load[load_ratings_csv]
  split[randomSplit]
  build[build_als_pipeline]
  fit[pipeline_fit]
  xf[pipeline_model_transform]
  rmse[compute_rmse]
  save[pipeline_model_save]
  meta[write_als_pipeline_meta_json]
  stop[spark_stop]

  m --> t
  t --> css
  css --> prep
  prep --> load
  load --> split
  split --> build
  build --> fit
  fit --> xf
  xf --> rmse
  rmse --> save
  save --> meta
  meta --> stop
```

---

## 4. `src/2_kafka_producer.py`

**Thứ tự gọi:**

1. `main()` — `argparse` (`--max-rows`, `--sleep`)
2. `produce_ratings(csv_path, topic, bootstrap_servers, ...)`
3. `pd.read_csv(csv_path, nrows=max_rows)`
4. Kiểm tra cột bắt buộc `user_id`, `parent_asin`, `rating`
5. `create_producer(bootstrap_servers)` → `KafkaProducer` + `value_serializer` = JSON UTF-8 bytes
6. Vòng `for _, row in df.iterrows()`:
   - `row_to_payload(row)` → dict `user_id`, `parent_asin`, `rating`, `timestamp`
   - `producer.send(topic, value=payload)` → `future.get(timeout=30)`
   - `time.sleep(sleep_seconds)`
7. `producer.flush()` → log `Finished sending ...`
8. `finally`: `producer.close()`

```mermaid
flowchart TD
  m[main]
  pr[produce_ratings]
  read[pd_read_csv]
  cp[create_producer]
  loop[for_each_row]
  payload[row_to_payload]
  send[producer_send_get]
  flush[producer_flush]
  close[producer_close]

  m --> pr
  pr --> read
  read --> cp
  cp --> loop
  loop --> payload
  payload --> send
  send --> loop
  loop --> flush
  flush --> close
```

---

## 5. `src/3_streaming_app.py`

### 5.1. Khởi động tiến trình (một lần)

**Thứ tự gọi:**

1. `main()` → `run_until_terminated()` (hoặc `sys.exit` khi `FileNotFoundError` / `RuntimeError`)
2. `create_spark_session()`:
   - `config.prepare_local_spark_environment(_ROOT)`
   - Tạo thư mục `SPARK_HADOOP_TMP_DIR`, parent của `CHECKPOINT_DIR`
   - `SparkSession.builder` + `spark.jars.packages` = `config.SPARK_PACKAGES`
   - `spark.cassandra.connection.host`, `spark.driver.extraJavaOptions` (Hadoop home / tmp)
3. `load_pipeline_model(config.MODEL_DIR)` — bắt buộc có thư mục `metadata/`
4. `item_indexer = pipeline_model.stages[1]`; `labels = list(item_indexer.labels)`
5. `handler = build_foreach_batch_handler(pipeline_model, labels)` — closure giữ `user_indexer = stages[0]`, `als_model = stages[2]`
6. `query = build_streaming_query(spark, handler)` — `readStream` Kafka → `from_json` → `writeStream.foreachBatch(...).start()`
7. Log “Structured Streaming đã start …”
8. `query.awaitTermination()` — **block vô hạn** cho tới dừng query
9. `finally`: `spark.stop()`

```mermaid
flowchart TD
  m[main]
  r[run_until_terminated]
  cs[create_spark_session]
  load[load_pipeline_model]
  lbl[read_item_labels_stages1]
  bh[build_foreach_batch_handler]
  bq[build_streaming_query]
  await[query_awaitTermination]
  ss[spark_stop]

  m --> r
  r --> cs
  cs --> load
  load --> lbl
  lbl --> bh
  bh --> bq
  bq --> await
  await --> ss
```

### 5.2. Mỗi micro-batch (`foreach_batch`)

Spark gọi closure do `build_foreach_batch_handler` trả về với `(batch_df, batch_id)`.

**Thứ tự gọi:**

1. Nếu `batch_df.isEmpty()` → return
2. `users = batch_df.select("user_id").distinct().filter(isNotNull)`
3. Nếu `users.isEmpty()` → return
4. `indexed = user_indexer.transform(users)` — cột `user_index`
5. `user_vectors = indexed.select("user_index").dropDuplicates()`; empty → return
6. `recs = als_model.recommendForUserSubset(user_vectors, 5)`
7. `recs_with_uid = recs.join(indexed.select("user_index", "user_id"), "user_index", "inner")`
8. Vòng `for row in recs_with_uid.collect()` (đưa dữ liệu về driver):
   - Với mỗi phần tử trong `row["recommendations"]`: `_item_row_to_index` → chỉ số → `item_labels[idx]` → chuỗi ASIN
   - Gom `rows: list[tuple[user_id, list[asin]]]`
9. Nếu `rows` rỗng → return / warning
10. `_append_recommendations_to_cassandra(spark, rows)` → `createDataFrame` → `write.format("org.apache.spark.sql.cassandra").mode("append").save()`
11. Log `Batch … wrote N user recommendation rows to Cassandra`

```mermaid
flowchart TD
  fb[foreach_batch]
  empty1{batch_empty}
  users[distinct_user_id]
  empty2{users_empty}
  idx[user_indexer_transform]
  uv[user_vectors_dedup]
  empty3{uv_empty}
  rec[recommendForUserSubset_5]
  join[join_user_id]
  coll[collect_loop]
  mapmap[item_index_to_asin_via_labels]
  apd[_append_recommendations_to_cassandra]
  write[spark_write_cassandra_append]

  fb --> empty1
  empty1 -->|no| users
  empty1 -->|yes| endNode[return]
  users --> empty2
  empty2 -->|no| idx
  empty2 -->|yes| endNode
  idx --> uv
  uv --> empty3
  empty3 -->|no| rec
  empty3 -->|yes| endNode
  rec --> join
  join --> coll
  coll --> mapmap
  mapmap --> apd
  apd --> write
```

**Ghi chú:** `build_streaming_query` cấu hình `readStream` với `startingOffsets`, `failOnDataLoss`, `checkpointLocation`, `trigger(processingTime=config.STREAM_TRIGGER_SECONDS)` — xem trực tiếp [`3_streaming_app.py`](../src/3_streaming_app.py) hàm `build_streaming_query`.

---

## 6. `src/4_demo_query.py`

**Thứ tự gọi:**

1. `main()`
2. `prompt_user_id()` — interactive `input` hoặc dòng đầu stdin nếu pipe
3. `fetch_recommendations(user_id)`:
   - `config.cassandra_cluster_factory()`
   - `session = cluster.connect(config.CASSANDRA_KEYSPACE)`
   - `SELECT recommended_items ... WHERE user_id = %s`
   - `cluster.shutdown()` trong `finally`
4. `terminal_width()` — giới hạn độ rộng bảng
5. `render_ascii_table(headers, body)` → in ra stdout

```mermaid
flowchart TD
  m[main]
  p[prompt_user_id]
  f[fetch_recommendations]
  fac[cassandra_cluster_factory]
  sel[CQL_SELECT]
  tw[terminal_width]
  r[render_ascii_table]
  print[print_output]

  m --> p
  p --> f
  f --> fac
  fac --> sel
  sel --> tw
  tw --> r
  r --> print
```

---

## 7. `src/config.py` — ai dùng gì

| Thành phần | Được gọi / đọc bởi |
|------------|---------------------|
| `prepare_local_spark_environment(project_root)` | [`1_batch_train.create_spark_session`](../src/1_batch_train.py), [`3_streaming_app.create_spark_session`](../src/3_streaming_app.py) |
| `cassandra_cluster_factory()` | [`init_cassandra_schema.main`](../scripts/init_cassandra_schema.py), [`4_demo_query.fetch_recommendations`](../src/4_demo_query.py) |
| Hằng số đường dẫn (`DATA_CSV_PATH`, `MODEL_DIR`, `CHECKPOINT_DIR`, …) | Các script `src/` + init schema (keyspace/table names) |
| Hằng số Kafka / streaming (`KAFKA_*`, `STREAM_TRIGGER_SECONDS`, `SPARK_PACKAGES`) | `2_kafka_producer`, `3_streaming_app` |

Module **không** có `main`; chỉ định nghĩa và factory dùng chung.

---

## 8. Trình tự runtime khi demo

**Trên máy dev (đúng với README §8 và quy trình E1–E9):**

1. **Một lần / mỗi phiên:** Docker Compose chạy Zookeeper, Kafka, Cassandra.
2. **Một lần (hoặc khi schema chưa có):** `init_cassandra_schema.py` — thoát ngay.
3. **Một lần sau khi có CSV:** `1_batch_train.py` — thoát sau train; artifact dưới `models/als_pipeline/`.
4. **Terminal A (giữ chạy):** `3_streaming_app.py` — sau bước 8 §5.1, tiến trình **nằm chờ** ở `awaitTermination`; Spark định kỳ kích hoạt micro-batch theo trigger.
5. **Terminal B:** `2_kafka_producer.py` — chạy xong thì thoát; tin nằm trên topic để A tiêu thụ trong các batch kế tiếp.
6. **Đợi** ít nhất vài chu kỳ `STREAM_TRIGGER_SECONDS` (mặc định 5 giây).
7. **Terminal C:** `4_demo_query.py` — thoát sau khi in hoặc báo không có dữ liệu.
8. **Dừng A:** `Ctrl+C` → query dừng → `finally` gọi `spark.stop()`.

```mermaid
flowchart LR
  subgraph prep [Chuan_bi]
    D[Docker]
    I[init_schema]
    T[batch_train]
  end
  subgraph run [Demo_song_song]
    A["Terminal_A streaming"]
    B["Terminal_B producer"]
  end
  subgraph after [Sau_trigger]
    C["Terminal_C demo_query"]
  end

  D --> I
  I --> T
  T --> A
  A --> B
  B --> C
```

Chi tiết **hàm nào chạy trong từng bước** nằm ở các mục §2–§6 trên.

---

*Tài liệu này phản ánh cấu trúc hàm trong repository tại thời điểm viết. Khi refactor tên hàm hoặi tách module, cập nhật song song file này.*
