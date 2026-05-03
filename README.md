# Hệ thống gợi ý Amazon — Musical Instruments (Big Data)

Đồ án môn **Big Data**: pipeline **Kafka → Apache Spark (batch + Structured Streaming) → Apache Cassandra**, với mô hình **ALS (Alternating Least Squares)** trong **PySpark MLlib**, Pipeline **`StringIndexer` (user) → `StringIndexer` (item) → `ALS`**.

- **Mục đích:** huấn luyện ALS trên file ratings (`data/Musical_Instruments.csv`), lưu **`PipelineModel`**; giả lập luồng thời gian bằng producer Kafka; Spark Structured Streaming đọc topic, trong **`foreachBatch`** gọi **`ALSModel.recommendForUserSubset`** để lấy **Top-5** `parent_asin`, ghi **Cassandra**; demo truy vấn theo `user_id`.
- **Tài liệu đi kèm:** sơ đồ hàm và thứ tự thực thi — [`docs/so-do-ham-va-thuc-thi.md`](docs/so-do-ham-va-thuc-thi.md); onboarding (quy trình nghiệp vụ, học có lộ trình) — [`docs/kien-thuc-va-quy-trinh-nghiep-vu.md`](docs/kien-thuc-va-quy-trinh-nghiep-vu.md); báo cáo chi tiết — [`docs/bao-cao-do-an.md`](docs/bao-cao-do-an.md). Đặc tả ban đầu: [`instructions.md`](instructions.md).

**Mục lục:** [1. Kiến trúc](#1-kiến-trúc-tổng-quan) · [2. Yêu cầu hệ thống](#2-yêu-cầu-hệ-thống) · [3. Chuẩn bị project](#3-chuẩn-bị-mã-nguồn-và-dữ-liệu) · [4. Python venv](#4-python-virtual-environment) · [5. Windows / WSL](#5-windows-native-và-wsl2-spark--checkpoint--pipelinemodelsave) · [6. Docker](#6-hạ-tầng-docker-kafka--cassandra--zookeeper) · [7. Schema Cassandra](#7-khởi-tạo-schema-cassandra) · [8. Hướng dẫn demo chi tiết](#8-hướng-dẫn-chạy-demo-chi-tiết-cho-người-mới) · [9. Biến môi trường và config.py](#9-biến-môi-trường-và-configpy) · [10. Cấu trúc thư mục](#10-cấu-trúc-thư-mục-chính) · [11. Xử lý sự cố](#11-xử-lý-sự-cố-thường-gặp) · [12. Lệnh tóm tắt](#12-tham-chiếu-nhanh-lệnh-demo) · [13. Tài liệu liên quan](#13-tài-liệu-liên-quan)

---

## 1. Kiến trúc tổng quan

```text
data/Musical_Instruments.csv
        │
        ▼ (offline — chạy một lần trước khi streaming)
┌───────────────────────┐
│  1_batch_train.py     │  Spark MLlib: CSV → Pipeline → RMSE → models/als_pipeline/
└───────────────────────┘

┌───────────────────────┐     Kafka topic          ┌────────────────────────┐
│ 2_kafka_producer.py   │ ──► "amazon_ratings" ──►│ 3_streaming_app.py     │
│ (đẩy JSON từ CSV)     │     (JSON)              │ Spark Structured       │
└───────────────────────┘                         │ Streaming + ALS +      │
                                                  │ foreachBatch →         │
                                                  │ Cassandra              │
                                                  └──────────┬─────────────┘
                                                             │
                                                             ▼
                                                  Keyspace: amazon_rs
                                                  Bảng: recommendations

┌───────────────────────┐
│ 4_demo_query.py       │  Đọc Cassandra (cassandra-driver), in Top-5 gợi ý
└───────────────────────┘
```

- **`1_batch_train.py`:** đọc CSV, **StringIndexer** cho `user_id` và `parent_asin`, **ALS**, đánh giá **RMSE**, lưu **`PipelineModel`** vào `models/als_pipeline/` (có thư mục con **`metadata/`** khi lưu thành công).
- **`3_streaming_app.py`:** **Structured Streaming** đọc Kafka, parse JSON; trong **`foreachBatch`** dùng **`ALSModel.recommendForUserSubset`** để lấy Top-5 `parent_asin`, ghi Cassandra qua **spark-cassandra-connector**. Checkpoint: `checkpoints/streaming/`.
- **`2_kafka_producer.py`:** Pandas đọc CSV, gửi từng bản ghi JSON lên topic (mặc định tối đa 1000 dòng; có tham số CLI).
- **`4_demo_query.py`:** nhập `user_id`, đọc bảng `recommendations`, in bảng ASCII.

Toàn bộ hằng số kết nối và đường dẫn nằm trong **`src/config.py`** (Kafka, Cassandra, model, checkpoint, gói Spark Ivy, factory Cassandra driver).

**Lưu ý thiết kế streaming:** `3_streaming_app.py` **không** chỉ `transform` Pipeline trên từng dòng rating để lấy `prediction`. Luồng chạy lấy **user distinct** trong micro-batch, gọi **`recommendForUserSubset`** rồi map chỉ số item → **`parent_asin`** nhờ **`StringIndexer.labels`** của stage item (xem `build_foreach_batch_handler` trong mã nguồn).

---

## 2. Yêu cầu hệ thống

| Thành phần | Phiên bản / ghi chú |
|------------|---------------------|
| **Python** | **3.10+** (project đã kiểm tra với 3.10; `requirements.txt` dùng **PySpark 3.5.1**) |
| **Java** | **JDK 8, 11 hoặc 17** — PySpark cần JVM. Ví dụ Ubuntu/WSL: `sudo apt update && sudo apt install -y openjdk-17-jdk` rồi `java -version` |
| **Docker** | **Docker Engine** + plugin **Compose v2** (`docker compose`). Trên Windows thường dùng **Docker Desktop** và bật **WSL integration** nếu chạy trong WSL |
| **RAM** | Khuyến nghị **≥ 8 GB** (Spark + Docker) |
| **Mạng** | Lần đầu chạy **streaming**, Spark Ivy tải JAR Kafka + Cassandra connector — cần **internet** |

**Ubuntu / WSL (gói hữu ích):**

```bash
sudo apt update
sudo apt install -y openjdk-17-jdk python3-venv python3-pip
```

- **`python3-venv`:** để `python3 -m venv .venv` có `ensurepip` (tránh lỗi thiếu pip khi tạo venv).

**Windows (native):** Spark khi ghi **checkpoint** và **`PipelineModel.save`** cần **winutils** — xem [mục 5.1](#51-native-windows--winutils). Nếu winutils gây lỗi DLL, nên dùng **WSL2** ([mục 5.2](#52-wsl2--khuyến-nghị-không-cần-winutils)).

---

## 3. Chuẩn bị mã nguồn và dữ liệu

1. Đặt toàn bộ project trong một thư mục, ví dụ `~/projects/Amazon_Musical_Instruments` (trên WSL nên dùng **ext4** dưới `$HOME`, tránh chỉ làm việc trên `/mnt/c/...` nếu train/streaming chậm hoặc lỗi lock).
2. Trong thư mục đó phải có: `requirements.txt`, `docker-compose.yml`, thư mục `src/`, `scripts/`, v.v.
3. Đặt file **`data/Musical_Instruments.csv`** với **dòng đầu là header**:

   ```text
   user_id,parent_asin,rating,timestamp
   ```

   Cột `timestamp` là số nguyên (**Long** trong Spark), thường là epoch **milliseconds** (tùy dataset).

---

## 4. Python virtual environment

Mọi lệnh `python ...` trong README giả định bạn đang ở **thư mục gốc project** (cùng cấp với `requirements.txt`) và **venv đã kích hoạt**.

### 4.1 Linux / macOS / WSL (bash)

```bash
cd /đường/dẫn/tới/Amazon_Musical_Instruments

python3 -m venv .venv
source .venv/bin/activate

python -m pip install -U pip
pip install -r requirements.txt
```

**Quan trọng:** Nếu bạn copy project từ **Windows** sang **WSL**, **không** dùng chung thư mục `.venv` tạo trên Windows (bên trong sẽ có `Scripts/`, `python.exe`). Hãy **xóa `.venv` cũ** trên WSL và chạy lại bốn lệnh trên.

### 4.2 Windows (PowerShell)

```powershell
cd C:\đường\dẫn\tới\Amazon_Musical_Instruments

python -m venv .venv
.\.venv\Scripts\Activate.ps1

python -m pip install -U pip
pip install -r requirements.txt
```

### 4.3 Gói chính trong `requirements.txt`

- **`pyspark==3.5.1`** — batch + streaming  
- **`kafka-python`** — producer  
- **`cassandra-driver`** — init schema + demo query  
- **`pandas`** — đọc CSV trong producer  

---

## 5. Windows native và WSL2 (Spark — checkpoint + `PipelineModel.save`)

Spark trên **Windows native** dùng Hadoop FileSystem → thường cần **`winutils.exe`**. Trên **Linux / WSL2** dùng quyền POSIX — **không cần winutils**; code vẫn tạo thư mục **`.hadoop_home`** (trống trên Linux) để JVM có `hadoop.home.dir` hợp lệ khi chạy streaming (xem `prepare_local_spark_environment` trong `src/config.py`).

### 5.1 Native Windows — `winutils`

1. Cài **JDK** 8 / 11 / 17; kiểm tra `java -version`.
2. **`HADOOP_HOME`:** trên Windows, `prepare_local_spark_environment` dùng **`.hadoop_home`** và tải **`winutils.exe`** vào **`.hadoop_home/bin/`** nếu chưa có.
3. Nên đặt Python Spark trùng với venv: **`PYSPARK_PYTHON`** / **`PYSPARK_DRIVER_PYTHON`** được gán mặc định bằng `sys.executable` khi chạy script (tránh Python Microsoft Store không mong muốn).
4. Trước khi train: **`python scripts/verify_winutils.py`** — cần báo **OK**.

**Nếu `verify_winutils` báo lỗi DLL (ví dụ mã 3221225781 / 0xC0000135):**

- Thử copy **cả thư mục `bin`** từ bản [Apache Hadoop](https://hadoop.apache.org/releases.html) for Windows (kèm `winutils.exe` + `.dll`) vào **`.hadoop_home/bin/`**.
- Hoặc dùng công cụ [Dependencies](https://github.com/lucasg/Dependencies) để xem DLL nào **NOT FOUND**.
- **Khuyến nghị thực tế:** chuyển sang **WSL2** ([mục 5.2](#52-wsl2--khuyến-nghị-không-cần-winutils)).

### 5.2 WSL2 — khuyến nghị (không cần `winutils`)

1. Cài **WSL2** + Ubuntu (ví dụ `wsl --install`).
2. **Docker:** cho phép distro WSL dùng Docker (`docker compose` chạy được **trong** terminal WSL).
3. **JDK trong WSL:** như mục 2.

**Thực hành tốt**

| Thực hành | Lý do |
|-----------|--------|
| Project dưới **`~/...`** (ext4) | Tránh `/mnt/d/...` (NTFS) chậm và nhiều file nhỏ của Spark/Ivy |
| **Venv tạo trong WSL**, không copy từ Windows | Binary và `pyvenv.cfg` không tương thích |
| `docker compose up -d` **trong WSL** tại thư mục project | Kafka/Cassandra bind `localhost:9092`, `localhost:9042` — client Python trong WSL kết nối đúng |

**`scripts/verify_winutils.py`:** chỉ cần trên **Windows native**; trong WSL có thể bỏ qua (script sẽ in “skipped” nếu không phải Windows).

---

## 6. Hạ tầng Docker (Kafka + Cassandra + Zookeeper)

### 6.1 Khởi động

Từ **thư mục gốc project**:

```bash
docker compose up -d
docker compose ps
```

### 6.2 Cổng và vai trò

| Dịch vụ | Cổng host | Mục đích |
|---------|-----------|----------|
| Zookeeper | **2181** | Kafka phụ thuộc |
| Kafka | **9092** | Producer + Spark consumer (`localhost:9092`) |
| Cassandra | **9042** | CQL / `cassandra-driver` |

### 6.3 Đợi “healthy”

- Lần đầu, **Cassandra** có thể mất **~1 phút** sau `up -d` mới **healthy**.
- Kiểm tra: `docker compose ps` — cột **STATUS** nên có `healthy` cho cả ba dịch vụ (hoặc ít nhất Kafka + Cassandra khi bạn chạy bước Python).

### 6.4 Kafka lỗi / ZooKeeper `NodeExists`

Thử reset stack:

```bash
docker compose down
docker compose up -d
```

### 6.5 Image Docker và listener Kafka (tham khảo)

| Dịch vụ | Image (theo `docker-compose.yml`) | Ghi chú |
|---------|-------------------------------------|---------|
| Zookeeper | `confluentinc/cp-zookeeper:7.5.0` | Container `amazon-zookeeper` |
| Kafka | `confluentinc/cp-kafka:7.5.0` | Container `amazon-kafka` |
| Cassandra | `cassandra:4.1` | Container `amazon-cassandra` |

Ứng dụng chạy **trên máy host** (Python/PySpark, không trong container) kết nối Kafka qua **`localhost:9092`**. Trong Compose, **`KAFKA_ADVERTISED_LISTENERS`** có listener **`PLAINTEXT_HOST://localhost:9092`** cho client host và **`PLAINTEXT://kafka:29092`** cho giao tiếp nội bộ giữa container — đừng đổi một phía mà quên consumer/producer.

---

## 7. Khởi tạo schema Cassandra

**Điều kiện:** container **amazon-cassandra** đã **healthy**.

```bash
source .venv/bin/activate   # nếu chưa bật venv
python scripts/init_cassandra_schema.py
```

Script tạo **keyspace** `amazon_rs` và bảng **`recommendations`** (khóa chính `user_id` kiểu text, cột `recommended_items` là danh sách các mã sản phẩm dạng text). Chạy lại **an toàn** (DDL dạng `IF NOT EXISTS`).

**Tuỳ chọn:** áp dụng thủ công file `cassandra/init.cql` qua `docker exec -i amazon-cassandra cqlsh` nếu bạn quen cqlsh.

**Khi quay video hoặc chạy lại demo:** Nếu bảng đã có dữ liệu từ lần trước và bạn muốn chứng minh `SELECT * FROM recommendations` trả về **(0 rows)** đầu phiên, có thể:

- Trong `cqlsh` (sau `docker exec -it amazon-cassandra cqlsh`): `USE amazon_rs;` rồi `TRUNCATE recommendations;`
- Hoặc `docker compose down` rồi `docker compose up -d` — với [`docker-compose.yml`](docker-compose.yml) hiện tại Cassandra không gắn volume bền, container mới thường không còn dữ liệu cũ. Nếu sau này bạn thêm **named volume** cho Cassandra, khi cần xóa hẳn dữ liệu có thể dùng `docker compose down -v` (chỉ khi hiểu rõ hậu quả).

---

## 8. Hướng dẫn chạy demo chi tiết (cho người mới)

Phần này giải thích **từng bước** để bạn hiểu *đang làm gì* và *vì sao phải theo thứ tự đó*.

### 8.1 Tư duy tổng thể (đọc trước khi gõ lệnh)

| Bước | Script | Việc đang xảy ra |
|------|--------|------------------|
| 1 | Docker | Có Kafka (hàng đợi sự kiện) và Cassandra (kho kết quả). |
| 2 | `init_cassandra_schema.py` | Tạo “ngăn chứa” trong Cassandra để ghi **gợi ý**. |
| 3 | `1_batch_train.py` | Học **ALS** từ CSV, lưu **PipelineModel** — streaming **bắt buộc** cần file model này. |
| 4 | `3_streaming_app.py` | Luôn lắng nghe Kafka; mỗi vài giây xử lý một **micro-batch**, tính Top-5, **ghi Cassandra**. |
| 5 | `2_kafka_producer.py` | Đọc CSV và **đẩy** rating lên Kafka — giả lập luồng thời gian thực. |
| 6 | `4_demo_query.py` | Đọc Cassandra và **in** gợi ý cho một `user_id`. |

**Vì sao không đảo thứ tự?**

- **Không train** → không có `models/als_pipeline/metadata/` → **`3_streaming_app.py` thoát ngay** với lỗi thiếu model.
- **Không bật streaming** trước (hoặc trong lúc) producer gửi → có thể mất offset / phải đợi batch kế tiếp; thực hành tốt: **bật streaming trước**, rồi mới chạy producer (hoặc chạy producer ngay sau khi streaming đã “start” và đang chờ trigger).
- **Producer** có thể chạy một mình (chỉ đổ dữ liệu lên Kafka), nhưng **không có streaming** thì Cassandra **không** có gợi ý mới.

**Cần mấy terminal?**

- **Tối thiểu 2 cửa sổ:** một chạy **streaming** (để chạy liên tục), một chạy lần lượt **producer** rồi **demo query** (hoặc 3 cửa sổ: stream / producer / query — dễ nhìn log hơn).

Dưới đây là **quy trình khuyến nghị** (giả sử venv đã `activate` và bạn đang ở thư mục gốc project).

---

### Bước 8.2 — Kiểm tra nhanh trước khi train

```bash
java -version
python -c "import pyspark; print(pyspark.__version__)"
docker compose ps
```

- **Windows native (không dùng WSL):** thêm `python scripts/verify_winutils.py` và chỉ train khi báo OK.

---

### Bước 8.3 — Huấn luyện offline (bắt buộc)

```bash
python src/1_batch_train.py
```

**Bạn sẽ thấy:** log Spark (có thể nhiều dòng WARN — thường bình thường), cuối cùng dòng kiểu:

- `Test RMSE: ...`
- `Training finished. Test RMSE = ...`
- `Model directory: .../models/als_pipeline`

**Kiểm tra sau khi xong:**

```bash
ls models/als_pipeline/metadata
```

Phải tồn tại thư mục **`metadata/`**. Nếu lưu model thất bại trên Windows, xem [mục 5](#5-windows-native-và-wsl2-spark--checkpoint--pipelinemodelsave) hoặc chuyển WSL.

**Thời gian:** tùy máy và kích thước CSV; với dataset đồ án điển hình thường **vài chục giây đến vài phút**.

---

### Bước 8.4 — (Tuỳ chọn) Làm sạch checkpoint streaming

Nếu bạn đã từng chạy streaming với **logic/topic khác** và muốn bắt đầu lại “sạch” checkpoint:

```bash
rm -rf checkpoints/streaming
mkdir -p checkpoints/streaming
```

Lần đầu chạy demo có thể **bỏ qua** bước này.

---

### Bước 8.5 — Terminal 1: Structured Streaming (để chạy liên tục)

```bash
python src/3_streaming_app.py
```

**Lần đầu:** Spark có thể **tải JAR** (Kafka + Cassandra connector) — cần mạng, có thể mất vài phút.

**Dấu hiệu đã chạy ổn:** trong log có dòng kiểu **“Structured Streaming đã start”** (và sau khi có dữ liệu Kafka, có log **“Batch … wrote … user recommendation rows to Cassandra”**).

**Lưu ý:** terminal này sẽ **bị chiếm** cho đến khi bạn dừng (Ctrl+C). Đừng đóng cửa sổ nếu bạn còn muốn tiếp tục demo.

**Kafka topic:** Trước khi Spark đọc stream, ứng dụng **tự đảm bảo** topic `amazon_ratings` đã tồn tại (tránh lỗi `UnknownTopicOrPartitionException` khi chạy streaming **trước** producer). Broker phải đang chạy (`docker compose up`) và có thể kết nối tại `KAFKA_BOOTSTRAP_SERVERS` (mặc định `localhost:9092`).

---

### Bước 8.6 — Terminal 2: Đẩy dữ liệu lên Kafka

Mở **terminal thứ hai**, `cd` vào project và:

```bash
source .venv/bin/activate
python src/2_kafka_producer.py --max-rows 200 --sleep 0.15
```

**Tham số hữu ích**

| Tham số | Mặc định | Ý nghĩa |
|---------|----------|---------|
| `--max-rows` | 1000 | Chỉ đọc **N dòng đầu** CSV (demo nhanh thì giảm, ví dụ 200). |
| `--sleep` | 1.0 | Giây nghỉ **giữa hai message** (giả lập real-time; giảm xuống 0.1–0.2 để nhanh hơn). |

**Bạn sẽ thấy:** log `Sent user=... item=...` cho từng bản ghi. Kết thúc bằng `Finished sending ... messages`.

---

### Bước 8.7 — Đợi micro-batch (streaming)

Streaming dùng trigger **mỗi 5 giây** (cấu hình `STREAM_TRIGGER_SECONDS` trong `config.py`). Sau khi producer xong, hãy đợi **khoảng 10–30 giây** rồi mới query — để ít nhất một vài batch ghi Cassandra.

Trên **Terminal 1** bạn có thể xem log **“Batch … wrote … rows”** để biết đã ghi DB.

**Gợi ý lời thoại khi bảo vệ / quay video:** *“Luồng Structured Streaming dùng micro-batch cách nhau 5 giây; em đợi trên terminal Spark xuất hiện log báo đã ghi batch xuống Cassandra, rồi mới chạy `python src/4_demo_query.py` — nếu truy vấn quá sớm có thể chưa có hàng gợi ý cho `user_id`.”*

---

### Bước 8.8 — Terminal 3: Truy vấn demo

**Cách 1 — Gõ tay (tương tác):**

```bash
source .venv/bin/activate
python src/4_demo_query.py
```

Khi được hỏi `Enter User ID:`, dán một **`user_id`** có trong CSV (và tốt nhất là **đã xuất hiện** trong các dòng producer vừa gửi — thường là các user ở **đầu file** nếu bạn dùng `--max-rows` từ đầu CSV).

**Cách 2 — Pipe một dòng (không cần gõ):**

Lấy **user đầu tiên** từ CSV (bỏ header):

```bash
tail -n +2 data/Musical_Instruments.csv | head -1 | cut -d, -f1
```

Giả sử kết quả là `YOUR_USER_ID`:

```bash
# bash / WSL
printf '%s\n' 'YOUR_USER_ID' | python src/4_demo_query.py
```

```powershell
# Windows PowerShell
"YOUR_USER_ID" | python src/4_demo_query.py
```

**Kết quả mong đợi:** bảng ASCII **Top 5** `parent_asin`. Nếu báo không có dữ liệu: kiểm tra lại streaming đang chạy, producer đã gửi, và `user_id` có trong luồng / đủ điều kiện ALS (user hoàn toàn lạ so với train có thể không có vector).

---

### Bước 8.9 — Dừng streaming

Ở **Terminal 1** nhấn **Ctrl+C** để dừng `3_streaming_app.py` khi bạn không cần nữa.

---

## 9. Biến môi trường và config.py

### 9.1 Biến môi trường (override khi chạy)

Các biến sau được đọc trong **`src/config.py`** qua `os.environ`. Nếu không đặt, giá trị mặc định như bảng.

| Biến | Mặc định | Ý nghĩa |
|------|----------|---------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Broker Kafka (nhiều host:port, cách nhau dấu phẩy) |
| `CASSANDRA_HOSTS` | `127.0.0.1` | Danh sách host Cassandra, phân tách dấu phẩy |
| `CASSANDRA_PORT` | `9042` | Cổng CQL |
| `CASSANDRA_PROTOCOL_VERSION` | `5` | Native protocol Cassandra 4.x (`cassandra_cluster_factory()`) |
| `CASSANDRA_LOCAL_DC` | `datacenter1` | Datacenter cho `DCAwareRoundRobinPolicy` (khớp `cassandra:4.1`) |

Đổi cổng/map Docker → chỉnh biến cho khớp **trước** khi chạy script.

### 9.2 Hằng số chính trong mã (`config.py`, không qua env)

| Hằng số | Giá trị / kiểu | Ghi chú |
|---------|----------------|---------|
| `DATA_CSV_PATH` | `data/Musical_Instruments.csv` | Đường dẫn tuyệt đối resolve từ project root |
| `MODEL_DIR` | `models/als_pipeline` | `PipelineModel.save` / `load` |
| `KAFKA_TOPIC_RATINGS` | `amazon_ratings` | Topic producer + streaming |
| `CHECKPOINT_DIR` | `checkpoints/streaming` | Structured Streaming |
| `SPARK_HADOOP_TMP_DIR` | `.spark_tmp` | JVM tmp (streaming) |
| `SPARK_PACKAGES` | Kafka 0-10 + Cassandra connector **Scala 2.12**, Spark **3.5.1** | Ivy tải JAR lần đầu |
| `ALS_RANK` | `10` | Hạng ma trận tiềm ẩn |
| `ALS_MAX_ITER` | `10` | Số vòng lặp ALS |
| `ALS_REG_PARAM` | `0.1` | Điều chuẩn |
| `TEST_FRACTION` | `0.2` | Tỷ lệ tập test sau `randomSplit` |
| `RANDOM_SEED` | `42` | Chia tập & ALS |
| `STREAM_TRIGGER_SECONDS` | `"5 seconds"` | Trigger micro-batch streaming |
| `KAFKA_STARTING_OFFSETS` | `earliest` | Consumer đọc từ đầu topic (dev); đổi trong mã nếu cần `latest` |

**Spark streaming** cấu hình thêm `spark.cassandra.connection.host` từ `CASSANDRA_HOSTS` (trong `3_streaming_app.py`), không trùng bảng env phía trên nhưng cùng nguồn host.

---

## 10. Cấu trúc thư mục chính

```text
Amazon_Musical_Instruments/
├── data/
│   └── Musical_Instruments.csv    # Huấn luyện + producer (bạn cung cấp)
├── cassandra/
│   └── init.cql                   # DDL tham chiếu (tuỳ chọn; có thể pipe vào cqlsh)
├── docs/
│   └── bao-cao-do-an.md           # Báo cáo đồ án — hướng dẫn từng bước (Markdown)
├── scripts/
│   ├── init_cassandra_schema.py   # Tạo keyspace + bảng (config + cassandra_cluster_factory)
│   └── verify_winutils.py         # Windows native: kiểm tra winutils
├── src/
│   ├── config.py                  # Hằng số, prepare_local_spark_environment, cassandra_cluster_factory
│   ├── 1_batch_train.py
│   ├── 2_kafka_producer.py
│   ├── 3_streaming_app.py
│   └── 4_demo_query.py
├── models/
│   ├── als_pipeline/              # PipelineModel sau train (phải có metadata/)
│   └── als_pipeline_meta.json     # Meta RMSE / đếm label (tham khảo)
├── checkpoints/streaming/         # Checkpoint Spark Streaming (tự tạo)
├── .hadoop_home/                  # Linux/WSL: tối thiểu cho hadoop.home.dir; Windows: winutils
├── .spark_tmp/                    # Spark JVM tmp (streaming)
├── docker-compose.yml
├── requirements.txt
├── instructions.md                # Đặc tả / ngữ cảnh đồ án (tham khảo)
└── README.md
```

---

## 11. Xử lý sự cố thường gặp

| Hiện tượng | Hướng xử lý |
|------------|------------|
| `java` không tìm thấy / Spark không chạy | Cài JDK; `java -version` phải OK trước khi train/streaming. |
| `python3 -m venv` báo thiếu `ensurepip` | Ubuntu: `sudo apt install -y python3-venv`. |
| `PipelineModel.save` / checkpoint lỗi trên **Windows native** | Xem [mục 5.1](#51-native-windows--winutils) hoặc chuyển **WSL2**. |
| `Python worker failed to connect` | Đảm bảo mọi worker dùng cùng Python với driver — project đã `setdefault` `PYSPARK_PYTHON` / `PYSPARK_DRIVER_PYTHON` theo `sys.executable`. |
| Kafka không consume | `docker compose ps`, kiểm tra `KAFKA_BOOTSTRAP_SERVERS`, firewall. |
| Cassandra `Connection refused` | Đợi **healthy**; kiểm tra cổng **9042**. |
| Streaming không ghi Cassandra | Train phải thành công; streaming phải đang chạy; producer phải gửi **user có trong tập train** (ALS/StringIndexer). |
| `No recommendations stored for user_id` | Chọn `user_id` có trong batch producer (thường là các dòng đầu CSV) hoặc đợi thêm vài micro-batch. |
| `UnknownTopicOrPartitionException` / `STREAM_FAILED` khi chạy `3_streaming_app.py` | Topic `amazon_ratings` chưa tồn tại trên broker (thường do **chạy streaming trước producer**). Phiên bản mã hiện tại **tự tạo topic** trước khi Spark đọc — pull `3_streaming_app.py` mới hoặc tạo thủ công: `docker exec amazon-kafka kafka-topics --bootstrap-server localhost:9092 --create --topic amazon_ratings --partitions 1 --replication-factor 1 --if-not-exists`. Đảm bảo Kafka đã **healthy** (`docker compose ps`). |
| Hostname / `127.0.1.1` WARN từ Spark | Với `local[*]` thường không chặn demo; nếu cần: đặt `SPARK_LOCAL_IP` hoặc chỉnh `/etc/hosts`. |

---

## 12. Tham chiếu nhanh lệnh demo

```bash
# 0) Vào project + venv
cd ~/projects/Amazon_Musical_Instruments
source .venv/bin/activate

# 1) Hạ tầng
docker compose up -d
docker compose ps    # đợi healthy

# 2) Cassandra DDL
python scripts/init_cassandra_schema.py

# 3) Train (một lần sau khi đổi CSV hoặc chưa có model)
python src/1_batch_train.py
ls models/als_pipeline/metadata

# 4) Terminal A — streaming (giữ chạy)
python src/3_streaming_app.py

# 5) Terminal B — producer (sau khi streaming đã start)
python src/2_kafka_producer.py --max-rows 200 --sleep 0.15

# 6) Đợi ~15–30 giây, Terminal C — query
USER=$(tail -n +2 data/Musical_Instruments.csv | head -1 | cut -d, -f1)
printf '%s\n' "$USER" | python src/4_demo_query.py
```

**Windows native:** thêm `python scripts/verify_winutils.py` **trước** bước train.

---

## 13. Tài liệu liên quan

| Tệp | Nội dung |
|-----|----------|
| [`docs/so-do-ham-va-thuc-thi.md`](docs/so-do-ham-va-thuc-thi.md) | Sơ đồ hàm và thứ tự thực thi: entry point → helper, Mermaid, runtime demo |
| [`docs/kien-thuc-va-quy-trinh-nghiep-vu.md`](docs/kien-thuc-va-quy-trinh-nghiep-vu.md) | Onboarding: lộ trình học, quy trình nghiệp vụ E1–E9, hợp đồng JSON/Pipeline, tra cứu & tự kiểm |
| [`docs/bao-cao-do-an.md`](docs/bao-cao-do-an.md) | Báo cáo chi tiết: lý thuyết tối giản, thứ tự thao tác, phụ lục lệnh & thuật ngữ |
| [`instructions.md`](instructions.md) | Gợi ý đặc tả đồ án / ngữ cảnh ban đầu |
| [`cassandra/init.cql`](cassandra/init.cql) | DDL CQL tương đương `init_cassandra_schema.py` |

---

Tài liệu này khớp **PySpark 3.5.1** (`requirements.txt`), **`config.SPARK_PACKAGES`**, **`cassandra_cluster_factory()`**, và luồng trong **`3_streaming_app.py`** / **`4_demo_query.py`**. Khi đổi phiên bản thư viện hoặc mã nguồn, cập nhật README cho nhất quán.
