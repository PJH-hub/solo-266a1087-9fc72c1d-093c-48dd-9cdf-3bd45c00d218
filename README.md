# Click Lake Erasure API

面向广告数据分析的点击数据湖服务：按日追加上传点击 CSV、本地 Parquet 存储、按日下载，
并支持 GDPR 风格的用户数据清除（erasure）——受理后立即拦截该用户的新数据，后台重写
受影响文件，完成后永久拦截。

技术栈：**FastAPI + PyArrow + SQLite**（SQLite 作为状态库，Parquet 作为数据湖格式）。

## 快速开始

### Docker Compose（推荐）

```bash
docker compose up --build
```

服务监听 `http://localhost:8000`，交互式文档见 `http://localhost:8000/docs`。
数据与状态持久化在命名卷 `clicklake-data` 中。

### 本地开发

```bash
pip install -r requirements-dev.txt
export DATA_DIR=./data STATE_DIR=./state
uvicorn --factory app.main:create_app --reload
```

### 运行测试

```bash
python -m pytest tests/ -q
```

## API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/upload/{date}` | 上传当日点击 CSV（multipart 文件字段 `file`），返回接收/拦截/入库行数 |
| `GET` | `/dates` | 列出所有日期（文件数、行数、是否受限） |
| `GET` | `/dates/{date}/download?format=csv\|parquet` | 按日下载；日期受限时返回 `409` |
| `GET` | `/usage` | 所有日期的 Parquet 字节用量（可加 `?date=YYYY-MM-DD` 查询单日） |
| `GET` | `/usage/{date}` | 单日字节用量：配额、已用、预留、可用、文件数 |
| `POST` | `/erasure` | 提交清除请求 `{"user_id": "..."}`（幂等，重复提交返回同一任务） |
| `GET` | `/erasure/{task_id}` | 查询清除进度 |
| `GET` | `/erasure?user_id=...` | 列出清除任务 |
| `GET` | `/health` | 健康检查 |

### 上传 CSV 格式

表头必须包含 `user_id,page,timestamp`（额外列被忽略）。时间戳支持 ISO-8601
（建议带 `Z` 或时区偏移）与 Unix 秒，统一归一化为 UTC 存储。

```bash
curl -X POST -F "file=@clicks.csv" http://localhost:8000/upload/2026-11-01
# {"date":"2026-11-01","received":4,"invalid":0,"blocked":1,"stored":3,"file_id":"..."}
```

- `received`：CSV 数据行总数；`invalid`：格式非法被跳过的行数
- `blocked`：因清除请求被拦截（未写入）的行数；`stored`：实际入库行数

### 清除流程

```bash
curl -X POST -H "Content-Type: application/json" \
     -d '{"user_id":"alice"}' http://localhost:8000/erasure
# 201 Created（重复提交返回 200 与同一 task_id）

curl http://localhost:8000/erasure/<task_id>
# {"status":"processing","files_total":2,"files_done":1,"restricted_dates":["2026-11-01"],...}
```

任务状态机：`pending → processing → completed`，失败时为 `failed`（自动重试，重启后继续）。

## 清除语义（保证）

- **立即拦截**：请求受理的同一事务内，该用户即进入拦截集合；之后提交的上传直接丢弃其记录。
- **在途上传不写回**：上传的"过滤 → 写 Parquet → 提交状态"与"受理清除"在同一把提交锁下
  完成，两种操作的临界区不会交错，因此在途上传不可能把被清除用户的数据写回。
- **下载限制**：含该用户的日期在任务完成前暂停新下载（旧链接同样 `409`）；已开始的下载
  在日期锁保护下读取完数据后再响应，可正常结束；其他日期的导入与下载不受影响。
- **完成标准**：后台逐个重写受影响文件（tmp + fsync + 原子 rename），删除含目标数据的旧
  文件后才标记完成；其他用户记录完整保留。
- **交错安全**：单一后台 worker 顺序处理任务；文件被重写时，其他任务的待处理记录在
  同一事务内被重定向到新文件，多个清除与导入交错不会漏删、复活或丢失他人记录。
  完成前还有一次全量校验扫描作为兜底。
- **失败与重启**：写盘失败时任务进入 `failed` 并自动重试，期间拦截与日期限制保持有效；
  进程重启后恢复所有未完成任务，并清理临时文件、孤儿文件与未完成的删除。
- **幂等与永久拦截**：每个用户终生对应同一任务（`user_id` 唯一约束），重复提交返回同一
  任务；任务行永不删除，因此完成后该用户被永久拦截。

## 数据布局

```
data/
  date=2026-11-01/
    part-<file_id>.parquet      # 每次上传追加一个 part 文件
state/
  erasure.db                    # SQLite：文件清单（含字节数）、任务、限制日期、用户-日期索引
```

数据目录中的 part 文件大小记录在 `files.size_bytes`，即当日配额和用量统计的依据。

Parquet schema：`user_id: string, page: string, ts: timestamp[us, tz=UTC]`。

## 日分区字节配额

配置 `DAILY_BYTE_LIMIT` 后，每个 `date=YYYY-MM-DD` 分区最多存放该字节数的 Parquet 文件；
不配置（或设为空/`0`）时上传与按日下载行为与之前完全一致，不做任何限制。

- **按新文件实际大小判断**：上传先把 CSV 转成 Parquet 并序列化，用即将写入文件的真实
  字节数与当日剩余额度比较，而不是 CSV 大小或行数。
- **超限整批拒绝**：返回 `413`，JSON 形如
  `{"error":"daily_quota_exceeded","date":...,"limit_bytes":...,"used_bytes":...,"requested_bytes":...}`；
  该批次既不会留下 part 文件，也不会产生文件登记或行数记录。
- **并发不共享额度**：额度检查以 SQLite `BEGIN IMMEDIATE` 事务内的"预留（reservation）"
  完成，预留与上传登记在同一事务里切换，因此同日并发上传无法重复使用同一份剩余额度。
- **清除重写不受限**：erasure 的重写只可能变小，且必须先写新文件才能删除旧文件；因此重写
  永不因配额被拒，否则被清除的数据会永久留在磁盘上。
- **退役文件仍计入用量**：重写后旧文件先标记 `obsolete`，其字节数继续占用当日额度，只有
  真正 `unlink` 成功后才标记 `deleted` 并释放额度。删除失败会让任务进入 `failed` 重试，
  而不是悄悄释放。
- **失败与重启**：写盘失败或登记失败会删除已写入的文件并释放预留，磁盘与状态库保持
  "没有发生过这次上传"；启动时清理临时文件、清理崩溃遗留的预留、补完未完成的删除，并以
  磁盘实际大小校正登记的文件大小，使用量始终等于"已登记且实际存在"的文件之和。

```bash
curl http://localhost:8000/usage/2026-11-01
# {"date":"2026-11-01","limit_bytes":10000000,"used_bytes":3145728,
#  "active_bytes":3145728,"retired_bytes":0,"active_files":2,"retired_files":0,
#  "file_count":2,"reserved_bytes":0,"available_bytes":6854272}
```

Docker Compose 中通过 `${DAILY_BYTE_LIMIT}` 传入（例如
`DAILY_BYTE_LIMIT=10MB docker compose up --build`）。

## 配置（环境变量）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `DATA_DIR` | `./data` | Parquet 数据目录 |
| `STATE_DIR` | `./state` | SQLite 状态目录 |
| `DAILY_BYTE_LIMIT` | 未设置（不限） | 单日 Parquet 字节上限；支持纯字节数或 `10MB`、`1GiB` 等单位 |
| `ERASURE_RETRY_DELAY` | `5` | 失败任务重试间隔（秒） |
| `ERASURE_WORKER_POLL` | `0.2` | 后台 worker 轮询间隔（秒） |

`DAILY_BYTE_LIMIT` 之外的常见写法（如 `DAILY_LIMIT_BYTES`、`PER_DAY_BYTE_LIMIT`、
`PARTITION_MAX_BYTES` 等）也会被识别，便于沿用既有部署命名。
