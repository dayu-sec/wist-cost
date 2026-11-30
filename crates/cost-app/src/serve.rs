//! 数据面写入端点：`POST /internal/cost`。
//!
//! 成本**走数据平面**（2026-11-29 定）：harvest 把账单按 `wist.cost.bill.v1` 分片发帧，
//! wparse 按 `schema` 路由到这里。报文形状与 atlas 的写口一致（同一个 `http_sink` 机制）：
//!
//! ```json
//! {"cust_id": "<客户号>", "content": {"body": "<分片 JSON 原文>"}}
//! ```
//!
//! - `cust_id` 是网关绑定的 `tenant_id`：**只用于排障与审计**，不进范围身份。
//!   范围身份始终是六元组（哪个账号的哪个月），与客户无关。
//! - `content.body` 是分片 JSON 的**原文**（字符串）：这样才能对字节做校验，
//!   而不是对一次重新序列化的结果做校验。
//!
//! 一批 = `chunk.total` 个分片。收齐且四条校验全过才整段替换入账；
//! 不齐就暂存等待（有过期时间），已发布的版本一字不动。

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use async_trait::async_trait;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use cost_core::error::CostError;
use cost_core::manifest::{MANIFEST_SCHEMA, Manifest, Shard};
use cost_core::objects::{ObjectBackend, ObjectStore, ShardKeyLayout};
use cost_core::{CostRange, PeriodSource};
use cost_store::{Ingestor, PgStore, StoreError};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

/// 分片正文的 `schema` 值（与 `contracts/dataplane-cost-v1/frame.schema.json` 一致）。
pub const CHUNK_SCHEMA: &str = "wist.cost.bill.v1";

/// 同时暂存的批次上限：防止错误对端把内存打爆（超出时返回 transient，让数据面重投）。
const MAX_PENDING_BATCHES: usize = 64;
/// 单批分片数上限。
const MAX_CHUNKS_PER_BATCH: usize = 4096;
/// 单请求记录数上限（与 atlas 同量级）。
const MAX_RECORDS_PER_REQUEST: usize = 64;
/// 客户号长度上限（防脏数据把索引撑爆；网关的 tenant_id 远小于这个）。
const MAX_CUST_ID_LEN: usize = 128;
/// 按批过期扫描的周期（不依赖流量）。
const SWEEP_EVERY: Duration = Duration::from_secs(60);

pub struct ServeOptions {
    pub bind: SocketAddr,
    /// 未收齐的批次保留多久；超时整批丢弃（不发布）。
    pub expire: Duration,
    /// 单个请求体上限。
    ///
    /// **必须大于契约里的分片上限（32 MB）**：分片 JSON 在 sink 里会被包成
    /// `{"content":{"body":"<分片原文>"}}`，里面的引号会被转义，HTTP 请求体会比
    /// 分片本身大（典型 +10~30%，全引号场景可到 2×）。所以默认取 64 MiB。
    pub body_limit: usize,
    /// 所有在收批次的字节总上限（连同批次数一起限制内存）。
    ///
    /// **必须大于生产端一个范围的字节上限**（`wist-harvest` 的 `[cost].max_range_bytes`，默认 128 MiB）：
    /// 一批要收齐才能入账，容不下就会一直 503。单批自身超限判**永久失败**（重投无意义）。
    pub max_pending_bytes: usize,
    /// 分片落盘目录：**收到即落盘**，进程重启后从这里恢复半批。
    /// 内存只是缓存，磁盘才是「已应答」的依据。
    pub spool_dir: PathBuf,
}

/// 一批在收分片的暂存。
struct Pending {
    total: usize,
    /// 这批是谁的。同一 batch 里不允许出现两个客户（串户）。
    tenant: String,
    range: CostRange,
    currency: String,
    period_source: PeriodSource,
    fetched_at: String,
    total_rows: u64,
    /// index → 该分片的规范 NDJSON 字节（用于算摘要与喂给校验）。
    chunks: BTreeMap<usize, Vec<u8>>,
    rows: BTreeMap<usize, u64>,
    /// 已占字节（= Σ chunks[*].len），用于总量封顶。
    bytes: usize,
    started: Instant,
}

struct AppState {
    store: Arc<PgStore>,
    pending: Mutex<HashMap<String, Pending>>,
    expire: Duration,
    max_pending_bytes: usize,
    spool: PathBuf,
}

// ── 报文形状 ────────────────────────────────────────────────────────────

#[derive(Deserialize)]
struct SinkPayload {
    cust_id: String,
    content: Value,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct ChunkMeta {
    index: usize,
    total: usize,
    rows: u64,
    bytes: u64,
    sha256: String,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct ChunkWire {
    schema: String,
    batch_id: String,
    range: CostRange,
    currency: String,
    period_source: PeriodSource,
    fetched_at: String,
    chunk: ChunkMeta,
    total_rows: u64,
    lines: Vec<Value>,
}

// ── 校验与组装（纯函数，可单测）────────────────────────────────────────────

/// 明细的规范字节：每行 `serde_json::to_string(Value)`（键有序、紧凑）+ `\n`。
///
/// 两端必须用**同一种**序列化：`Value` 的 map 是 BTreeMap（键排序），
/// 所以同一份数据在两侧产生逐字节相同的结果。不能用结构体的默认序列化
/// （字段顺序 = 定义顺序），否则摘要对不上。
pub fn canonical_lines(lines: &[Value]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    for line in lines {
        let text = serde_json::to_string(line).map_err(|err| format!("明细序列化失败: {err}"))?;
        out.extend_from_slice(text.as_bytes());
        out.push(b'\n');
    }
    Ok(out)
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// 从一条 sink 记录里取出分片。兼容两种形状：
/// 1. `{"body": "<分片 JSON 原文>"}`（atlas 同款，OML 输出）
/// 2. 直接是分片对象（联调/脚本投递）
fn chunk_from_record(record: &Value) -> Result<ChunkWire, String> {
    let body = match record.get("body") {
        Some(Value::String(text)) => {
            serde_json::from_str(text).map_err(|err| format!("content.body 不是 JSON: {err}"))?
        }
        Some(other) => other.clone(),
        None => record.clone(),
    };
    serde_json::from_value(body).map_err(|err| format!("分片不是 {CHUNK_SCHEMA} 的形状: {err}"))
}

/// 分片自身的校验（不依赖批次状态）。返回它的 NDJSON 字节。
fn validate_chunk(chunk: &ChunkWire) -> Result<Vec<u8>, String> {
    if chunk.schema != CHUNK_SCHEMA {
        return Err(format!(
            "schema 必须是 {CHUNK_SCHEMA}，实际 {}",
            chunk.schema
        ));
    }
    let meta = &chunk.chunk;
    if chunk.batch_id.trim().is_empty() {
        return Err("batch_id 不能为空".to_string());
    }
    if chunk.batch_id.len() > 200 {
        return Err(format!(
            "batch_id 超过 200 字符（{}）",
            chunk.batch_id.len()
        ));
    }
    if meta.index == 0 || meta.total == 0 {
        return Err("chunk.index / chunk.total 必须从 1 起".to_string());
    }
    if meta.index > meta.total {
        return Err(format!(
            "chunk.index={} 超过 chunk.total={}",
            meta.index, meta.total
        ));
    }
    if meta.total > MAX_CHUNKS_PER_BATCH {
        return Err(format!(
            "chunk.total={} 超过上限 {MAX_CHUNKS_PER_BATCH}",
            meta.total
        ));
    }
    if meta.rows != chunk.lines.len() as u64 {
        return Err(format!(
            "chunk.rows={} 与 lines 长度 {} 不一致",
            meta.rows,
            chunk.lines.len()
        ));
    }
    chunk
        .range
        .validate()
        .map_err(|err| format!("range 不合法: {err}"))?;
    let bytes = canonical_lines(&chunk.lines)?;
    let actual = sha256_hex(&bytes);
    if !actual.eq_ignore_ascii_case(&meta.sha256) {
        return Err(format!(
            "分片 sha256 不符：声明 {}，实算 {actual}",
            meta.sha256
        ));
    }
    if meta.bytes != bytes.len() as u64 {
        return Err(format!(
            "chunk.bytes={} 与实算 {} 不一致",
            meta.bytes,
            bytes.len()
        ));
    }
    Ok(bytes)
}

enum Step {
    Pending {
        batch_id: String,
        received: usize,
        total: usize,
    },
    Done {
        batch_id: String,
        outcome: Value,
        rows: u64,
    },
}

enum StepError {
    Permanent(String),
    Transient(String),
}

fn classify(err: StoreError) -> StepError {
    let transient = matches!(err, StoreError::Db(_));
    if transient {
        StepError::Transient(err.to_string())
    } else {
        StepError::Permanent(err.to_string())
    }
}

// ── spool：已应答的分片必须落盘 ─────────────────────────────────────────

fn batch_dir(spool: &Path, batch_id: &str) -> PathBuf {
    // batch_id 可能含 `:` 或 `/`，不能直接当路径；用摘要前 32 位，原值落在 batch.json。
    spool.join(&sha256_hex(batch_id.as_bytes())[..32])
}

/// 独占 spool：**单写入者是硬约束**，不是约定。
///
/// 两个实例共用一个 spool 会脑裂（各自只拿到一半分片、还互删目录），
/// 而且不会报错 —— 只会一直凑不齐到过期。所以用文件锁把它变成启动失败。
/// 返回的 `File` 必须活到进程结束（drop 即解锁）。
fn lock_spool(spool: &Path) -> anyhow::Result<std::fs::File> {
    let path = spool.join(".lock");
    let file = std::fs::OpenOptions::new()
        .create(true)
        // 不截断：先把锁拿到再改内容，否则后到的实例会在没拿到锁前
        // 就把前一个实例的 pid 抹掉。
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .with_context(|| format!("打开实例锁 {} 失败", path.display()))?;
    match file.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => {
            anyhow::bail!(
                "另一个 wist-cost 实例正持有 {}，拒绝启动（成本服务是单写入者；\
                 若确认无其它实例，删掉锁文件前先确认没有进程在跑）",
                path.display()
            );
        }
        Err(std::fs::TryLockError::Error(err)) => {
            return Err(err).with_context(|| format!("加实例锁失败：{}", path.display()));
        }
    }
    // 写 pid 方便现场排查；失败不影响加锁结果。
    let _ = file.set_len(0);
    let mut handle = &file;
    let _ = std::io::Write::write_all(&mut handle, format!("{}\n", std::process::id()).as_bytes());
    Ok(file)
}

async fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), String> {
    // 临时文件名带 pid + 序号：同一分片可能被并发重投，共用一个 `.tmp`
    // 会两个写手交错截断，rename 出去的就是坏文件。
    static TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tmp = path.with_extension(format!("{}.{seq}.tmp", std::process::id()));
    let mut file = tokio::fs::File::create(&tmp)
        .await
        .map_err(|err| format!("建 {}: {err}", tmp.display()))?;
    file.write_all(bytes)
        .await
        .map_err(|err| format!("写 {}: {err}", tmp.display()))?;
    file.sync_all()
        .await
        .map_err(|err| format!("同步 {}: {err}", tmp.display()))?;
    tokio::fs::rename(&tmp, path)
        .await
        .map_err(|err| format!("入位 {}: {err}", path.display()))?;
    // rename 的持久性靠**父目录** fsync：不刷目录，掉电后可能看不到新文件名。
    // 有的文件系统不支持对目录 fsync，尽力而为，不把失败当错误。
    if let Some(parent) = path.parent()
        && let Ok(dir) = tokio::fs::File::open(parent).await
    {
        let _ = dir.sync_all().await;
    }
    Ok(())
}

/// 落盘一个已校验的分片。2xx 一旦返回，重启也丢不掉。
async fn spool_write(spool: &Path, chunk: &ChunkWire, cust_id: &str) -> Result<(), String> {
    let dir = batch_dir(spool, &chunk.batch_id);
    tokio::fs::create_dir_all(&dir)
        .await
        .map_err(|err| format!("建 spool 目录 {}: {err}", dir.display()))?;
    let meta = serde_json::json!({"batch_id": chunk.batch_id, "tenant": cust_id});
    let meta = serde_json::to_vec(&meta).map_err(|err| format!("序列化批次元信息: {err}"))?;
    write_atomic(&dir.join("batch.json"), &meta).await?;
    let body = serde_json::to_vec(chunk).map_err(|err| format!("序列化分片: {err}"))?;
    write_atomic(&dir.join(format!("{:04}.json", chunk.chunk.index)), &body).await
}

async fn spool_remove(spool: &Path, batch_id: &str) {
    let dir = batch_dir(spool, batch_id);
    if let Err(err) = tokio::fs::remove_dir_all(&dir).await
        && err.kind() != std::io::ErrorKind::NotFound
    {
        eprintln!("wist-cost: 清 spool 目录 {} 失败: {err}", dir.display());
    }
}

/// 把一组分片组装成 `Pending`（校验 + 一致性检查）。
fn pending_from_chunks(
    batch_id: &str,
    tenant: &str,
    chunks: Vec<ChunkWire>,
) -> Result<Pending, String> {
    let mut iter = chunks.into_iter();
    let first = iter.next().ok_or_else(|| "批次里没有分片".to_string())?;
    let bytes = validate_chunk(&first)?;
    let mut pending = Pending {
        total: first.chunk.total,
        tenant: tenant.to_string(),
        range: first.range.clone(),
        currency: first.currency.clone(),
        period_source: first.period_source,
        fetched_at: first.fetched_at.clone(),
        total_rows: first.total_rows,
        chunks: BTreeMap::new(),
        rows: BTreeMap::new(),
        bytes: 0,
        started: Instant::now(),
    };
    pending.bytes = pending.bytes.saturating_add(bytes.len());
    pending.rows.insert(first.chunk.index, first.chunk.rows);
    pending.chunks.insert(first.chunk.index, bytes);

    for chunk in iter {
        let bytes = validate_chunk(&chunk)?;
        if chunk.chunk.total != pending.total
            || chunk.range != pending.range
            || chunk.currency != pending.currency
            || chunk.period_source != pending.period_source
            || chunk.fetched_at != pending.fetched_at
            || chunk.total_rows != pending.total_rows
        {
            return Err(format!(
                "batch {batch_id} 的分片元信息不一致（range/币种/口径/采集时刻/总行数）"
            ));
        }
        if let Some(existing) = pending.chunks.get(&chunk.chunk.index) {
            if existing != &bytes {
                return Err(format!(
                    "batch {batch_id} 的分片 {} 内容不一致",
                    chunk.chunk.index
                ));
            }
            continue;
        }
        pending.bytes = pending.bytes.saturating_add(bytes.len());
        pending.rows.insert(chunk.chunk.index, chunk.chunk.rows);
        pending.chunks.insert(chunk.chunk.index, bytes);
    }
    Ok(pending)
}

/// 启动时从 spool 恢复半批（以及上次没来得及入账的整批）。
fn load_spool(spool: &Path) -> Result<Vec<(String, Pending)>, String> {
    let mut out = Vec::new();
    let entries = match std::fs::read_dir(spool) {
        Ok(entries) => entries,
        // 目录不存在 = 还没收过东西，不是错误（`serve` 启动时会先建好它）。
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(out),
        Err(err) => return Err(format!("读 spool {}: {err}", spool.display())),
    };
    for entry in entries.flatten() {
        let dir = entry.path();
        if !dir.is_dir() {
            continue;
        }
        let Ok(meta_raw) = std::fs::read(dir.join("batch.json")) else {
            continue;
        };
        let Ok(meta) = serde_json::from_slice::<Value>(&meta_raw) else {
            eprintln!("wist-cost: 跳过无法解析的批次元信息 {}", dir.display());
            continue;
        };
        let (Some(batch_id), Some(tenant)) = (meta["batch_id"].as_str(), meta["tenant"].as_str())
        else {
            eprintln!("wist-cost: 跳过缺字段的批次元信息 {}", dir.display());
            continue;
        };
        let mut chunks = Vec::new();
        let Ok(files) = std::fs::read_dir(&dir) else {
            continue;
        };
        for file in files.flatten() {
            let name = file.file_name();
            let name = name.to_string_lossy();
            if name == "batch.json" || !name.ends_with(".json") {
                continue;
            }
            let Ok(raw) = std::fs::read(file.path()) else {
                continue;
            };
            match serde_json::from_slice::<ChunkWire>(&raw) {
                Ok(chunk) => chunks.push(chunk),
                Err(err) => {
                    eprintln!("wist-cost: 跳过损坏的分片 {}: {err}", file.path().display())
                }
            }
        }
        match pending_from_chunks(batch_id, tenant, chunks) {
            Ok(pending) => out.push((batch_id.to_string(), pending)),
            Err(err) => eprintln!("wist-cost: 恢复批次 {batch_id} 失败（跳过）: {err}"),
        }
    }
    Ok(out)
}

// ── 入账 ────────────────────────────────────────────────────────────────

/// 在收批次：一个分片进来，要么回「还差几个」，要么整批入账。
async fn ingest_one(
    state: &Arc<AppState>,
    record: &Value,
    cust_id: &str,
) -> Result<Step, StepError> {
    let chunk = chunk_from_record(record).map_err(StepError::Permanent)?;
    let bytes = validate_chunk(&chunk).map_err(StepError::Permanent)?;

    // 先落盘，再进内存：一旦回 2xx，重启也丢不掉这一片。
    spool_write(&state.spool, &chunk, cust_id)
        .await
        .map_err(StepError::Transient)?;

    let batch_id = chunk.batch_id.clone();
    let index = chunk.chunk.index;
    let total = chunk.chunk.total;

    // 只在锁内做组装，**不跨 await 持有**（入账是 IO，放锁外）。
    let finished = {
        let mut guard = state.pending.lock().await;

        if !guard.contains_key(&batch_id) && guard.len() >= MAX_PENDING_BATCHES {
            return Err(StepError::Transient(format!(
                "在收批次已达上限 {MAX_PENDING_BATCHES}，稍后重投"
            )));
        }
        // 字节封顶（重复投递同一片不重复计）。
        let already_have = guard
            .get(&batch_id)
            .is_some_and(|entry| entry.chunks.contains_key(&index));
        if !already_have {
            // 这一批**自己**就超上限：重投永远不会成功（批的大小只增不减），判永久。
            // 否则就会变成无休止的 503 → rescue 队列 → 再 503，数据面永远卡在这里。
            let own = guard.get(&batch_id).map_or(0, |entry| entry.bytes);
            let own_after = own.saturating_add(bytes.len());
            if own_after > state.max_pending_bytes {
                return Err(StepError::Permanent(format!(
                    "batch {batch_id} 自身 {own_after} 字节已超过接收端在收上限 {}（--max-pending-bytes），\
                     整批永远收不齐；请调大本上限，或调小生产端 [cost].max_range_bytes",
                    state.max_pending_bytes
                )));
            }
            // 其它批次占着的空间是暂时的（会过期），这种才是瞬时失败。
            let used: usize = guard.values().map(|entry| entry.bytes).sum();
            if used.saturating_add(bytes.len()) > state.max_pending_bytes {
                return Err(StepError::Transient(format!(
                    "在收数据已达字节上限 {}，稍后重投",
                    state.max_pending_bytes
                )));
            }
        }

        let entry = guard.entry(batch_id.clone()).or_insert_with(|| Pending {
            total,
            tenant: cust_id.to_string(),
            range: chunk.range.clone(),
            currency: chunk.currency.clone(),
            period_source: chunk.period_source,
            fetched_at: chunk.fetched_at.clone(),
            total_rows: chunk.total_rows,
            chunks: BTreeMap::new(),
            rows: BTreeMap::new(),
            bytes: 0,
            started: Instant::now(),
        });

        // 串户：同一 batch 里不允许出现两个客户。
        if entry.tenant != cust_id {
            return Err(StepError::Permanent(format!(
                "batch {batch_id} 已属于客户 {}，本次投递的客户是 {cust_id}",
                entry.tenant
            )));
        }

        if entry.total != total
            || entry.range != chunk.range
            || entry.currency != chunk.currency
            || entry.period_source != chunk.period_source
            || entry.fetched_at != chunk.fetched_at
            || entry.total_rows != chunk.total_rows
        {
            return Err(StepError::Permanent(format!(
                "batch {batch_id} 的分片元信息不一致（range/币种/口径/采集时刻/总行数必须全批相同）"
            )));
        }

        match entry.chunks.get(&index) {
            // 重复投递同一片：内容一致就当无事发生（幂等），不一致就拒。
            Some(existing) => {
                if existing != &bytes || entry.rows.get(&index) != Some(&chunk.chunk.rows) {
                    return Err(StepError::Permanent(format!(
                        "batch {batch_id} 的分片 {index} 重复投递但内容不同"
                    )));
                }
            }
            None => {
                entry.bytes = entry.bytes.saturating_add(bytes.len());
                entry.chunks.insert(index, bytes);
                entry.rows.insert(index, chunk.chunk.rows);
            }
        }

        if entry.chunks.len() < entry.total {
            return Ok(Step::Pending {
                batch_id,
                received: entry.chunks.len(),
                total: entry.total,
            });
        }
        guard.remove(&batch_id).expect("刚确认存在")
    };

    ingest_completed(state, batch_id, finished).await
}

/// 一批已经收齐：组装 manifest → 整段替换入账；并决定 spool 的去留。
async fn ingest_completed(
    state: &Arc<AppState>,
    batch_id: String,
    finished: Pending,
) -> Result<Step, StepError> {
    let row_sum: u64 = finished.rows.values().sum();
    if row_sum != finished.total_rows {
        spool_remove(&state.spool, &batch_id).await;
        return Err(StepError::Permanent(format!(
            "batch {batch_id} 行数不符：分片合计 {row_sum}，声明 total_rows {}",
            finished.total_rows
        )));
    }

    let layout = ShardKeyLayout::design_default();
    let mut shards = Vec::with_capacity(finished.chunks.len());
    for (index, bytes) in &finished.chunks {
        shards.push(Shard {
            id: format!("{index:04}"),
            rows: *finished.rows.get(index).expect("与 chunks 同步写入"),
            sha256: sha256_hex(bytes),
            bytes: bytes.len() as u64,
        });
    }
    let manifest = Manifest {
        schema: MANIFEST_SCHEMA.to_string(),
        batch_id: batch_id.clone(),
        range: finished.range.clone(),
        currency: finished.currency.clone(),
        period_source: finished.period_source,
        fetched_at: finished.fetched_at.clone(),
        request_ids: Vec::new(),
        shards,
        total_rows: finished.total_rows,
    };

    // 分片已经在内存里（且已落 spool），这里把「同一批字节」交给现成的
    // 校验 + 整段替换实现（`Ingestor` 只依赖 `ObjectStore` 抽象）。
    let mut objects = ChunkStore::default();
    for (index, bytes) in &finished.chunks {
        let id = format!("{index:04}");
        objects.put(layout.key_for(&manifest, &id), bytes.clone());
    }

    let tenant = finished.tenant.clone();
    let uri = format!("dataplane://{tenant}/{batch_id}");
    let ingestor = Ingestor::new(state.store.as_ref(), &objects, layout);
    match ingestor.ingest_as(&manifest, &uri, &tenant).await {
        Ok(report) => {
            spool_remove(&state.spool, &batch_id).await;
            Ok(Step::Done {
                batch_id,
                outcome: serde_json::to_value(report.outcome).unwrap_or(Value::Null),
                rows: report.rows,
            })
        }
        Err(err) => {
            let step = classify(err);
            match &step {
                // 永久失败（契约/对账）：留着 spool 只会一直重试，清掉并留日志。
                StepError::Permanent(detail) => {
                    eprintln!("wist-cost: 批次 {batch_id} 永久失败，已丢弃: {detail}");
                    spool_remove(&state.spool, &batch_id).await;
                }
                // 瞬时失败（典型是 PG 不可达）：整批放回，spool 不动。
                StepError::Transient(_) => {
                    let mut guard = state.pending.lock().await;
                    guard.entry(batch_id.clone()).or_insert(finished);
                }
            }
            Err(step)
        }
    }
}

/// 定时把「已经收齐但还没入账」的批次再试一次。
///
/// 覆盖两种惰性路径：瞬时失败后被放回的整批、以及从 spool 恢复出来的整批。
async fn flush_complete(state: &Arc<AppState>) {
    let complete: Vec<(String, Pending)> = {
        let mut guard = state.pending.lock().await;
        let ids: Vec<String> = guard
            .iter()
            .filter(|(_, entry)| entry.chunks.len() >= entry.total)
            .map(|(id, _)| id.clone())
            .collect();
        ids.into_iter()
            .filter_map(|id| guard.remove(&id).map(|entry| (id, entry)))
            .collect()
    };
    for (batch_id, pending) in complete {
        if let Err(err) = ingest_completed(state, batch_id, pending).await {
            match err {
                StepError::Permanent(detail) => {
                    eprintln!("wist-cost: 补入账永久失败: {detail}")
                }
                StepError::Transient(detail) => {
                    eprintln!("wist-cost: 补入账瞬时失败，下一轮再试: {detail}")
                }
            }
        }
    }
}

fn sweep_expired(pending: &mut HashMap<String, Pending>, expire: Duration) -> Vec<String> {
    if expire.is_zero() {
        return Vec::new();
    }
    let now = Instant::now();
    let mut expired = Vec::new();
    pending.retain(|batch_id, entry| {
        let keep = now.duration_since(entry.started) < expire;
        if !keep {
            // 静默丢数据是最坏的；至少让 `docker logs` 看得到。
            eprintln!(
                "wist-cost: 批次 {batch_id} 超过 {expire:?} 仍未收齐（{}/{} 片，{} 字节），整批丢弃",
                entry.chunks.len(),
                entry.total,
                entry.bytes
            );
            expired.push(batch_id.clone());
        }
        keep
    });
    expired
}

/// 进程内对象存储：分片的字节从帧里来，不落盘（`Ingestor` 只用到 `get`）。
#[derive(Default)]
struct ChunkStore {
    files: HashMap<String, Vec<u8>>,
}

impl ChunkStore {
    fn put(&mut self, key: String, bytes: Vec<u8>) {
        self.files.insert(key, bytes);
    }
}

#[async_trait]
impl ObjectStore for ChunkStore {
    fn backend(&self) -> ObjectBackend {
        ObjectBackend::Local
    }

    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, CostError> {
        Ok(self.files.get(key).cloned())
    }

    async fn presign_get(&self, _key: &str, _ttl: Duration) -> Result<String, CostError> {
        Err(CostError::objects("数据面入账不分发 presign URL"))
    }
}

// ── HTTP ───────────────────────────────────────────────────────────────

pub async fn serve(options: ServeOptions, store: PgStore) -> anyhow::Result<()> {
    // spool 是「已应答」的依据：建不出来就不能启动（否则重启会丢已收的分片）。
    tokio::fs::create_dir_all(&options.spool_dir)
        .await
        .with_context(|| {
            format!(
                "建 spool 目录失败：{}（serve 必须以「已应答即落盘」运行）",
                options.spool_dir.display()
            )
        })?;
    // **单写入者**：抢不到 spool 锁就不启动（不赌“应该只有一个”）。
    // 锁文件必须活到进程结束：`_spool_lock` 是一个局部绑定，drop 即解锁。
    let _spool_lock = lock_spool(&options.spool_dir)?;

    let restored =
        load_spool(&options.spool_dir).map_err(|err| anyhow::anyhow!("恢复 spool 失败：{err}"))?;
    let mut pending = HashMap::new();
    for (batch_id, entry) in restored {
        pending.insert(batch_id, entry);
    }

    let state = Arc::new(AppState {
        store: Arc::new(store),
        pending: Mutex::new(pending),
        expire: options.expire,
        max_pending_bytes: options.max_pending_bytes,
        spool: options.spool_dir.clone(),
    });

    // 定时两件事：过期清理（不依赖流量）+ 把「已收齐但没入账」的再试一次。
    // 后者覆盖两种惰性路径：瞬时失败后被放回的整批、以及从 spool 恢复出来的整批。
    let sweeper = state.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(SWEEP_EVERY);
        loop {
            tick.tick().await;
            let expired = {
                let mut guard = sweeper.pending.lock().await;
                sweep_expired(&mut guard, sweeper.expire)
            };
            // 内存里丢掉的半批，磁盘上也要清：否则 spool 只涨不消。
            for batch_id in expired {
                spool_remove(&sweeper.spool, &batch_id).await;
            }
            flush_complete(&sweeper).await;
        }
    });

    let listener = tokio::net::TcpListener::bind(options.bind).await?;
    axum::serve(listener, router(state, options.body_limit))
        .with_graceful_shutdown(crate::shutdown_signal())
        .await?;
    Ok(())
}

fn router(state: Arc<AppState>, body_limit: usize) -> Router {
    Router::new()
        .route("/internal/cost", post(handle_ingest))
        .route("/internal/cost/stats", get(handle_stats))
        .route("/healthz", get(handle_healthz))
        // 默认上限是 2 MB，而契约里的分片可以到 32 MB —— 不改就会把
        // 合法分片当 413 拒掉。上限由 `--body-limit-bytes` 控制。
        .layer(axum::extract::DefaultBodyLimit::max(body_limit))
        .with_state(state)
}

async fn handle_ingest(State(state): State<Arc<AppState>>, body: Bytes) -> Response {
    let payload: SinkPayload = match serde_json::from_slice(&body) {
        Ok(payload) => payload,
        Err(err) => {
            return fail(
                StatusCode::BAD_REQUEST,
                format!("body 必须是 {{cust_id, content}}: {err}"),
            );
        }
    };
    let cust_id = payload.cust_id.trim().to_string();
    if cust_id.is_empty() {
        return fail(
            StatusCode::BAD_REQUEST,
            "cust_id 不能为空（网关绑定的 tenant_id）".to_string(),
        );
    }
    if cust_id.len() > MAX_CUST_ID_LEN {
        return fail(
            StatusCode::BAD_REQUEST,
            format!("cust_id 超过 {MAX_CUST_ID_LEN} 字符（{}）", cust_id.len()),
        );
    }

    let records = match payload.content {
        Value::Array(items) => items,
        other => vec![other],
    };
    if records.is_empty() {
        return fail(
            StatusCode::BAD_REQUEST,
            "content 为空：投递错了一次，不该被当成一批空数据".to_string(),
        );
    }
    if records.len() > MAX_RECORDS_PER_REQUEST {
        return fail(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!(
                "单请求 {} 条记录，超过上限 {MAX_RECORDS_PER_REQUEST}",
                records.len()
            ),
        );
    }

    let mut pending = Vec::new();
    let mut completed = Vec::new();
    let mut failures = Vec::new();
    let mut accepted = 0usize;

    for (index, record) in records.iter().enumerate() {
        match ingest_one(&state, record, &cust_id).await {
            Ok(Step::Pending {
                batch_id,
                received,
                total,
            }) => {
                accepted += 1;
                pending.push(json!({"batch_id": batch_id, "received": received, "total": total}));
            }
            Ok(Step::Done {
                batch_id,
                outcome,
                rows,
            }) => {
                accepted += 1;
                completed.push(json!({"batch_id": batch_id, "outcome": outcome, "rows": rows}));
            }
            Err(StepError::Permanent(detail)) => {
                failures.push(json!({"index": index, "kind": "permanent", "detail": detail}));
            }
            Err(StepError::Transient(detail)) => {
                failures.push(json!({"index": index, "kind": "transient", "detail": detail}));
            }
        }
    }

    let status = if failures.is_empty() {
        if pending.is_empty() {
            StatusCode::OK
        } else {
            StatusCode::ACCEPTED
        }
    } else if failures.iter().any(|f| f["kind"] == "transient") {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::BAD_REQUEST
    };

    (
        status,
        Json(json!({
            "accepted": accepted,
            "pending": pending,
            "completed": completed,
            "failures": failures,
        })),
    )
        .into_response()
}

async fn handle_stats(State(state): State<Arc<AppState>>) -> Response {
    let guard = state.pending.lock().await;
    let batches: Vec<Value> = guard
        .iter()
        .map(|(batch_id, entry)| {
            json!({
                "batch_id": batch_id,
                "received": entry.chunks.len(),
                "total": entry.total,
                "age_secs": entry.started.elapsed().as_secs(),
            })
        })
        .collect();
    Json(json!({"pending_batches": batches.len(), "batches": batches, "spool": state.spool.display().to_string()})).into_response()
}

async fn handle_healthz(State(state): State<Arc<AppState>>) -> Response {
    let schema = state.store.schema_status().await;
    // spool 不可写 = 每片都会 503，但 schema 可能是好的。一起判。
    let spool_ok = tokio::fs::metadata(&state.spool)
        .await
        .map(|meta| meta.is_dir())
        .unwrap_or(false);
    let ok = matches!(&schema, Ok(s) if s.initialized()) && spool_ok;
    let status = if ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let pending_batches = state.pending.lock().await.len();
    (
        status,
        Json(json!({
            "service": "wist-cost",
            "version": env!("CARGO_PKG_VERSION"),
            "status": if ok { "ok" } else { "degraded" },
            "schema": match &schema { Ok(s) => serde_json::to_value(s).unwrap_or(Value::Null), Err(err) => json!({"error": err.to_string()}) },
            "pending_batches": pending_batches,
            "endpoint": "/internal/cost",
            "chunk_schema": CHUNK_SCHEMA,
            "spool": state.spool.display().to_string(),
            "spool_ok": spool_ok,
        })),
    )
        .into_response()
}

fn fail(status: StatusCode, detail: String) -> Response {
    (
        status,
        Json(json!({"failures": [{"index": 0, "kind": "permanent", "detail": detail}]})),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    fn line(n: u64) -> Value {
        json!({
            "schema": "wist.harvest.cost.detail.v1",
            "cost_date": "2026-10-15",
            "bill_month": "2026-10",
            "business_code": "cdb",
            "resource_key": "cdb:cdb-1",
            "currency": "CNY",
            "real_cost": "1.5",
            "raw": {"n": n}
        })
    }

    fn chunk(index: usize, total: usize, lines: Vec<Value>) -> Value {
        chunk_as("b-1", index, total, lines)
    }

    fn chunk_as(batch_id: &str, index: usize, total: usize, lines: Vec<Value>) -> Value {
        let bytes = canonical_lines(&lines).unwrap();
        json!({
            "schema": CHUNK_SCHEMA,
            "batch_id": batch_id,
            "range": {
                "source_code": "aliyun-prod",
                "vendor": "ALIYUN",
                "billing_account_uin": "1726085222517621",
                "cost_basis": "CHARGE",
                "period_start": "2026-10-01",
                "period_end": "2026-10-31"
            },
            "currency": "CNY",
            "period_source": "cloud_api",
            "fetched_at": "2026-11-01T03:12:45+08:00",
            "chunk": {"index": index, "total": total, "rows": lines.len(), "bytes": bytes.len(), "sha256": sha256_hex(&bytes)},
            "total_rows": 2,
            "lines": lines
        })
    }

    const BODY_LIMIT: usize = 32 * 1024 * 1024;

    fn payload_as(cust_id: &str, body: &Value) -> Body {
        Body::from(
            serde_json::to_vec(&json!({"cust_id": cust_id, "content": {"body": serde_json::to_string(body).unwrap()}}))
                .unwrap(),
        )
    }

    fn payload(body: &Value) -> Body {
        payload_as("c-1", body)
    }

    fn state_with(max_pending_bytes: usize) -> Arc<AppState> {
        // keep()：不删临时目录，用例内还要从 spool 读。
        let dir = tempfile::tempdir().unwrap().keep();
        let spool = dir.join("spool");
        std::fs::create_dir_all(&spool).unwrap();
        // 延迟建连：本测试永远不会走到 PG（不完整的批次根本不碰库）。
        let store = PgStore::connect_lazy("postgres://u:p@127.0.0.1:1/x").unwrap();
        Arc::new(AppState {
            store: Arc::new(store),
            pending: Mutex::new(HashMap::new()),
            expire: Duration::from_secs(3600),
            max_pending_bytes,
            spool,
        })
    }

    fn state() -> Arc<AppState> {
        state_with(256 * 1024 * 1024)
    }

    async fn post_with(state: Arc<AppState>, body_limit: usize, body: Body) -> (StatusCode, Value) {
        let response = router(state, body_limit)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/internal/cost")
                    .header("content-type", "application/json")
                    .body(body)
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, value)
    }

    async fn post_chunk(state: Arc<AppState>, body: Body) -> (StatusCode, Value) {
        post_with(state, BODY_LIMIT, body).await
    }

    #[test]
    fn canonical_lines_is_key_ordered_and_newline_terminated() {
        let bytes = canonical_lines(&[json!({"b": 1, "a": 2})]).unwrap();
        assert_eq!(bytes, b"{\"a\":2,\"b\":1}\n");
    }

    #[test]
    fn a_matching_chunk_validates() {
        let parsed = chunk_from_record(&chunk(1, 1, vec![line(1), line(2)])).unwrap();
        let bytes = validate_chunk(&parsed).unwrap();
        assert_eq!(sha256_hex(&bytes), parsed.chunk.sha256);
    }

    #[test]
    fn a_tampered_line_is_rejected() {
        let mut record = chunk(1, 1, vec![line(1), line(2)]);
        record["lines"][0]["real_cost"] = json!("999");
        let parsed = chunk_from_record(&record).unwrap();
        assert!(validate_chunk(&parsed).is_err());
    }

    #[test]
    fn rows_must_match_lines() {
        let mut record = chunk(1, 1, vec![line(1)]);
        record["chunk"]["rows"] = json!(5);
        assert!(validate_chunk(&chunk_from_record(&record).unwrap()).is_err());
    }

    #[test]
    fn index_must_be_within_total() {
        assert!(validate_chunk(&chunk_from_record(&chunk(3, 2, vec![line(1)])).unwrap()).is_err());
    }

    #[test]
    fn body_wrapping_is_accepted() {
        let wrapped = json!({"body": serde_json::to_string(&chunk(1, 1, vec![line(1)])).unwrap()});
        assert_eq!(chunk_from_record(&wrapped).unwrap().chunk.index, 1);
    }

    #[tokio::test]
    async fn malformed_body_is_400() {
        let (status, body) = post_chunk(state(), Body::from("{\"x\":1}")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    }

    #[tokio::test]
    async fn a_partial_batch_is_202_and_shows_up_in_stats() {
        let state = state();
        let (status, body) = post_chunk(state.clone(), payload(&chunk(1, 2, vec![line(1)]))).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        assert_eq!(body["pending"][0]["received"], json!(1));
        assert_eq!(body["pending"][0]["total"], json!(2));

        let response = router(state, BODY_LIMIT)
            .oneshot(
                Request::builder()
                    .uri("/internal/cost/stats")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let stats: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(stats["pending_batches"], json!(1));
    }

    #[tokio::test]
    async fn metadata_mismatch_within_a_batch_is_400() {
        let state = state();
        let (first, _) = post_chunk(state.clone(), payload(&chunk(1, 2, vec![line(1)]))).await;
        assert_eq!(first, StatusCode::ACCEPTED);

        let mut second = chunk(2, 2, vec![line(2)]);
        second["currency"] = json!("USD");
        let (status, body) = post_chunk(state, payload(&second)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    }

    // ── 第 2 轮发现：串户 ──────────────────────────────────────────────
    #[tokio::test]
    async fn cross_tenant_chunks_in_one_batch_are_rejected() {
        let state = state();
        let (first, _) = post_chunk(
            state.clone(),
            payload_as("cust-a", &chunk(1, 2, vec![line(1)])),
        )
        .await;
        assert_eq!(first, StatusCode::ACCEPTED);

        let (status, body) =
            post_chunk(state, payload_as("cust-b", &chunk(2, 2, vec![line(2)]))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(
            body["failures"][0]["detail"]
                .as_str()
                .unwrap()
                .contains("已属于客户")
        );
    }

    // ── 第 3 轮发现：契约严格度 ─────────────────────────────────────
    #[tokio::test]
    async fn unknown_field_in_a_chunk_is_rejected() {
        let mut body = chunk(1, 1, vec![line(1)]);
        body["extra"] = json!(true);
        let (status, resp) = post_chunk(state(), payload(&body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{resp}");
    }

    #[tokio::test]
    async fn missing_chunk_bytes_is_rejected() {
        let mut body = chunk(1, 1, vec![line(1)]);
        body["chunk"].as_object_mut().unwrap().remove("bytes");
        let (status, resp) = post_chunk(state(), payload(&body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{resp}");
    }

    #[tokio::test]
    async fn oversized_cust_id_is_rejected() {
        let long = "c".repeat(MAX_CUST_ID_LEN + 1);
        let (status, resp) =
            post_chunk(state(), payload_as(&long, &chunk(1, 1, vec![line(1)]))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{resp}");
    }

    // ── 第 4 轮发现：重复投递与重投语义 ───────────────────────────────
    #[tokio::test]
    async fn a_duplicate_chunk_is_idempotent() {
        let state = state();
        let body = payload(&chunk(1, 2, vec![line(1)]));
        let (first, _) = post_chunk(state.clone(), body).await;
        assert_eq!(first, StatusCode::ACCEPTED);

        // 同一片再投一次：不报错，也不重复计。
        let (second, resp) = post_chunk(state, payload(&chunk(1, 2, vec![line(1)]))).await;
        assert_eq!(second, StatusCode::ACCEPTED, "{resp}");
        assert_eq!(resp["pending"][0]["received"], json!(1));
    }

    #[tokio::test]
    async fn same_index_with_different_content_is_400() {
        let state = state();
        let (first, _) = post_chunk(state.clone(), payload(&chunk(1, 2, vec![line(1)]))).await;
        assert_eq!(first, StatusCode::ACCEPTED);

        let (status, resp) = post_chunk(state, payload(&chunk(1, 2, vec![line(2)]))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{resp}");
    }

    // ── 第 5 轮发现：资源上限 ───────────────────────────────────────
    #[tokio::test]
    async fn body_limit_is_enforced() {
        // 上限设得比请求体小 → 413（而不是把大分片静默吃掉）。
        let (status, _) = post_with(state(), 64, payload(&chunk(1, 1, vec![line(1)]))).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn a_batch_that_alone_exceeds_the_cap_is_a_permanent_400() {
        // 字节上限设成 1：这一批**自己**就放不下 → 重投永远不会成功，必须判永久（400）。
        // 若判 503，数据面会无限重投，rescue 队列只会涨。
        let (status, resp) = post_chunk(state_with(1), payload(&chunk(1, 2, vec![line(1)]))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{resp}");
        assert_eq!(resp["failures"][0]["kind"], json!("permanent"));
        assert!(
            resp["failures"][0]["detail"]
                .as_str()
                .unwrap_or_default()
                .contains("max_range_bytes"),
            "错误里要告诉现场改哪个旋钮：{resp}"
        );
    }

    #[tokio::test]
    async fn a_cap_used_up_by_other_batches_is_a_transient_503() {
        // 每批自己都很小，但上限被**别的**批次占满 —— 那些会过期，所以是瞬时。
        let one = canonical_lines(&[line(1)]).unwrap().len();
        let state = state_with(one * 3 + one / 2);

        // 先用 b-fill 占满 3 片（第三片仍在上限内）。
        for index in 1..=3 {
            let (status, resp) = post_chunk(
                state.clone(),
                payload(&chunk_as("b-fill", index, 9, vec![line(index as u64)])),
            )
            .await;
            assert_eq!(status, StatusCode::ACCEPTED, "{resp}");
        }

        // 另一批的一片：自己的批装得下，但总量超了 → 503。
        let (status, resp) =
            post_chunk(state, payload(&chunk_as("b-other", 1, 2, vec![line(9)]))).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{resp}");
        assert_eq!(resp["failures"][0]["kind"], json!("transient"));
    }

    #[test]
    fn expired_batches_are_dropped_and_fresh_ones_kept() {
        let range = cost_core::CostRange {
            source_code: "aliyun-prod".to_string(),
            vendor: cost_core::Vendor::Aliyun,
            billing_account_uin: "1".to_string(),
            cost_basis: cost_core::CostBasis::Charge,
            period_start: "2026-10-01".parse().unwrap(),
            period_end: "2026-10-31".parse().unwrap(),
        };
        let pending = |started: Instant| Pending {
            total: 2,
            tenant: "c-1".to_string(),
            range: range.clone(),
            currency: "CNY".to_string(),
            period_source: cost_core::PeriodSource::CloudApi,
            fetched_at: "2026-11-01T03:12:45+08:00".to_string(),
            total_rows: 2,
            chunks: BTreeMap::new(),
            rows: BTreeMap::new(),
            bytes: 0,
            started,
        };

        let mut map = HashMap::new();
        map.insert(
            "old".to_string(),
            pending(Instant::now().checked_sub(Duration::from_secs(10)).unwrap()),
        );
        map.insert("new".to_string(), pending(Instant::now()));

        let expired = sweep_expired(&mut map, Duration::from_secs(1));
        assert_eq!(
            expired,
            vec!["old".to_string()],
            "要返回被丢掉的批次，才能一并清磁盘"
        );
        assert!(!map.contains_key("old"), "过期的半批必须被丢掉");
        assert!(map.contains_key("new"), "新鲜的半批不能被误删");
    }

    // ── 第 7 轮发现：已应答的分片必须能在重启后恢复 ──────────────────
    #[tokio::test]
    async fn a_partial_batch_survives_a_restart() {
        let state = state();
        let (status, _) = post_chunk(state.clone(), payload(&chunk(1, 2, vec![line(1)]))).await;
        assert_eq!(status, StatusCode::ACCEPTED);

        // 模拟重启：不读内存，只从 spool 恢复。
        let restored = load_spool(&state.spool).expect("读 spool 失败");
        assert_eq!(restored.len(), 1);
        let (batch_id, pending) = &restored[0];
        assert_eq!(batch_id, "b-1");
        assert_eq!(pending.chunks.len(), 1);
        assert_eq!(pending.total, 2);
        assert_eq!(pending.tenant, "c-1");
    }

    #[tokio::test]
    async fn an_invalid_chunk_leaves_no_spool() {
        let state = state();
        let mut bad = chunk(1, 1, vec![line(1)]);
        bad["lines"][0]["real_cost"] = json!("999");
        let (status, _) = post_chunk(state.clone(), payload(&bad)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(load_spool(&state.spool).expect("读 spool").is_empty());
    }

    #[tokio::test]
    async fn batch_id_with_separators_cannot_escape_the_spool_dir() {
        let state = state();
        let mut body = chunk(1, 2, vec![line(1)]);
        body["batch_id"] = json!("../evil/../id");
        let (status, _) = post_chunk(state.clone(), payload(&body)).await;
        assert_eq!(status, StatusCode::ACCEPTED);

        let dirs: Vec<String> = std::fs::read_dir(&state.spool)
            .unwrap()
            .flatten()
            .map(|entry| entry.file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(dirs.len(), 1, "只应该有一个批次目录：{dirs:?}");
        assert_eq!(dirs[0].len(), 32);
        assert!(dirs[0].chars().all(|c| c.is_ascii_hexdigit()));
    }

    // ── 单写入者：第二个实例必须被拒 ───────────────────────────────────
    #[test]
    fn a_second_instance_cannot_take_the_same_spool() {
        let dir = tempfile::tempdir().unwrap().keep();
        let spool = dir.join("spool");
        std::fs::create_dir_all(&spool).unwrap();

        let first = lock_spool(&spool).expect("第一个实例应拿到锁");
        let err = lock_spool(&spool).expect_err("第二个实例必须被拒");
        assert!(format!("{err:#}").contains("单写入者"), "{err:#}");

        // 释放后可以重新拿（进程重启的正常路径）。
        drop(first);
        lock_spool(&spool).expect("释放后应能重新获取");
    }
}
