//! `wist-cost` 命令行（W0）：`migrate` / `ingest` / `serve` / `healthz`。
//!
//! 都是运维入口，不实现查询 API（设计 §6：field 页面与授权轴暂缓）。
//! 所有 CLI 输出都是 JSON，方便脚本与后续闸门比对。
//!
//! `serve` 是**数据面写入端点**（`POST /internal/cost`）：成本走数据平面，harvest 按
//! `wist.cost.bill.v1` 分片发帧，wparse 按 `schema` 路由过来。

mod serve;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Context, bail};
use clap::{Parser, Subcommand};
use cost_core::objects::{ObjectStore, ShardKeyLayout};
use cost_core::verify::verify_batch;
use cost_core::{Manifest, RULE_VERSION};
use cost_store::{Ingestor, ObjectStoreConfig, PgStore};
use serde_json::json;

#[derive(Debug, Parser)]
#[command(
    name = "wist-cost",
    version,
    about = "wist-cost：成本域范围替换入账与自述（W0）"
)]
struct Cli {
    /// PG 连接串。缺省读 WIST_COST_DATABASE_URL / DATABASE_URL。
    #[arg(long, global = true, env = "WIST_COST_DATABASE_URL")]
    database_url: Option<String>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// 应用 `migrations/`（幂等）。
    Migrate,

    /// 按 manifest 入账一个成本范围；同一范围重复发布 = 整段替换。
    Ingest {
        /// manifest.json 路径。
        #[arg(long)]
        manifest: PathBuf,

        /// local 后端根目录（env: WIST_COST_OBJECT_ROOT，默认 "."）。
        #[arg(long, env = "WIST_COST_OBJECT_ROOT")]
        objects_root: Option<PathBuf>,

        /// 对象键模板（必须含 {shard_id}）。默认走设计 §4 的布局。
        #[arg(long, env = "WIST_COST_OBJECT_KEY_TEMPLATE")]
        key_template: Option<String>,

        /// 只做契约 / 分片 / 金额校验，不写库。
        #[arg(long)]
        dry_run: bool,

        /// 客户号（可选）：数据面入口会自动带；文件入账不填则落 `unknown`。
        #[arg(long, env = "WIST_COST_TENANT")]
        tenant: Option<String>,
    },

    /// 自述：对象存储后端 + schema 版本 + 数据量（未来 HTTP `/healthz` 的同一份文档）。
    Healthz {
        /// local 后端根目录（env: WIST_COST_OBJECT_ROOT，默认 "."）。
        #[arg(long, env = "WIST_COST_OBJECT_ROOT")]
        objects_root: Option<PathBuf>,
    },

    /// 常驻：接收数据面投递的成本分片（`POST /internal/cost`），收齐一批就整段替换入账。
    ///
    /// 报文形状与 atlas 的写口一致：`{cust_id, content} `；`cust_id` 是网关绑定的
    /// `tenant_id`，只用于排障/审计，不进范围身份。契约见 `contracts/dataplane-cost-v1/`。
    Serve {
        /// 监听地址（容器内）；默认 `0.0.0.0:8080`。
        #[arg(long, default_value = "0.0.0.0:8080")]
        bind: String,

        /// 未收齐的批次保留多少秒，超时整批丢弃，默认 3600。
        #[arg(long, default_value_t = 3600)]
        expire_secs: u64,

        /// 单请求体上限（字节），默认 64 MiB。
        /// 分片上限是 32 MiB，但 sink 会把分片当成**字符串**嵌进 `content.body`，
        /// 引号/反斜杠被转义后 HTTP 请求体会更大；axum 默认只有 2 MiB。
        #[arg(long, default_value_t = 67_108_864)]
        body_limit_bytes: usize,

        /// 在收数据的总字节上限，默认 256 MiB。
        ///
        /// **必须大于生产端一个范围的字节上限**（harvest 的 `[cost].max_range_bytes`，默认 128 MiB）；
        /// 否则大账号的整月账单永远收不齐。
        #[arg(long, default_value_t = 268_435_456)]
        max_pending_bytes: usize,

        /// 已应答分片的落盘目录（重启从这里恢复半批），默认 `/var/lib/wist-cost/spool`。
        #[arg(long, default_value = "/var/lib/wist-cost/spool")]
        spool_dir: PathBuf,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli).await {
        Ok(code) => code,
        Err(err) => {
            eprintln!("wist-cost: {err:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> anyhow::Result<ExitCode> {
    let database_url = match cli.database_url.clone() {
        Some(url) => Some(url),
        None => std::env::var("DATABASE_URL").ok(),
    };

    match cli.command {
        Command::Migrate => {
            let store = connect(&database_url).await?;
            store.migrate().await.context("应用迁移失败")?;
            let schema = store.schema_status().await?;
            print_json(&json!({
                "command": "migrate",
                "ok": true,
                "schema": schema,
                "initialized": schema.initialized(),
            }));
            Ok(ExitCode::SUCCESS)
        }
        Command::Ingest {
            manifest,
            objects_root,
            key_template,
            dry_run,
            tenant,
        } => {
            ingest(
                &database_url,
                &manifest,
                objects_root.as_deref(),
                key_template.as_deref(),
                dry_run,
                tenant.as_deref(),
            )
            .await
        }
        Command::Healthz { objects_root } => healthz(&database_url, objects_root.as_deref()).await,
        Command::Serve {
            bind,
            expire_secs,
            body_limit_bytes,
            max_pending_bytes,
            spool_dir,
        } => {
            // 三个“设成 0 就等于关掉服务”的值，启动期就拒绝，不留在现场踩坑。
            if expire_secs == 0 {
                anyhow::bail!("--expire-secs 必须大于 0（0 会让半批永不过期）");
            }
            if body_limit_bytes == 0 {
                anyhow::bail!("--body-limit-bytes 必须大于 0");
            }
            if max_pending_bytes == 0 {
                anyhow::bail!("--max-pending-bytes 必须大于 0");
            }
            let bind: SocketAddr = bind
                .parse()
                .with_context(|| format!("--bind 不是合法地址端口：{bind}"))?;
            let store = connect_lazy(&database_url)?;
            print_json(&json!({
                "command": "serve",
                "bind": bind.to_string(),
                "endpoint": "/internal/cost",
                "chunk_schema": serve::CHUNK_SCHEMA,
                "expire_secs": expire_secs,
                "body_limit_bytes": body_limit_bytes,
                "max_pending_bytes": max_pending_bytes,
                "spool_dir": spool_dir.display().to_string(),
            }));
            serve::serve(
                serve::ServeOptions {
                    bind,
                    expire: Duration::from_secs(expire_secs),
                    body_limit: body_limit_bytes,
                    max_pending_bytes,
                    spool_dir,
                },
                store,
            )
            .await
            .context("数据面写入端点退出")?;
            Ok(ExitCode::SUCCESS)
        }
    }
}

async fn ingest(
    database_url: &Option<String>,
    manifest_path: &Path,
    objects_root: Option<&std::path::Path>,
    key_template: Option<&str>,
    dry_run: bool,
    tenant: Option<&str>,
) -> anyhow::Result<ExitCode> {
    let manifest = load_manifest(manifest_path)?;

    let layout = match key_template {
        Some(template) => ShardKeyLayout::new(template).map_err(|err| anyhow::anyhow!("{err}"))?,
        None => ShardKeyLayout::design_default(),
    };
    let objects = build_object_store(objects_root)?;

    if dry_run {
        let batch = verify_batch(&manifest, objects.as_ref(), &layout).await?;
        print_json(&json!({
            "command": "ingest",
            "dry_run": true,
            "batch_id": manifest.batch_id,
            "range": format!(
                "{}/{}/{}",
                manifest.range.source_code,
                manifest.range.billing_account_uin,
                manifest.range.period_label()
            ),
            "rows": batch.total_rows,
            "bytes": batch.total_bytes,
            "months": batch
                .months()
                .into_iter()
                .map(|(month, rows)| json!({"bill_month": month, "rows": rows}))
                .collect::<Vec<_>>(),
            "totals": batch.totals,
        }));
        return Ok(ExitCode::SUCCESS);
    }

    let store = connect(database_url).await?;
    let ingestor = Ingestor::new(&store, objects.as_ref(), layout);
    let uri = manifest_path.display().to_string();
    let report = match tenant {
        Some(tenant) => ingestor.ingest_as(&manifest, &uri, tenant).await?,
        None => ingestor.ingest(&manifest, &uri).await?,
    };
    print_json(&json!({
        "command": "ingest",
        "dry_run": false,
        "report": report,
    }));
    Ok(ExitCode::SUCCESS)
}

/// 读一份 manifest 并解成契约形状（文件路径仅用于错误信息）。
fn load_manifest(path: &Path) -> anyhow::Result<Manifest> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("读不到 manifest {}", path.display()))?;
    serde_json::from_str(&raw)
        .with_context(|| format!("manifest 不是契约 v1 的形状：{}", path.display()))
}

/// SIGTERM / SIGINT 都当成优雅退出（容器里来的是 SIGTERM）。
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

async fn healthz(
    database_url: &Option<String>,
    objects_root: Option<&std::path::Path>,
) -> anyhow::Result<ExitCode> {
    let config = object_config(objects_root)?;
    let objects = config.describe();

    let (status, database, schema, exit) = match connect_optional(database_url).await {
        Err(err) => (
            "degraded",
            json!({"reachable": false, "error": err.to_string()}),
            serde_json::Value::Null,
            ExitCode::FAILURE,
        ),
        Ok(store) => match store.schema_status().await {
            Err(err) => (
                "degraded",
                json!({"reachable": true, "error": err.to_string()}),
                serde_json::Value::Null,
                ExitCode::FAILURE,
            ),
            // schema 没初始化就不要去数表：直接报"未迁移"，比一个 relation 不存在更像自述。
            Ok(schema) if !schema.initialized() => (
                "degraded",
                json!({"reachable": true, "initialized_schema": false}),
                json!(&schema),
                ExitCode::FAILURE,
            ),
            Ok(schema) => match store.stats().await {
                Ok(stats) => (
                    "ok",
                    json!({
                        "reachable": true,
                        "ranges": stats.ranges,
                        "published_versions": stats.published_versions,
                        "detail_rows": stats.detail_rows,
                    }),
                    json!({
                        "expected": schema.expected,
                        "version": schema.version,
                        "migrations": schema.migrations,
                        "initialized": true,
                    }),
                    ExitCode::SUCCESS,
                ),
                Err(err) => (
                    "degraded",
                    json!({"reachable": true, "error": err.to_string()}),
                    json!(&schema),
                    ExitCode::FAILURE,
                ),
            },
        },
    };

    print_json(&json!({
        "service": "wist-cost",
        "version": env!("CARGO_PKG_VERSION"),
        "rule_version": RULE_VERSION,
        "status": status,
        "objects": objects,
        "schema": schema,
        "database": database,
    }));
    Ok(exit)
}

fn object_config(objects_root: Option<&std::path::Path>) -> anyhow::Result<ObjectStoreConfig> {
    let mut config = ObjectStoreConfig::from_env(|name| std::env::var(name).ok())
        .map_err(|err| anyhow::anyhow!("{err}"))?;
    if let (Some(root), ObjectStoreConfig::Local { .. }) = (objects_root, &config) {
        config = ObjectStoreConfig::Local {
            root: root.to_path_buf(),
        };
    }
    Ok(config)
}

fn build_object_store(
    objects_root: Option<&std::path::Path>,
) -> anyhow::Result<Box<dyn ObjectStore>> {
    object_config(objects_root)?
        .build()
        .map_err(|err| anyhow::anyhow!("{err}"))
}

async fn connect(database_url: &Option<String>) -> anyhow::Result<PgStore> {
    let url = database_url.as_deref().ok_or_else(|| {
        anyhow::anyhow!(
            "缺少数据库连接串：给 --database-url，或设置 WIST_COST_DATABASE_URL / DATABASE_URL"
        )
    })?;
    PgStore::connect(url)
        .await
        .context("连接 PG 失败（凭据只从环境变量取，不落盘）")
}

/// 延迟建连：`serve` 用（PG 可以晚于服务就绪，健康检查报 degraded 而不是起不来）。
fn connect_lazy(database_url: &Option<String>) -> anyhow::Result<PgStore> {
    let url = database_url.as_deref().ok_or_else(|| {
        anyhow::anyhow!(
            "缺少数据库连接串：给 --database-url，或设置 WIST_COST_DATABASE_URL / DATABASE_URL"
        )
    })?;
    PgStore::connect_lazy(url).context("数据库连接串不可用（凭据只从环境变量取，不落盘）")
}

/// CLI `healthz` 用：没有 URL 就是错（那本来就是要自述的对象）。
async fn connect_optional(database_url: &Option<String>) -> anyhow::Result<PgStore> {
    match database_url {
        Some(url) => PgStore::connect(url).await.context("连接 PG 失败"),
        None => bail!("缺少数据库连接串（--database-url / WIST_COST_DATABASE_URL）"),
    }
}

fn print_json(value: &serde_json::Value) {
    match serde_json::to_string_pretty(value) {
        Ok(text) => println!("{text}"),
        Err(err) => eprintln!("wist-cost: 输出 JSON 失败：{err}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn load_manifest_rejects_non_contract_json() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("manifest.json");
        fs::write(&path, "{\"not\":\"a manifest\"}").unwrap();
        assert!(load_manifest(&path).is_err());
    }
}
