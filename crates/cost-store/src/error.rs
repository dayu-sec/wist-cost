//! 存储层错误。带稳定错误码，报告与测试按码分流。

use cost_core::CostError;

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error(transparent)]
    Cost(#[from] CostError),

    #[error("postgres：{0}")]
    Db(#[from] sqlx::Error),

    #[error("迁移失败：{0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),

    #[error("范围 {range} 的币种冲突：库里 {existing}，本次 {incoming}")]
    CurrencyConflict {
        range: String,
        existing: String,
        incoming: String,
    },

    #[error("入库对账不一致（{0}）：整批回滚，不发布有效版本")]
    Reconciliation(String),

    #[error("范围 {range} 已属于客户 {existing}，本次投递的客户是 {incoming}：拒绝跨客户覆盖")]
    TenantConflict {
        range: String,
        existing: String,
        incoming: String,
    },

    #[error(
        "批次 {batch_id} 的 {range} 内容与已生效版本不同：同一 batch_id 的内容不可变，要改内容请换 batch_id"
    )]
    BatchContentImmutable { range: String, batch_id: String },

    #[error(
        "范围 {range} 的投递批次比已发布版本更旧（本次 fetched_at={incoming}，已发布={published:?}）：拒绝回退"
    )]
    StaleBatch {
        range: String,
        incoming: String,
        published: Option<String>,
    },
}

impl StoreError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Cost(err) => err.code(),
            Self::Db(_) => "postgres_error",
            Self::Migrate(_) => "migrate_failed",
            Self::CurrencyConflict { .. } => "range_currency_conflict",
            Self::Reconciliation(_) => "reconciliation_mismatch",
            Self::TenantConflict { .. } => "range_tenant_conflict",
            Self::BatchContentImmutable { .. } => "batch_content_immutable",
            Self::StaleBatch { .. } => "stale_batch",
        }
    }
}
