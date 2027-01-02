// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Atomic Iceberg snapshot commits for distributed and standalone `INSERT INTO`, `INSERT OVERWRITE`,
//! `COPY INTO`, and `CTAS` via the unified snapshot commit engine (`commit_row_delta` /
//! `commit_replace_all`), reusing FUSE's `TableApi` copied-file tracking in `databend-meta`.

use std::collections::HashMap;
use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use databend_common_base::base::GlobalInstance;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_meta_api::TableApi;
use databend_common_meta_app::schema::TruncateTableReq;
use databend_common_meta_app::schema::UpsertTableCopiedFileReq;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::sinks::AsyncSink;
use databend_common_pipeline::sinks::AsyncSinker;
use databend_common_storage::MutationStatus;
use databend_common_users::UserApiProvider;
use iceberg::spec::DataFile;
use iceberg::spec::Operation;
use uuid::Uuid;

use super::rolling_writer::IcebergDataFileMeta;
use super::snapshot_commit::commit_replace_all;
use super::snapshot_commit::commit_row_delta;
use crate::IcebergTable;
use crate::catalog::commit_client::CatalogInfoCommitBackend;
use crate::catalog::commit_client::IcebergCommitBackend;
use crate::catalog::commit_client::is_retryable_commit_conflict;
use crate::catalog::staged_ctas::IcebergCtasPlan;
use crate::catalog::staged_ctas::commit_staged_ctas;
use crate::catalog::staged_ctas::parse_ctas_plan;
use crate::meta::cache::evict_table_cache_cluster;
use crate::meta::manifest_io::normalize_nanos_partition_struct_type;
use crate::table::iceberg_external_table_id;

pub(crate) const COPY_COMMIT_ID_SUMMARY_KEY: &str = "databend.commit-id";
const MAX_APPEND_COMMIT_ATTEMPTS: usize = 8;
const INITIAL_APPEND_BACKOFF_MS: u64 = 20;
const MAX_APPEND_BACKOFF_MS: u64 = 500;
const COPY_RESERVATION_LEASE_TTL: Duration = Duration::from_secs(120);

/// Coordinator commit sink that gathers serialized [`DataFile`] descriptors from all writer
/// lanes/nodes and commits a single atomic `FastAppend` Iceberg snapshot.
pub(crate) struct IcebergCommitSink {
    ctx: Arc<dyn TableContext>,
    catalog_info: Arc<databend_common_meta_app::schema::CatalogInfo>,
    iceberg_table: iceberg::table::Table,
    catalog: Arc<dyn iceberg::Catalog>,
    overwrite: bool,
    ctas_plan: Option<IcebergCtasPlan>,
    copied_files: Option<UpsertTableCopiedFileReq>,
    data_files_json: Vec<String>,
}

impl IcebergCommitSink {
    pub fn try_create(
        input: Arc<InputPort>,
        ctx: Arc<dyn TableContext>,
        table: &IcebergTable,
        overwrite: bool,
        copied_files: Option<UpsertTableCopiedFileReq>,
    ) -> Result<ProcessorPtr> {
        let ctas_plan = parse_ctas_plan(&table.get_table_info().meta.engine_options)?;
        Ok(ProcessorPtr::create(AsyncSinker::create(input, Self {
            ctx,
            catalog_info: table.get_table_info().catalog_info.clone(),
            iceberg_table: table.iceberg_table().clone(),
            catalog: table.catalog().clone(),
            overwrite,
            ctas_plan,
            copied_files,
            data_files_json: Vec::new(),
        })))
    }
}

pub(crate) fn deserialize_data_files(
    table: &iceberg::table::Table,
    data_files_json: &[String],
) -> Result<Vec<DataFile>> {
    let metadata = table.metadata();
    let spec_id = metadata.default_partition_spec_id();
    let (partition_type, _) =
        normalize_nanos_partition_struct_type(metadata.default_partition_type());
    let current_schema = metadata.current_schema().clone();

    let mut data_files = Vec::with_capacity(data_files_json.len());
    for json in data_files_json {
        let file = iceberg::spec::deserialize_data_file_from_json(
            json,
            spec_id,
            &partition_type,
            &current_schema,
        )
        .map_err(|e| ErrorCode::Internal(format!("Failed to deserialize data file: {e:?}")))?;
        data_files.push(file);
    }
    Ok(data_files)
}

pub(crate) fn verify_compatible_write_metadata(
    bound: &iceberg::table::Table,
    latest: &iceberg::table::Table,
) -> Result<()> {
    let bound_meta = bound.metadata();
    let latest_meta = latest.metadata();
    if bound_meta.uuid() != latest_meta.uuid() {
        return Err(ErrorCode::UnknownTable(format!(
            "Iceberg table '{}' was dropped and recreated during insert (expected UUID {}, found {})",
            bound.identifier(),
            bound_meta.uuid(),
            latest_meta.uuid()
        )));
    }
    if bound_meta.current_schema_id() != latest_meta.current_schema_id()
        || bound_meta.current_schema() != latest_meta.current_schema()
    {
        return Err(ErrorCode::Internal(format!(
            "Iceberg table '{}' schema changed concurrently during insert (expected schema id {}, found {})",
            bound.identifier(),
            bound_meta.current_schema_id(),
            latest_meta.current_schema_id()
        )));
    }
    if bound_meta.default_partition_spec_id() != latest_meta.default_partition_spec_id()
        || bound_meta.default_partition_spec() != latest_meta.default_partition_spec()
    {
        return Err(ErrorCode::Internal(format!(
            "Iceberg table '{}' default partition spec changed concurrently during insert (expected spec id {}, found {})",
            bound.identifier(),
            bound_meta.default_partition_spec_id(),
            latest_meta.default_partition_spec_id()
        )));
    }
    Ok(())
}

pub(crate) async fn commit_fast_append(
    table: iceberg::table::Table,
    committer: &dyn IcebergCommitBackend,
    data_files: Vec<DataFile>,
    extra_summary_props: HashMap<String, String>,
) -> Result<(u64, iceberg::table::Table)> {
    if data_files.is_empty() && extra_summary_props.is_empty() {
        return Ok((0, table));
    }
    let insert_rows: u64 = data_files.iter().map(DataFile::record_count).sum();
    let expected_snapshot_id = table.metadata().current_snapshot_id();
    let committed = commit_row_delta(
        table,
        committer,
        expected_snapshot_id,
        None,
        data_files,
        Vec::new(),
        HashSet::new(),
        extra_summary_props,
    )
    .await?;
    Ok((insert_rows, committed))
}

async fn retry_append_on_conflict<L, LFut, C, CFut>(
    bound_table: &iceberg::table::Table,
    mut reload_latest: L,
    mut try_commit: C,
) -> Result<(u64, iceberg::table::Table)>
where
    L: FnMut() -> LFut,
    LFut: Future<Output = Result<iceberg::table::Table>>,
    C: FnMut(iceberg::table::Table) -> CFut,
    CFut: Future<Output = Result<(u64, iceberg::table::Table)>>,
{
    let mut backoff_ms = INITIAL_APPEND_BACKOFF_MS;
    for attempt in 0..MAX_APPEND_COMMIT_ATTEMPTS {
        let latest_table = reload_latest().await?;
        verify_compatible_write_metadata(bound_table, &latest_table)?;
        match try_commit(latest_table).await {
            Ok(res) => return Ok(res),
            Err(err)
                if attempt + 1 < MAX_APPEND_COMMIT_ATTEMPTS
                    && is_retryable_commit_conflict(&err) =>
            {
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                backoff_ms = (backoff_ms.saturating_mul(2)).min(MAX_APPEND_BACKOFF_MS);
            }
            Err(err) => return Err(err),
        }
    }
    unreachable!("bounded loop always returns on final attempt")
}

pub(crate) async fn commit_fast_append_with_retry<L, Fut>(
    bound_table: &iceberg::table::Table,
    committer: &dyn IcebergCommitBackend,
    data_files: Vec<DataFile>,
    extra_summary_props: HashMap<String, String>,
    reload_latest: L,
) -> Result<(u64, iceberg::table::Table)>
where
    L: FnMut() -> Fut,
    Fut: Future<Output = Result<iceberg::table::Table>>,
{
    retry_append_on_conflict(bound_table, reload_latest, |latest_table| {
        commit_fast_append(
            latest_table,
            committer,
            data_files.clone(),
            extra_summary_props.clone(),
        )
    })
    .await
}

pub(crate) fn metadata_contains_commit_id(
    metadata: &iceberg::spec::TableMetadata,
    commit_id: &str,
) -> bool {
    metadata.snapshots().any(|snap| {
        snap.summary()
            .additional_properties
            .get(COPY_COMMIT_ID_SUMMARY_KEY)
            .is_some_and(|v| v == commit_id)
    })
}

/// Drop guard releasing pending `COPY INTO` reservations if the future is cancelled before any
/// catalog commit RPC is dispatched; once a commit RPC is in flight, the guard holds the short
/// lease unless definitive non-commit is confirmed.
struct PendingCopyReservationGuard<M: TableApi + Send + Sync + 'static> {
    meta: Arc<M>,
    reserved: Vec<(String, Option<u64>)>,
    release_on_drop: bool,
}

impl<M: TableApi + Send + Sync + 'static> PendingCopyReservationGuard<M> {
    fn new(meta: Arc<M>, reserved: Vec<(String, Option<u64>)>) -> Self {
        Self {
            meta,
            reserved,
            release_on_drop: true,
        }
    }

    fn mark_commit_dispatched(&mut self) {
        self.release_on_drop = false;
    }

    fn disarm(&mut self) -> Vec<(String, Option<u64>)> {
        self.release_on_drop = false;
        std::mem::take(&mut self.reserved)
    }
}

impl<M: TableApi + Send + Sync + 'static> Drop for PendingCopyReservationGuard<M> {
    fn drop(&mut self) {
        if self.release_on_drop && !self.reserved.is_empty() {
            let meta = self.meta.clone();
            let reserved = std::mem::take(&mut self.reserved);
            drop(databend_common_base::runtime::spawn(async move {
                let _ = meta.release_table_copied_file_reservations(&reserved).await;
            }));
        }
    }
}

/// Coordinates `TableApi` pending reservations, catalog commit execution, and ambiguous-outcome
/// reconciliation without exposing uncommitted files in `TableCopiedFileNameIdent`.
pub(crate) async fn coordinate_copied_files_commit<M, L, LFut, C, CFut>(
    meta: Arc<M>,
    tenant: &str,
    bound_table: &iceberg::table::Table,
    has_data_files: bool,
    copied_files: Option<UpsertTableCopiedFileReq>,
    mut reload_latest: L,
    mut execute_commit: C,
) -> Result<(u64, iceberg::table::Table)>
where
    M: TableApi + Send + Sync + 'static,
    L: FnMut() -> LFut,
    LFut: Future<Output = Result<iceberg::table::Table>>,
    C: FnMut(iceberg::table::Table, String) -> CFut,
    CFut: Future<Output = Result<(u64, iceberg::table::Table)>>,
{
    let commit_id = Uuid::new_v4().to_string();
    let Some(req) = copied_files.filter(|r| !r.file_info.is_empty()) else {
        return retry_append_on_conflict(bound_table, reload_latest, |latest| {
            execute_commit(latest, commit_id.clone())
        })
        .await;
    };

    if !req.insert_if_not_exists {
        let (rows, committed) = if has_data_files {
            retry_append_on_conflict(bound_table, reload_latest, |latest| {
                execute_commit(latest, commit_id.clone())
            })
            .await?
        } else {
            let latest = reload_latest().await?;
            verify_compatible_write_metadata(bound_table, &latest)?;
            (0, latest)
        };
        let committed_table_id = iceberg_external_table_id(tenant, committed.metadata());
        meta.finalize_table_copied_file_info(committed_table_id, req, &[])
            .await?;
        return Ok((rows, committed));
    }

    let file_names: Vec<String> = req.file_info.keys().cloned().collect();
    let initial_latest = reload_latest().await?;
    verify_compatible_write_metadata(bound_table, &initial_latest)?;
    let mut reserved_table_id = iceberg_external_table_id(tenant, initial_latest.metadata());
    let reserved = meta
        .reserve_table_copied_file_info(reserved_table_id, &file_names, COPY_RESERVATION_LEASE_TTL)
        .await?;
    let mut guard = PendingCopyReservationGuard::new(meta.clone(), reserved);

    if !has_data_files {
        let taken = guard.disarm();
        meta.finalize_table_copied_file_info(reserved_table_id, req, &taken)
            .await?;
        return Ok((0, initial_latest));
    }

    let mut prefetched = Some(initial_latest);
    let mut backoff_ms = INITIAL_APPEND_BACKOFF_MS;
    for attempt in 0..MAX_APPEND_COMMIT_ATTEMPTS {
        let latest_table = match prefetched.take() {
            Some(t) => t,
            None => match reload_latest().await {
                Ok(t) => t,
                Err(err) => return Err(err),
            },
        };
        if let Err(err) = verify_compatible_write_metadata(bound_table, &latest_table) {
            let taken = guard.disarm();
            let _ = meta.release_table_copied_file_reservations(&taken).await;
            return Err(err);
        }

        // If a concurrent `TRUNCATE` / `INSERT OVERWRITE` rotated `databend.copy-epoch`, move the
        // reservation onto the new epoch's table_id before committing onto the post-reset table.
        let latest_table_id = iceberg_external_table_id(tenant, latest_table.metadata());
        if latest_table_id != reserved_table_id {
            let old = guard.disarm();
            let _ = meta.release_table_copied_file_reservations(&old).await;
            let new_reserved = meta
                .reserve_table_copied_file_info(
                    latest_table_id,
                    &file_names,
                    COPY_RESERVATION_LEASE_TTL,
                )
                .await?;
            reserved_table_id = latest_table_id;
            guard = PendingCopyReservationGuard::new(meta.clone(), new_reserved);
        }

        guard.mark_commit_dispatched();
        match execute_commit(latest_table, commit_id.clone()).await {
            Ok((rows, committed)) => {
                let taken = guard.disarm();
                if let Err(err) = meta
                    .finalize_table_copied_file_info(reserved_table_id, req, &taken)
                    .await
                {
                    log::warn!(
                        "Failed to finalize copied-file history in MetaService after Iceberg commit '{commit_id}': {err}"
                    );
                }
                return Ok((rows, committed));
            }
            Err(err)
                if attempt + 1 < MAX_APPEND_COMMIT_ATTEMPTS
                    && is_retryable_commit_conflict(&err) =>
            {
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                backoff_ms = (backoff_ms.saturating_mul(2)).min(MAX_APPEND_BACKOFF_MS);
            }
            Err(err) => {
                // Reconcile ambiguous errors (e.g. lost HTTP response after server committed):
                // finalize if `commit_id` landed in authoritative catalog metadata; release only
                // when non-commit is confirmed; keep short lease if catalog is unreachable.
                if let Ok(reloaded) = reload_latest().await {
                    let taken = guard.disarm();
                    if metadata_contains_commit_id(reloaded.metadata(), &commit_id) {
                        let _ = meta
                            .finalize_table_copied_file_info(reserved_table_id, req, &taken)
                            .await;
                    } else {
                        let _ = meta.release_table_copied_file_reservations(&taken).await;
                    }
                }
                return Err(err);
            }
        }
    }
    unreachable!("bounded loop always returns on final attempt")
}

#[async_trait]
impl AsyncSink for IcebergCommitSink {
    const NAME: &'static str = "IcebergCommitSink";
    // `AsyncSinker` calls `on_finish` when the pipeline aborts; a failed statement must never
    // publish partial files as a committed snapshot.
    const CALL_ON_FINISH_ON_ERROR: bool = false;

    #[async_backtrace::framed]
    async fn consume(&mut self, data_block: DataBlock) -> Result<bool> {
        if let Some(meta) = data_block.get_meta()
            && let Some(iceberg_meta) = IcebergDataFileMeta::downcast_ref_from(meta)
        {
            self.data_files_json
                .extend(iceberg_meta.data_files_json.iter().cloned());
        }
        Ok(false)
    }

    async fn on_finish(&mut self) -> Result<()> {
        let has_copied_files = self
            .copied_files
            .as_ref()
            .is_some_and(|r| !r.file_info.is_empty());
        if !self.overwrite
            && self.ctas_plan.is_none()
            && !has_copied_files
            && self.data_files_json.is_empty()
        {
            return Ok(());
        }

        let data_files_json = std::mem::take(&mut self.data_files_json);
        let overwrite = self.overwrite;
        let ctas_plan = self.ctas_plan.take();
        let copied_files = self.copied_files.take();
        let table = self.iceberg_table.clone();
        let catalog = self.catalog.clone();
        let catalog_info = self.catalog_info.clone();
        let db_name = table.identifier().namespace().to_url_string();
        let table_name = table.identifier().name().to_string();

        // `GlobalQueryRuntime::run` aborts the spawned commit task if the awaiting future is
        // dropped (e.g. on query cancellation), preventing detached post-cancel snapshot commits.
        let insert_rows = GlobalQueryRuntime::run("IcebergCommitSink", async move {
            let data_files = deserialize_data_files(&table, &data_files_json)?;
            let tenant = &catalog_info.name_ident.tenant;
            let committer = CatalogInfoCommitBackend(catalog_info.clone());
            let (rows, _) = if let Some(ctas) = ctas_plan {
                let previous_table_id = matches!(&ctas, IcebergCtasPlan::ReplaceExisting { .. })
                    .then(|| iceberg_external_table_id(tenant, table.metadata()));
                let res = commit_staged_ctas(
                    &table,
                    catalog,
                    &catalog_info,
                    ctas,
                    data_files,
                    HashMap::new(),
                )
                .await?;
                if let Some(old_id) = previous_table_id
                    && let Some(user_mgr) = GlobalInstance::try_get::<Arc<UserApiProvider>>()
                {
                    let _ = user_mgr
                        .get_meta_store_client()
                        .truncate_table(TruncateTableReq {
                            table_id: old_id,
                            batch_size: None,
                        })
                        .await;
                }
                res
            } else if overwrite {
                let latest_table =
                    IcebergTable::load_iceberg_table(catalog.clone(), &db_name, &table_name)
                        .await?;
                verify_compatible_write_metadata(&table, &latest_table)?;
                let previous_table_id = iceberg_external_table_id(tenant, latest_table.metadata());
                let (rows, committed) = commit_replace_all(
                    latest_table,
                    &committer,
                    data_files,
                    Operation::Overwrite,
                    HashMap::new(),
                )
                .await?;
                if let Some(user_mgr) = GlobalInstance::try_get::<Arc<UserApiProvider>>() {
                    let meta = user_mgr.get_meta_store_client();
                    let _ = meta
                        .truncate_table(TruncateTableReq {
                            table_id: previous_table_id,
                            batch_size: None,
                        })
                        .await;
                    if let Some(req) = copied_files.filter(|r| !r.file_info.is_empty()) {
                        let new_table_id = iceberg_external_table_id(tenant, committed.metadata());
                        meta.finalize_table_copied_file_info(new_table_id, req, &[])
                            .await?;
                    }
                }
                (rows, committed)
            } else if copied_files
                .as_ref()
                .is_some_and(|r| !r.file_info.is_empty())
            {
                let meta = UserApiProvider::instance().get_meta_store_client();
                let has_data_files = !data_files.is_empty();
                coordinate_copied_files_commit(
                    meta,
                    tenant,
                    &table,
                    has_data_files,
                    copied_files,
                    || {
                        let ctl = catalog.clone();
                        let db = db_name.clone();
                        let tbl = table_name.clone();
                        async move { IcebergTable::load_iceberg_table(ctl, &db, &tbl).await }
                    },
                    |latest_table, commit_id| {
                        let committer = &committer;
                        let dfs = data_files.clone();
                        async move {
                            let props = HashMap::from([(
                                COPY_COMMIT_ID_SUMMARY_KEY.to_string(),
                                commit_id,
                            )]);
                            commit_fast_append(latest_table, committer, dfs, props).await
                        }
                    },
                )
                .await?
            } else {
                commit_fast_append_with_retry(
                    &table,
                    &committer,
                    data_files,
                    HashMap::new(),
                    || {
                        let ctl = catalog.clone();
                        let db = db_name.clone();
                        let tbl = table_name.clone();
                        async move { IcebergTable::load_iceberg_table(ctl, &db, &tbl).await }
                    },
                )
                .await?
            };
            // Evict the cached table rather than installing `update_table`'s return value directly:
            // `RestCatalog::update_table` builds `FileIO` without `LoadTableResult.config` vended
            // storage credentials, whereas evicting lets the next access reload via `load_table`.
            evict_table_cache_cluster(&catalog_info, &db_name, &table_name).await;
            Ok::<u64, ErrorCode>(rows)
        })
        .await?;

        self.ctx
            .mutation_state()
            .add_mutation_status(MutationStatus {
                insert_rows,
                update_rows: 0,
                deleted_rows: 0,
            });

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::collections::HashMap;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use databend_common_meta_app::schema::GetTableCopiedFileReq;
    use databend_common_meta_app::schema::TableCopiedFileInfo;
    use databend_meta_client::kvapi::KVApi;
    use databend_meta_client::kvapi::KVStream;
    use databend_meta_client::kvapi::ListOptions;
    use databend_meta_client::types::ConditionResult;
    use databend_meta_client::types::MetaError;
    use databend_meta_client::types::SeqV;
    use databend_meta_client::types::TxnOpResponse;
    use databend_meta_client::types::TxnReply;
    use databend_meta_client::types::TxnRequest;
    use databend_meta_client::types::protobuf::StreamItem;
    use databend_meta_client::types::protobuf::txn_condition::Target;
    use databend_meta_client::types::protobuf::txn_op::Request;
    use futures::StreamExt;
    use futures::TryStreamExt;
    use futures::stream::BoxStream;
    use iceberg::TableIdent;
    use iceberg::TableRequirement;
    use iceberg::TableUpdate;
    use iceberg::io::FileIOBuilder;
    use iceberg::spec::FormatVersion;
    use iceberg::spec::MAIN_BRANCH;
    use iceberg::spec::NestedField;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Schema;
    use iceberg::spec::Snapshot;
    use iceberg::spec::SortOrder;
    use iceberg::spec::Summary;
    use iceberg::spec::TableMetadataBuilder;
    use iceberg::spec::Type;
    use parking_lot::Mutex;

    use super::*;

    struct UnreachableCommitBackend;

    #[async_trait]
    impl IcebergCommitBackend for UnreachableCommitBackend {
        async fn commit_updates(
            &self,
            _table: &iceberg::table::Table,
            _requirements: Vec<TableRequirement>,
            _updates: Vec<TableUpdate>,
        ) -> Result<iceberg::table::Table> {
            unreachable!("catalog commit RPC must not be called on empty append")
        }
    }

    #[derive(Default)]
    struct TestMetaKv {
        store: Mutex<BTreeMap<String, SeqV<Vec<u8>>>>,
        next_seq: AtomicU64,
        fail_on_txn_call: AtomicUsize,
        txn_calls: AtomicUsize,
    }

    impl TestMetaKv {
        fn new() -> Self {
            Self {
                store: Mutex::new(BTreeMap::new()),
                next_seq: AtomicU64::new(1),
                fail_on_txn_call: AtomicUsize::new(0),
                txn_calls: AtomicUsize::new(0),
            }
        }
    }

    #[async_trait]
    impl KVApi for TestMetaKv {
        type Error = MetaError;

        async fn get_many_kv(
            &self,
            keys: BoxStream<'static, std::result::Result<String, Self::Error>>,
        ) -> std::result::Result<KVStream<Self::Error>, Self::Error> {
            let keys: Vec<String> = keys.try_collect().await?;
            let store = self.store.lock();
            let items: Vec<std::result::Result<StreamItem, Self::Error>> = keys
                .into_iter()
                .map(|k| {
                    let val = store.get(&k).cloned();
                    Ok(StreamItem::new(k, val.map(Into::into)))
                })
                .collect();
            Ok(futures::stream::iter(items).boxed())
        }

        async fn list_kv(
            &self,
            opts: ListOptions<'_, str>,
        ) -> std::result::Result<KVStream<Self::Error>, Self::Error> {
            let prefix = opts.prefix.to_string();
            let store = self.store.lock();
            let items: Vec<std::result::Result<StreamItem, Self::Error>> = store
                .iter()
                .filter(|(k, _)| k.starts_with(&prefix))
                .map(|(k, v)| Ok(StreamItem::new(k.clone(), Some(v.clone().into()))))
                .collect();
            Ok(futures::stream::iter(items).boxed())
        }

        async fn transaction(&self, txn: TxnRequest) -> std::result::Result<TxnReply, Self::Error> {
            let call_no = self.txn_calls.fetch_add(1, Ordering::SeqCst) + 1;
            let fail_target = self.fail_on_txn_call.load(Ordering::SeqCst);
            if fail_target != 0 && call_no == fail_target {
                self.fail_on_txn_call.store(0, Ordering::SeqCst);
                return Err(MetaError::from(
                    databend_meta_client::types::MetaNetworkError::GetNodeAddrError(
                        "injected MetaService transport error".to_string(),
                    ),
                ));
            }

            let mut store = self.store.lock();
            let matched = txn.condition.iter().all(|cond| {
                let Some(Target::Seq(expected)) = cond.target.as_ref() else {
                    return true;
                };
                let cur_seq = store.get(&cond.key).map(|v| v.seq).unwrap_or(0);
                match cond.expected {
                    x if x == ConditionResult::Eq as i32 => cur_seq == *expected,
                    x if x == ConditionResult::Gt as i32 => cur_seq > *expected,
                    x if x == ConditionResult::Ge as i32 => cur_seq >= *expected,
                    x if x == ConditionResult::Lt as i32 => cur_seq < *expected,
                    x if x == ConditionResult::Le as i32 => cur_seq <= *expected,
                    x if x == ConditionResult::Ne as i32 => cur_seq != *expected,
                    _ => false,
                }
            });

            let mut reply = TxnReply::new(if matched { "then" } else { "else" });
            let ops = if matched { txn.if_then } else { txn.else_then };

            for op in ops {
                match op.request {
                    Some(Request::Put(put)) => {
                        let prev = store.get(&put.key).cloned();
                        let seq = self.next_seq.fetch_add(1, Ordering::SeqCst);
                        let current = SeqV::new(seq, put.value);
                        if put.ttl_ms != Some(0) {
                            store.insert(put.key.clone(), current.clone());
                        } else {
                            store.remove(&put.key);
                        }
                        reply.responses.push(TxnOpResponse::put(
                            put.key,
                            prev.map(Into::into),
                            Some(current.into()),
                        ));
                    }
                    Some(Request::Delete(del)) => {
                        let prev = store.get(&del.key).cloned();
                        let ok = prev
                            .as_ref()
                            .is_some_and(|v| del.match_seq.is_none_or(|m| v.seq == m));
                        if ok {
                            store.remove(&del.key);
                        }
                        reply.responses.push(TxnOpResponse::delete(
                            del.key,
                            ok,
                            prev.map(Into::into),
                        ));
                    }
                    Some(Request::Get(get)) => {
                        let val = store.get(&get.key).cloned();
                        reply.responses.push(TxnOpResponse::get(get.key, val));
                    }
                    _ => {}
                }
            }
            Ok(reply)
        }
    }

    fn isolated_table() -> iceberg::table::Table {
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "memory:///wh/db/t".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        iceberg::table::Table::builder()
            .identifier(TableIdent::from_strs(["db", "t"]).unwrap())
            .metadata(Arc::new(metadata))
            .file_io(FileIOBuilder::new("memory").build().unwrap())
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn test_empty_fast_append_skips_catalog_and_corrupted_datafile_json_fails() {
        let table = isolated_table();
        let backend = UnreachableCommitBackend;

        assert_eq!(
            commit_fast_append(table.clone(), &backend, Vec::new(), HashMap::new())
                .await
                .unwrap()
                .0,
            0
        );

        let err = deserialize_data_files(&table, &["{corrupted-json".to_string()]).unwrap_err();
        assert!(
            err.message().contains("Failed to deserialize data file"),
            "unexpected error: {err}"
        );

        assert!(verify_compatible_write_metadata(&table, &table).is_ok());
        let recreated = isolated_table();
        let uuid_err = verify_compatible_write_metadata(&table, &recreated).unwrap_err();
        assert_eq!(uuid_err.code(), ErrorCode::UNKNOWN_TABLE);

        let evolved_spec = PartitionSpec::builder(table.metadata().current_schema().clone())
            .with_spec_id(1)
            .add_partition_field("id", "id_ident", iceberg::spec::Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let spec_evolved_meta = table
            .metadata()
            .clone()
            .into_builder(None)
            .add_partition_spec(evolved_spec.into())
            .unwrap()
            .set_default_partition_spec(1)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let spec_evolved_table = iceberg::table::Table::builder()
            .identifier(table.identifier().clone())
            .metadata(Arc::new(spec_evolved_meta))
            .file_io(table.file_io().clone())
            .build()
            .unwrap();
        let spec_err = verify_compatible_write_metadata(&table, &spec_evolved_table).unwrap_err();
        assert!(
            spec_err
                .message()
                .contains("default partition spec changed concurrently"),
            "unexpected error: {spec_err}"
        );
    }

    #[tokio::test]
    async fn test_retry_append_on_conflict_recovers_and_stops_on_non_retryable_errors() {
        let table = isolated_table();
        let reloads = AtomicUsize::new(0);
        let attempts = AtomicUsize::new(0);

        let (rows, committed) = retry_append_on_conflict(
            &table,
            || {
                reloads.fetch_add(1, Ordering::SeqCst);
                let t = table.clone();
                async move { Ok(t) }
            },
            |latest| {
                let idx = attempts.fetch_add(1, Ordering::SeqCst);
                async move {
                    if idx < 2 {
                        Err(ErrorCode::Internal(
                            "Iceberg commit conflict on 'db.t': 409 Conflict".to_string(),
                        ))
                    } else {
                        Ok((7, latest))
                    }
                }
            },
        )
        .await
        .unwrap();

        assert_eq!(rows, 7);
        assert_eq!(reloads.load(Ordering::SeqCst), 3);
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
        assert_eq!(committed.metadata().uuid(), table.metadata().uuid());

        let non_retry_attempts = AtomicUsize::new(0);
        let err = retry_append_on_conflict(
            &table,
            || {
                let t = table.clone();
                async move { Ok(t) }
            },
            |_latest| {
                non_retry_attempts.fetch_add(1, Ordering::SeqCst);
                async move { Err(ErrorCode::StorageOther("permanent I/O failure")) }
            },
        )
        .await
        .unwrap_err();
        assert!(err.message().contains("permanent I/O failure"));
        assert_eq!(non_retry_attempts.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn test_deserialize_data_files_supports_v3_nanosecond_and_uuid_partitions() {
        use iceberg::spec::DataContentType;
        use iceberg::spec::DataFileBuilder;
        use iceberg::spec::DataFileFormat;
        use iceberg::spec::Datum;
        use iceberg::spec::Literal;
        use iceberg::spec::Struct;
        use iceberg::spec::Transform;
        use iceberg::spec::UnboundPartitionSpec;

        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "ts_ns", Type::Primitive(PrimitiveType::TimestampNs))
                    .into(),
                NestedField::required(2, "u", Type::Primitive(PrimitiveType::Uuid)).into(),
            ])
            .build()
            .unwrap();
        let spec = UnboundPartitionSpec::builder()
            .with_spec_id(1)
            .add_partition_field(1, "ts_ns", Transform::Identity)
            .unwrap()
            .add_partition_field(2, "u", Transform::Identity)
            .unwrap()
            .build();
        let metadata = TableMetadataBuilder::new(
            schema,
            spec,
            SortOrder::unsorted_order(),
            "memory:///wh/db/t_v3".to_string(),
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let table = iceberg::table::Table::builder()
            .identifier(TableIdent::from_strs(["db", "t_v3"]).unwrap())
            .metadata(Arc::new(metadata))
            .file_io(FileIOBuilder::new("memory").build().unwrap())
            .build()
            .unwrap();

        let ns = 1_700_000_000_123_456_789_i64;
        let uuid_val = uuid::Uuid::parse_str("f79c3e09-677c-4bbd-a479-3f349cb785e7").unwrap();
        let df = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("s3://bucket/f0.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::from_iter([
                Some(Literal::long(ns)),
                Some(Literal::uuid(uuid_val)),
            ]))
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .record_count(1)
            .file_size_in_bytes(256)
            .lower_bounds(HashMap::from([(1, Datum::timestamp_nanos(ns))]))
            .upper_bounds(HashMap::from([(1, Datum::timestamp_nanos(ns))]))
            .build()
            .unwrap();
        let json = iceberg::spec::serialize_data_file_to_json(
            df.clone(),
            table.metadata().default_partition_type(),
            FormatVersion::V3,
        )
        .unwrap();

        let round_tripped = deserialize_data_files(&table, &[json]).unwrap();
        assert_eq!(round_tripped, vec![df]);
    }

    #[tokio::test]
    async fn test_copied_file_reservation_isolation_partial_chunk_rollback_and_reconciliation() {
        let base = isolated_table();
        let tenant = "tenant_a";
        let table_id = iceberg_external_table_id(tenant, base.metadata());
        let meta = Arc::new(TestMetaKv::new());

        let mut files_600 = BTreeMap::new();
        for i in 0..600 {
            files_600.insert(format!("batch/part_{i:04}.parquet"), TableCopiedFileInfo {
                etag: Some(format!("e{i}")),
                content_length: 100 + i as u64,
                last_modified: None,
            });
        }
        let copy_req = UpsertTableCopiedFileReq {
            file_info: files_600,
            ttl: Some(Duration::from_secs(24 * 3600)),
            insert_if_not_exists: true,
        };

        // 1. Injected MetaService transport failure on the 2nd 256-file chunk must release chunk 1
        // reservations immediately and leave 0 visible copied files.
        let next_call = meta.txn_calls.load(Ordering::SeqCst) + 2;
        meta.fail_on_txn_call.store(next_call, Ordering::SeqCst);
        let chunk_err =
            coordinate_copied_files_commit(
                meta.clone(),
                tenant,
                &base,
                true,
                Some(copy_req.clone()),
                || {
                    let t = base.clone();
                    async move { Ok(t) }
                },
                |_latest, _cid| async move {
                    unreachable!("commit must not run when reservation fails")
                },
            )
            .await
            .unwrap_err();
        assert!(
            chunk_err
                .message()
                .contains("injected MetaService transport error")
        );
        assert!(meta.store.lock().is_empty());

        // 2. While a reservation is active (in-flight commit), `get_table_copied_file_info` and
        // `list_table_copied_file_info` must see 0 committed files (preventing premature duplicate
        // purging), and a rejected commit releases all reservations cleanly.
        let saw_uncommitted_visible = AtomicBool::new(false);
        let meta_probe = meta.clone();
        let reject_err = coordinate_copied_files_commit(
            meta.clone(),
            tenant,
            &base,
            true,
            Some(copy_req.clone()),
            || {
                let t = base.clone();
                async move { Ok(t) }
            },
            |_latest, _cid| {
                let meta_probe = meta_probe.clone();
                let saw = &saw_uncommitted_visible;
                async move {
                    let visible = meta_probe
                        .get_table_copied_file_info(GetTableCopiedFileReq {
                            table_id,
                            files: vec!["batch/part_0000.parquet".to_string()],
                        })
                        .await
                        .unwrap();
                    if !visible.file_info.is_empty() {
                        saw.store(true, Ordering::SeqCst);
                    }
                    Err(ErrorCode::StorageOther("catalog rejected commit"))
                }
            },
        )
        .await
        .unwrap_err();
        assert!(reject_err.message().contains("catalog rejected commit"));
        assert!(!saw_uncommitted_visible.load(Ordering::SeqCst));
        assert!(meta.store.lock().is_empty());

        // 3. Ambiguous commit failure where the remote catalog actually applied `commit_id` before
        // the HTTP response was lost must reconcile against reloaded metadata and finalize history,
        // blocking duplicate retries.
        let server_state: Arc<Mutex<iceberg::table::Table>> = Arc::new(Mutex::new(base.clone()));
        let server_for_reload = server_state.clone();
        let server_for_commit = server_state.clone();
        let lost_resp_err = coordinate_copied_files_commit(
            meta.clone(),
            tenant,
            &base,
            true,
            Some(copy_req.clone()),
            || {
                let cur = server_for_reload.lock().clone();
                async move { Ok(cur) }
            },
            |latest, cid| {
                let server_for_commit = server_for_commit.clone();
                async move {
                    let snap = Snapshot::builder()
                        .with_snapshot_id(1)
                        .with_sequence_number(1)
                        .with_timestamp_ms(latest.metadata().last_updated_ms() + 1)
                        .with_manifest_list("memory:///wh/db/t/metadata/snap-1.avro")
                        .with_summary(Summary {
                            operation: Operation::Append,
                            additional_properties: HashMap::from([(
                                COPY_COMMIT_ID_SUMMARY_KEY.to_string(),
                                cid,
                            )]),
                        })
                        .with_schema_id(0)
                        .build();
                    let updated_meta = latest
                        .metadata()
                        .clone()
                        .into_builder(None)
                        .set_branch_snapshot(snap, MAIN_BRANCH)
                        .unwrap()
                        .build()
                        .unwrap()
                        .metadata;
                    *server_for_commit.lock() = iceberg::table::Table::builder()
                        .identifier(latest.identifier().clone())
                        .metadata(Arc::new(updated_meta))
                        .file_io(latest.file_io().clone())
                        .build()
                        .unwrap();
                    Err(ErrorCode::StorageOther(
                        "connection reset reading HTTP 200 body",
                    ))
                }
            },
        )
        .await
        .unwrap_err();
        assert!(lost_resp_err.message().contains("connection reset"));
        assert_eq!(
            meta.list_table_copied_file_info(table_id)
                .await
                .unwrap()
                .file_info
                .len(),
            600
        );

        let dup_err = coordinate_copied_files_commit(
            meta.clone(),
            tenant,
            &base,
            true,
            Some(copy_req),
            || {
                let cur = server_state.lock().clone();
                async move { Ok(cur) }
            },
            |_latest, _cid| async move { unreachable!("duplicate retry must be blocked") },
        )
        .await
        .unwrap_err();
        assert_eq!(dup_err.code(), ErrorCode::DUPLICATED_UPSERT_FILES);
    }
}
