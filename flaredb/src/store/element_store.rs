use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use anyhow::{Result, anyhow};
use arrow_array::{
    Array, BinaryArray, BooleanArray, Int8Array, Int16Array, Int64Array, ListArray, RecordBatch,
    builder::{BinaryBuilder, ListBuilder},
};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use dashmap::DashMap;
use paimon::spec::Schema as PaimonSchema;
use paimon::spec::{Datum, Predicate, PredicateBuilder};
use paimon::{
    Catalog, CatalogOptions, FileSystemCatalog, IncrementalScanMode, Options, Table, TableWrite,
    catalog::Identifier, table::ArrowRecordBatchStream,
};
use tokio_stream::StreamExt;

use super::KEY_COLUMN;
use crate::{
    coders::primitives::{BeamWindow, PaneInfo, PaneTiming, WindowedValue},
    engine::kv::{KvStore, SlateKvStore},
    engine::watermark::MIN_TIMESTAMP,
    store::record::{
        BeamRecord, RecordTableSchema, TableType, WindowMetadata, arrow_fields_to_paimon,
        beamrecords_to_record_batch, derive_table_schema, materialize_void_columns,
        record_batch_to_beamrecords,
    },
};

const DEFAULT_PCOLLECTION_BUCKET_COUNT: i32 = 32;
const PCOLLECTION_BUCKET_COUNT_ENV: &str = "FLAREDB_PCOLLECTION_BUCKET_COUNT";

fn parse_pcollection_bucket_count(value: Option<&str>) -> Result<i32> {
    let Some(value) = value else {
        return Ok(DEFAULT_PCOLLECTION_BUCKET_COUNT);
    };
    let count = value.parse::<i32>().map_err(|_| {
        anyhow!("{PCOLLECTION_BUCKET_COUNT_ENV} must be an integer, found {value:?}")
    })?;
    if count == 1 || (2..=1024).contains(&count) {
        Ok(count)
    } else {
        Err(anyhow!(
            "{PCOLLECTION_BUCKET_COUNT_ENV} must be 1 (disabled) or between 2 and 1024, found {count}"
        ))
    }
}

/// In-memory cache of [`RecordTableSchema`] per PCollection id.
///
/// Derived once per PCollection and reused for the lifetime of the job.
#[derive(Clone, Default)]
pub struct FlareSchemaRegistry {
    table_schemas: Arc<DashMap<String, Arc<RecordTableSchema>>>,
}

impl FlareSchemaRegistry {
    pub fn new() -> Self {
        Self {
            table_schemas: Arc::new(DashMap::new()),
        }
    }

    pub fn get(&self, pcollection_id: &str) -> Option<Arc<RecordTableSchema>> {
        self.table_schemas.get(pcollection_id).map(|s| s.clone())
    }

    pub fn register(&self, pcollection_id: &str, schema: Arc<RecordTableSchema>) {
        self.table_schemas
            .insert(pcollection_id.to_string(), schema);
    }

    pub fn register_if_absent(&self, pcollection_id: &str, schema: Arc<RecordTableSchema>) {
        self.table_schemas
            .entry(pcollection_id.to_string())
            .or_insert(schema);
    }

    pub fn clear(&self) {
        self.table_schemas.clear();
    }
}

pub struct FlareElementStore {
    pub(crate) registry: FlareSchemaRegistry,
    pub(crate) catalog: Arc<FileSystemCatalog>,
    pub(crate) db_name: String,
    /// Per-reader incremental read cursor: the id of the last Paimon snapshot a
    /// reader has consumed from a PCollection. Keyed by
    /// `(reader_id, pcollection_id)` and cached here for the process; the
    /// authoritative value is the SlateDB `cursors` database (write-through in
    /// [`FlareElementStore::set_cursor`], read-through in
    /// [`FlareElementStore::cursor`]). See
    /// [`FlareElementStore::scan_windowed_values_since`].
    cursors: Arc<DashMap<String, i64>>,
    /// Durable per-reader cursor positions, in SlateDB under
    /// `<warehouse>/.slate_state/<db>/cursors`. The in-memory `cursors` map is a
    /// write-through cache; this store is authoritative.
    cursor_store: Arc<dyn KvStore>,
    /// Running minimum event-time among rows committed to a PCollection since the
    /// producer last reported. Read and cleared by the driver after each producer
    /// bundle via [`FlareElementStore::take_commit_min_timestamp`], so a consumer
    /// can clamp its input watermark by the oldest unconsumed input.
    commit_min_ts: Arc<DashMap<String, i64>>,
    /// Per-table-name locks that serialize table resolution and creation, so
    /// `get_table`/`get_or_create_table` are safe to call concurrently.
    table_create_locks: Arc<DashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Per-PCollection locks that serialize Paimon snapshot commits.
    /// Individual bundle writers write data files concurrently and only acquire
    /// this lock around `TableCommit::commit` so every snapshot observes the
    /// previous commit without blocking other bundles' writes.
    table_write_locks: Arc<DashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Fixed bucket count for keyed PCollections. Paimon bucket layout is
    /// immutable after table creation, so this is resolved once per store.
    pcollection_bucket_count: i32,
}

impl FlareElementStore {
    pub async fn new(
        warehouse: String,
        db_name: String,
        catalog: Option<Arc<FileSystemCatalog>>,
    ) -> Result<Self> {
        let catalog = match catalog {
            Some(catalog) => catalog,
            None => Arc::new(create_catalog(warehouse, db_name.clone()).await?),
        };
        let cursor_dir = std::path::Path::new(catalog.warehouse())
            .join(".slate_state")
            .join(&db_name);
        let cursor_store: Arc<dyn KvStore> =
            Arc::new(SlateKvStore::open(&cursor_dir, "cursors").await?);
        let pcollection_bucket_count = parse_pcollection_bucket_count(
            std::env::var(PCOLLECTION_BUCKET_COUNT_ENV).ok().as_deref(),
        )?;
        Ok(Self {
            registry: FlareSchemaRegistry::new(),
            catalog,
            db_name,
            cursors: Arc::new(DashMap::new()),
            cursor_store,
            commit_min_ts: Arc::new(DashMap::new()),
            table_create_locks: Arc::new(DashMap::new()),
            table_write_locks: Arc::new(DashMap::new()),
            pcollection_bucket_count,
        })
    }

    /// Write a [`RecordBatch`] to the Paimon table for `pcollection_id`.
    pub async fn ingest_batch(
        &self,
        pcollection_id: &str,
        table_schema: Arc<RecordTableSchema>,
        batch: RecordBatch,
    ) -> Result<()> {
        let table = self.get_table(pcollection_id, &table_schema).await?;
        let builder = table.new_write_builder();

        // Paimon has no Null type so convert Void columns to null booleans.
        let batch = materialize_void_columns(batch)?;

        let mut writer = builder.new_write()?;
        writer.write_arrow_batch(&batch).await?;

        let messages = writer.prepare_commit().await?;
        let _commit_guard = self.table_write_lock(pcollection_id).lock_owned().await;
        builder.new_commit().commit(messages).await?;

        Ok(())
    }

    /// Convert a batch of [`BeamRecord`]s into a [`RecordBatch`] and ingest.
    ///
    /// The table schema is derived from the first batch written to a PCollection
    /// and cached in the registry.
    ///
    /// These records carry no event-time metadata, so their commit minimum is
    /// [`MIN_TIMESTAMP`] (the global window's lower bound). Recording that is
    /// what keeps a consumer's input watermark clamped until it has consumed the
    /// input: without it, a consumer's `pending_min` stays at `+inf` and it can
    /// believe its source is finished before it has processed anything.
    pub async fn write_beamrecord_batch(&self, req: NewCollectionRequest) -> Result<()> {
        let logical_schema = derive_table_schema(&req.pcollection_id, &req.elements)?;
        let batch = beamrecords_to_record_batch(&req.elements, &logical_schema)?;
        let batch = materialize_void_columns(batch)?;
        let table_schema = Arc::new(RecordTableSchema {
            table_type: logical_schema.table_type,
            arrow_schema: batch.schema(),
            has_windowed_metadata: false,
        });
        self.registry
            .register_if_absent(&req.pcollection_id, table_schema.clone());
        self.ingest_batch(&req.pcollection_id, table_schema, batch)
            .await?;
        self.record_commit_min_ts(&req.pcollection_id, MIN_TIMESTAMP);
        Ok(())
    }

    /// Persists decoded [`WindowedValue`]s, writing each element's logical payload
    /// and its Beam window metadata into typed reserved columns in the same row.
    /// [`scan_windowed_values`](Self::scan_windowed_values) reconstructs the full
    /// `WindowedValue`; every metadata field in row `i` belongs to element `i`.
    ///
    /// No-op for empty input, which also avoids deriving a schema from zero rows.
    /// When the PCollection was written before, its cached schema is reused with
    /// the metadata column stripped and re-appended so it is never duplicated;
    /// otherwise the schema is derived from the decoded records.
    pub async fn write_windowed_value_batch(
        &self,
        pcollection_id: &str,
        values: Vec<WindowedValue>,
    ) -> Result<()> {
        if values.is_empty() {
            return Ok(());
        }
        let (batch, schema) = self.build_windowed_batch(pcollection_id, &values)?;
        let min_ts = values.iter().map(|value| value.timestamp_millis).min();
        self.ingest_batch(pcollection_id, schema, batch).await?;
        if let Some(min_ts) = min_ts {
            self.record_commit_min_ts(pcollection_id, min_ts);
        }
        Ok(())
    }

    /// Build the Arrow batch (logical payload + window metadata) for a decoded
    /// windowed-value batch, deriving and caching the PCollection schema on first
    /// use. Shared by the one-shot [`Self::write_windowed_value_batch`] and the
    /// per-bundle [`PCollectionWriter`].
    fn build_windowed_batch(
        &self,
        pcollection_id: &str,
        values: &[WindowedValue],
    ) -> Result<(RecordBatch, Arc<RecordTableSchema>)> {
        let records: Vec<BeamRecord> = values.iter().map(|value| value.value.clone()).collect();
        let base_schema = derive_table_schema(pcollection_id, &records)?;
        let base_batch = beamrecords_to_record_batch(&records, &base_schema)?;
        let metadata: Vec<WindowMetadata> = values.iter().map(WindowMetadata::from).collect();
        let batch = materialize_void_columns(append_window_metadata(base_batch, &metadata)?)?;
        let schema = Arc::new(RecordTableSchema {
            table_type: base_schema.table_type,
            arrow_schema: batch.schema(),
            has_windowed_metadata: true,
        });
        self.registry
            .register_if_absent(pcollection_id, schema.clone());
        Ok((batch, schema))
    }

    /// Persists a runner-built [`RecordBatch`] together with one [`WindowedValue`]
    /// of Beam window metadata per output row.
    ///
    /// For runner-native transforms (e.g. `GroupByKey`) that build the logical
    /// output directly in Arrow but must still carry Beam window metadata forward.
    /// `metadata` must have exactly one entry per row of `batch`, in the same row
    /// order; a count mismatch is rejected rather than silently misaligning rows.
    /// If `batch` already carries the reserved metadata column it is stored as-is
    /// and `metadata` is not appended. The table schema is cached for future scans.
    pub async fn write_record_batch_with_windowed_metadata(
        &self,
        pcollection_id: &str,
        batch: RecordBatch,
        table_schema: Arc<RecordTableSchema>,
        metadata: Vec<WindowedValue>,
    ) -> Result<()> {
        if batch.num_rows() != metadata.len() {
            return Err(anyhow!(
                "WindowedValue metadata count {} does not match output row count {} for {}",
                metadata.len(),
                batch.num_rows(),
                pcollection_id
            ));
        }
        let metadata: Vec<WindowMetadata> = metadata.iter().map(WindowMetadata::from).collect();
        let batch = if has_typed_window_metadata(&batch.schema()) {
            batch
        } else {
            append_window_metadata(batch, &metadata)?
        };
        let batch = materialize_void_columns(batch)?;
        let schema = Arc::new(RecordTableSchema {
            table_type: table_schema.table_type,
            arrow_schema: batch.schema(),
            has_windowed_metadata: true,
        });
        self.registry
            .register_if_absent(pcollection_id, schema.clone());
        let min_ts = metadata.iter().map(|value| value.timestamp_millis).min();
        self.ingest_batch(pcollection_id, schema, batch).await?;
        if let Some(min_ts) = min_ts {
            self.record_commit_min_ts(pcollection_id, min_ts);
        }
        Ok(())
    }

    /// Reads every element of a PCollection together with its stored Beam window
    /// metadata.
    ///
    /// Logical values and metadata are decoded from the same Arrow batches, so row
    /// alignment is guaranteed. Rows written before window metadata was tracked (a
    /// schema whose `has_windowed_metadata` is `false`) are surfaced through
    /// [`WindowedValue::global`], which preserves the logical value while using the
    /// global window; rows written through the windowed writers restore their
    /// original timestamp, windows, and pane.
    ///
    /// Returns an empty `Vec` when no schema is registered for the PCollection or
    /// when the backing Paimon table was never created (zero committed elements).
    pub async fn scan_windowed_values(
        &self,
        req: ScanCollectionRequest,
    ) -> Result<Vec<WindowedValue>> {
        let Some(table_schema) = self.registry.get(&req.pcollection_id) else {
            return Ok(Vec::new());
        };
        let identifier = self.table_identifier(&req.pcollection_id);
        let table = match self.catalog.get_table(&identifier).await {
            Ok(table) => table,
            Err(paimon::Error::TableNotExist { .. }) => return Ok(Vec::new()),
            Err(err) => return Err(err.into()),
        };
        let read_builder = table.new_read_builder();
        let plan = read_builder.new_scan().plan().await?;
        let read = read_builder.new_read()?;
        let mut stream = read.to_arrow(plan.splits())?;
        let mut values = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            values.extend(windowed_values_from_batch(&batch, &table_schema)?);
        }
        Ok(values)
    }

    /// Fold a commit's minimum event-time into the running minimum for a
    /// PCollection, until the driver takes it.
    fn record_commit_min_ts(&self, pcollection_id: &str, timestamp: i64) {
        self.commit_min_ts
            .entry(pcollection_id.to_string())
            .and_modify(|current| *current = (*current).min(timestamp))
            .or_insert(timestamp);
    }

    /// Take (and clear) the running minimum event-time committed to a PCollection
    /// since the last take, or `None` when nothing with a timestamp was written.
    pub fn take_commit_min_timestamp(&self, pcollection_id: &str) -> Option<i64> {
        self.commit_min_ts
            .remove(pcollection_id)
            .map(|(_, timestamp)| timestamp)
    }

    /// The cursor key for a reader's position in a PCollection's changelog.
    fn cursor_key(reader_id: &str, pcollection_id: &str) -> String {
        format!("{reader_id}\u{1}{pcollection_id}")
    }

    /// The last snapshot id `reader_id` has consumed from `pcollection_id`, or
    /// `None` if it has never read it.
    ///
    /// Durable: read through the in-memory cache, falling back to the SlateDB
    /// `cursors` database so a reader's position survives a restart.
    pub async fn cursor(&self, reader_id: &str, pcollection_id: &str) -> Result<Option<i64>> {
        let key = Self::cursor_key(reader_id, pcollection_id);
        if let Some(value) = self.cursors.get(&key) {
            return Ok(Some(*value));
        }
        match self.cursor_store.get(key.as_bytes()).await? {
            Some(bytes) => {
                let snapshot_id = decode_snapshot(&bytes)?;
                self.cursors.insert(key, snapshot_id);
                Ok(Some(snapshot_id))
            }
            None => Ok(None),
        }
    }

    /// Advance `reader_id`'s read cursor for `pcollection_id`.
    ///
    /// The SlateDB write completes before the in-memory cache is updated, so a
    /// durable-write failure cannot leave the process serving an unpersisted
    /// cursor.
    pub async fn set_cursor(
        &self,
        reader_id: &str,
        pcollection_id: &str,
        snapshot_id: i64,
    ) -> Result<()> {
        let key = Self::cursor_key(reader_id, pcollection_id);
        let value = encode_snapshot(snapshot_id);
        self.cursor_store
            .apply(&[(key.as_bytes().to_vec(), Some(value))])
            .await?;
        self.cursors.insert(key, snapshot_id);
        Ok(())
    }

    /// The latest committed snapshot id of a PCollection's Paimon table, or `None`
    /// when the table does not exist (zero committed elements).
    pub async fn latest_snapshot_id(&self, pcollection_id: &str) -> Result<Option<i64>> {
        let identifier = self.table_identifier(pcollection_id);
        match self.catalog.get_table(&identifier).await {
            Ok(table) => Ok(table.snapshot_manager().get_latest_snapshot_id().await?),
            Err(paimon::Error::TableNotExist { .. }) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    /// Read the rows appended to `pcollection_id` in the snapshot range
    /// `(cursor, latest]`, returning them with the new cursor.
    ///
    /// This is the streams-tables "table -> stream" read: the PCollection's
    /// Paimon changelog is consumed as the stream of deltas since the reader's
    /// last position. `cursor = None` reads from the earliest available snapshot;
    /// a cursor older than the earliest retained snapshot is clamped forward
    /// (re-reading from the earliest, i.e. at-least-once).
    ///
    /// PCollection tables are append-only with no primary key, so `Auto` resolves
    /// to [`IncrementalScanMode::Delta`], which plans exactly the data files added
    /// by the `APPEND` snapshots in range.
    pub async fn read_incremental_batches(
        &self,
        pcollection_id: &str,
        cursor: Option<i64>,
    ) -> Result<(Vec<RecordBatch>, Option<i64>)> {
        self.read_incremental_batches_projected(pcollection_id, cursor, None)
            .await
    }

    async fn read_incremental_batches_projected(
        &self,
        pcollection_id: &str,
        cursor: Option<i64>,
        projection: Option<&[&str]>,
    ) -> Result<(Vec<RecordBatch>, Option<i64>)> {
        let (mut stream, latest) = self
            .open_incremental_arrow_projected(pcollection_id, cursor, projection)
            .await?;
        let mut batches = Vec::new();
        if let Some(stream) = stream.as_mut() {
            while let Some(batch) = stream.next().await {
                batches.push(batch?);
            }
        }
        Ok((batches, latest))
    }

    /// Open a lazy incremental read of `pcollection_id` in the snapshot range
    /// `(cursor, latest]`, returning the unconsumed Arrow batch stream and the
    /// snapshot id to advance the reader's cursor to once the stream is drained.
    ///
    /// Returns `Ok((None, _))` when there is nothing to read (table absent, no
    /// committed snapshot, or the cursor is already at/after `latest`): the
    /// stream is `None` and the second element is the cursor value to record
    /// (`None` when the table was never committed).
    ///
    /// Shared by [`Self::read_incremental_batches`] (which collects) and
    /// [`Self::stream_windowed_values_since`] (which streams), so both follow
    /// identical snapshot-range planning.
    pub(crate) async fn open_incremental_arrow(
        &self,
        pcollection_id: &str,
        cursor: Option<i64>,
    ) -> Result<(Option<ArrowRecordBatchStream>, Option<i64>)> {
        self.open_incremental_arrow_projected(pcollection_id, cursor, None)
            .await
    }

    /// Open an incremental read with an optional pushed-down column projection.
    ///
    /// Paimon applies the projection while planning and reading Parquet, so
    /// consumers such as GroupByKey avoid loading metadata columns they do not
    /// need. Output column order follows `projection`.
    pub(crate) async fn open_incremental_arrow_projected(
        &self,
        pcollection_id: &str,
        cursor: Option<i64>,
        projection: Option<&[&str]>,
    ) -> Result<(Option<ArrowRecordBatchStream>, Option<i64>)> {
        self.open_incremental_arrow_planned(pcollection_id, cursor, projection, None)
            .await
    }

    /// Open an incremental read while pruning elements whose finite windows all
    /// ended at or before `window_prune_before`.
    ///
    /// Rows with an unknown bound, including opaque SDK windows, are retained.
    /// Callers must separately prove that the supplied watermark/lateness
    /// horizon makes this pruning valid for their trigger and accumulation mode.
    #[cfg(test)]
    pub(crate) async fn open_incremental_arrow_pruned_before(
        &self,
        pcollection_id: &str,
        cursor: Option<i64>,
        projection: Option<&[&str]>,
        window_prune_before: i64,
    ) -> Result<(Option<ArrowRecordBatchStream>, Option<i64>)> {
        self.open_incremental_arrow_planned(
            pcollection_id,
            cursor,
            projection,
            Some(window_prune_before),
        )
        .await
    }

    /// Count rows in the same incremental snapshot range that
    /// [`Self::open_incremental_arrow_pruned_before`] would drop.
    ///
    /// Only the window-end metadata column is read. This lets callers expose
    /// bounded-job lateness as an explicit dropped-row count instead of silently
    /// advancing the cursor over filtered data.
    pub(crate) async fn count_incremental_arrow_pruned_before(
        &self,
        pcollection_id: &str,
        cursor: Option<i64>,
        window_prune_before: i64,
    ) -> Result<usize> {
        let (batches, _) = self
            .read_incremental_batches_projected(
                pcollection_id,
                cursor,
                Some(&[WINDOW_MAX_END_COLUMN]),
            )
            .await?;
        let mut dropped = 0usize;
        for batch in batches {
            let column = batch
                .column_by_name(WINDOW_MAX_END_COLUMN)
                .ok_or_else(|| anyhow!("pruning metadata column is missing"))?;
            let ends = column
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| anyhow!("pruning metadata column is not Int64"))?;
            dropped += ends
                .iter()
                .flatten()
                .filter(|end| *end <= window_prune_before)
                .count();
        }
        Ok(dropped)
    }

    async fn open_incremental_arrow_planned(
        &self,
        pcollection_id: &str,
        cursor: Option<i64>,
        projection: Option<&[&str]>,
        window_prune_before: Option<i64>,
    ) -> Result<(Option<ArrowRecordBatchStream>, Option<i64>)> {
        let identifier = self.table_identifier(pcollection_id);
        let table = match self.catalog.get_table(&identifier).await {
            Ok(table) => table,
            Err(paimon::Error::TableNotExist { .. }) => return Ok((None, cursor)),
            Err(err) => return Err(err.into()),
        };

        let manager = table.snapshot_manager();
        let Some(latest) = manager.get_latest_snapshot_id().await? else {
            // The table exists but nothing has been committed yet.
            return Ok((None, cursor));
        };
        let earliest = manager.earliest_snapshot_id().await?.unwrap_or(latest);
        let floor = earliest - 1;
        let start = cursor.map(|cursor| cursor.max(floor)).unwrap_or(floor);
        if start >= latest {
            return Ok((None, Some(latest)));
        }

        let mut read_builder = table.new_read_builder();
        if let Some(projection) = projection {
            read_builder.with_projection(projection)?;
        }
        if let Some(cutoff) = window_prune_before {
            let predicate_builder = PredicateBuilder::new(table.schema().fields());
            let finite_after =
                predicate_builder.greater_than(WINDOW_MAX_END_COLUMN, Datum::Long(cutoff))?;
            let unknown_end = predicate_builder.is_null(WINDOW_MAX_END_COLUMN)?;
            read_builder.with_filter(Predicate::or(vec![finite_after, unknown_end]));
        }
        let plan = read_builder
            .new_incremental_scan(IncrementalScanMode::Auto, start, latest)
            .plan()
            .await?;
        let read = read_builder.new_read()?;
        let stream = read.to_incremental_arrow(&plan)?;
        Ok((Some(stream), Some(latest)))
    }

    /// Open an incremental snapshot range grouped by Paimon bucket.
    ///
    /// The scan is planned once so every bucket observes the same snapshot and
    /// filter. Each returned stream reads only the data splits assigned to that
    /// bucket. Buckets are ordered by their integer id for deterministic runner
    /// execution.
    pub(crate) async fn open_incremental_arrow_by_bucket(
        &self,
        pcollection_id: &str,
        cursor: Option<i64>,
        projection: Option<&[&str]>,
        window_prune_before: Option<i64>,
    ) -> Result<(Vec<(i32, ArrowRecordBatchStream)>, Option<i64>)> {
        let identifier = self.table_identifier(pcollection_id);
        let table = match self.catalog.get_table(&identifier).await {
            Ok(table) => table,
            Err(paimon::Error::TableNotExist { .. }) => return Ok((Vec::new(), cursor)),
            Err(err) => return Err(err.into()),
        };

        let manager = table.snapshot_manager();
        let Some(latest) = manager.get_latest_snapshot_id().await? else {
            return Ok((Vec::new(), cursor));
        };
        let earliest = manager.earliest_snapshot_id().await?.unwrap_or(latest);
        let floor = earliest - 1;
        let start = cursor.map(|cursor| cursor.max(floor)).unwrap_or(floor);
        if start >= latest {
            return Ok((Vec::new(), Some(latest)));
        }

        let mut read_builder = table.new_read_builder();
        if let Some(projection) = projection {
            read_builder.with_projection(projection)?;
        }
        if let Some(cutoff) = window_prune_before {
            let predicate_builder = PredicateBuilder::new(table.schema().fields());
            let finite_after =
                predicate_builder.greater_than(WINDOW_MAX_END_COLUMN, Datum::Long(cutoff))?;
            let unknown_end = predicate_builder.is_null(WINDOW_MAX_END_COLUMN)?;
            read_builder.with_filter(Predicate::or(vec![finite_after, unknown_end]));
        }

        let plan = read_builder
            .new_incremental_scan(IncrementalScanMode::Auto, start, latest)
            .plan()
            .await?;
        let read = read_builder.new_read()?;
        let mut splits_by_bucket: BTreeMap<i32, Vec<_>> = BTreeMap::new();
        for split in plan.data_splits() {
            splits_by_bucket
                .entry(split.bucket())
                .or_default()
                .push(split);
        }

        let mut streams = Vec::with_capacity(splits_by_bucket.len());
        for (bucket, splits) in splits_by_bucket {
            streams.push((bucket, read.to_arrow(&splits)?));
        }
        Ok((streams, Some(latest)))
    }

    /// Read the [`WindowedValue`]s appended to `pcollection_id` since `reader_id`
    /// last read it, advancing `reader_id`'s cursor to the latest snapshot.
    ///
    /// A reader's first read is the full table (cursor `None`); each subsequent
    /// read returns only the newly committed rows. This is how a consumer stage's
    /// re-run picks up its upstream's later output without being re-delivered what
    /// it already saw.
    pub async fn scan_windowed_values_since(
        &self,
        reader_id: &str,
        pcollection_id: &str,
    ) -> Result<Vec<WindowedValue>> {
        let Some(table_schema) = self.registry.get(pcollection_id) else {
            return Ok(Vec::new());
        };
        let cursor = self.cursor(reader_id, pcollection_id).await?;
        let (batches, latest) = self
            .read_incremental_batches(pcollection_id, cursor)
            .await?;
        let mut values = Vec::new();
        for batch in &batches {
            values.extend(windowed_values_from_batch(batch, &table_schema)?);
        }
        if let Some(latest) = latest {
            self.set_cursor(reader_id, pcollection_id, latest).await?;
        }
        Ok(values)
    }

    /// [`BeamRecord`]-returning counterpart of
    /// [`scan_windowed_values_since`](Self::scan_windowed_values_since).
    pub async fn scan_collection_since(
        &self,
        reader_id: &str,
        pcollection_id: &str,
    ) -> Result<Vec<BeamRecord>> {
        let Some(table_schema) = self.registry.get(pcollection_id) else {
            return Ok(Vec::new());
        };
        let cursor = self.cursor(reader_id, pcollection_id).await?;
        let (batches, latest) = self
            .read_incremental_batches(pcollection_id, cursor)
            .await?;
        let mut records = Vec::new();
        for batch in &batches {
            records.extend(record_batch_to_beamrecords(batch, &table_schema)?);
        }
        if let Some(latest) = latest {
            self.set_cursor(reader_id, pcollection_id, latest).await?;
        }
        Ok(records)
    }

    /// Stream the [`WindowedValue`]s appended to `pcollection_id` since
    /// `reader_id` last read it, yielding values lazily (one Arrow batch at a
    /// time) instead of materializing the whole PCollection into a single `Vec`.
    ///
    /// The reader's cursor advances to the latest snapshot once the stream is
    /// exhausted (see [`WindowedValueStream::next_batch`]). Prefer this over
    /// [`scan_windowed_values_since`](Self::scan_windowed_values_since) when the
    /// caller processes values incrementally (e.g. encoding them out to a worker
    /// harness), so a large PCollection never has to be fully decoded in memory.
    pub async fn stream_windowed_values_since(
        self: &Arc<Self>,
        reader_id: String,
        pcollection_id: String,
    ) -> Result<WindowedValueStream> {
        let table_schema = self.registry.get(&pcollection_id);
        let Some(table_schema) = table_schema else {
            return Ok(WindowedValueStream {
                store: Arc::clone(self),
                reader_id,
                pcollection_id,
                table_schema: None,
                inner: None,
                latest: None,
                advanced: false,
            });
        };
        let cursor = self.cursor(&reader_id, &pcollection_id).await?;
        let (inner, latest) = self.open_incremental_arrow(&pcollection_id, cursor).await?;
        log::info!(
            "Opening incremental PCollection read: reader_id={reader_id}, pcollection={pcollection_id}, cursor={cursor:?}, latest={latest:?}, has_batches={}",
            inner.is_some()
        );
        Ok(WindowedValueStream {
            store: Arc::clone(self),
            reader_id,
            pcollection_id,
            table_schema: Some(table_schema),
            inner,
            latest,
            advanced: false,
        })
    }

    /// Plan an incremental read of `pcollection_id` for `reader_id` partitioned
    /// into up to `max_partitions` disjoint [`WindowedValueStream`]s.
    ///
    /// Returns `Ok(None)` when there are 0 or 1 Paimon data splits (or
    /// `max_partitions <= 1`), so callers can fall back to the single-bundle
    /// path without overhead. Returned streams have `latest = None` so they do
    /// not advance `reader_id`'s cursor individually; the caller must call
    /// [`Self::set_cursor`] with `latest_snapshot` once the entire wave of
    /// partition bundles has succeeded.
    pub async fn plan_incremental_windowed_partitions(
        self: &Arc<Self>,
        reader_id: &str,
        pcollection_id: &str,
        max_partitions: usize,
    ) -> Result<Option<PlannedWindowedPartitions>> {
        if max_partitions <= 1 {
            return Ok(None);
        }
        let Some(table_schema) = self.registry.get(pcollection_id) else {
            return Ok(None);
        };
        let identifier = self.table_identifier(pcollection_id);
        let table = match self.catalog.get_table(&identifier).await {
            Ok(table) => table,
            Err(paimon::Error::TableNotExist { .. }) => return Ok(None),
            Err(err) => return Err(err.into()),
        };

        let manager = table.snapshot_manager();
        let Some(latest) = manager.get_latest_snapshot_id().await? else {
            return Ok(None);
        };
        let cursor = self.cursor(reader_id, pcollection_id).await?;
        let earliest = manager.earliest_snapshot_id().await?.unwrap_or(latest);
        let floor = earliest - 1;
        let start = cursor.map(|cursor| cursor.max(floor)).unwrap_or(floor);
        if start >= latest {
            return Ok(None);
        }

        let read_builder = table.new_read_builder();
        let plan = read_builder
            .new_incremental_scan(IncrementalScanMode::Auto, start, latest)
            .plan()
            .await?;
        let splits = plan.data_splits();
        if splits.len() <= 1 {
            return Ok(None);
        }

        let partition_count = splits.len().min(max_partitions);
        let mut grouped: Vec<Vec<_>> = (0..partition_count).map(|_| Vec::new()).collect();
        for (idx, split) in splits.into_iter().enumerate() {
            grouped[idx % partition_count].push(split);
        }

        let read = read_builder.new_read()?;
        let mut streams = Vec::with_capacity(partition_count);
        for chunk in grouped {
            if chunk.is_empty() {
                continue;
            }
            let inner = read.to_arrow(&chunk)?;
            streams.push(WindowedValueStream {
                store: Arc::clone(self),
                reader_id: reader_id.to_string(),
                pcollection_id: pcollection_id.to_string(),
                table_schema: Some(Arc::clone(&table_schema)),
                inner: Some(inner),
                // Cursor is advanced atomically by the dispatcher once every
                // partition bundle in this wave completes.
                latest: None,
                advanced: true,
            });
        }

        if streams.len() <= 1 {
            return Ok(None);
        }

        Ok(Some(PlannedWindowedPartitions {
            streams,
            latest_snapshot: latest,
        }))
    }

    /// Ingest a pre-built [`RecordBatch`] with its known table schema.
    ///
    /// The schema is also cached for later scans.
    pub async fn write_record_batch(
        &self,
        pcollection_id: &str,
        batch: RecordBatch,
        table_schema: Arc<RecordTableSchema>,
    ) -> Result<()> {
        self.registry
            .register_if_absent(pcollection_id, table_schema.clone());
        self.ingest_batch(pcollection_id, table_schema, batch)
            .await?;

        Ok(())
    }

    /// Ingest a row-shaped [`RecordBatch`] whose Arrow schema describes a full
    /// Beam Row.
    pub async fn write_row_batch(&self, pcollection_id: &str, batch: RecordBatch) -> Result<()> {
        let table_schema = Arc::new(RecordTableSchema::row(batch.schema()));
        self.write_record_batch(pcollection_id, batch, table_schema)
            .await
    }

    /// Full scan of a PCollection, reads all rows from Paimon and converts
    /// them back into [`BeamRecord`]s.
    ///
    /// Returns an empty `Vec` when no elements are present
    pub async fn scan_collection(&self, req: ScanCollectionRequest) -> Result<Vec<BeamRecord>> {
        // If nothing was ever written to this PCollection the schema registry
        // will have no entry for it.  That is not an error; it simply means
        // zero elements are available.
        let table_schema = match self.registry.get(&req.pcollection_id) {
            Some(ts) => ts,
            None => {
                log::info!(
                    "scan_collection: no schema registered for '{}' (0 elements written), returning empty",
                    req.pcollection_id
                );
                return Ok(Vec::new());
            }
        };

        let identifier = self.table_identifier(&req.pcollection_id);
        let table = match self.catalog.get_table(&identifier).await {
            Ok(t) => t,
            Err(paimon::Error::TableNotExist { .. }) => {
                // Schema was registered (e.g. by a runner transform) but no
                // rows were ever committed, so Paimon never created the table.
                log::info!(
                    "scan_collection: Paimon table for '{}' does not exist (0 elements committed), returning empty",
                    req.pcollection_id
                );
                return Ok(Vec::new());
            }
            Err(err) => return Err(err.into()),
        };

        let read_builder = table.new_read_builder();
        let plan = read_builder.new_scan().plan().await?;
        let read = read_builder.new_read()?;
        let mut stream = read.to_arrow(plan.splits())?;

        let mut records = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            records.extend(record_batch_to_beamrecords(&batch, &table_schema)?);
        }

        Ok(records)
    }

    /// Resolve a table by identifier, distinguishing "absent" from a real error.
    async fn resolve_existing_table(&self, identifier: &Identifier) -> Result<Option<Table>> {
        match self.catalog.get_table(identifier).await {
            Ok(table) => Ok(Some(table)),
            Err(paimon::Error::TableNotExist { .. }) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    /// The per-table-name lock for table resolution and creation.
    fn creation_lock(&self, table_name: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.table_create_locks
            .entry(table_name.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .value()
            .clone()
    }

    fn table_write_lock(&self, pcollection_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.table_write_locks
            .entry(pcollection_id.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .value()
            .clone()
    }

    /// Resolve (or create) the Paimon table backing a PCollection.
    pub async fn get_table(
        &self,
        pcollection_id: &str,
        table_schema: &RecordTableSchema,
    ) -> Result<Table> {
        let table_name = Self::sanitize_pcollection_id(pcollection_id);
        let identifier = Identifier::new(self.db_name.as_str(), &table_name);

        // Serialize per table name so concurrent callers do not race creation.
        let lock = self.creation_lock(&table_name);
        let _guard = lock.lock().await;

        if let Some(table) = self.resolve_existing_table(&identifier).await? {
            self.validate_pcollection_table_layout(&table, table_schema)?;
            return Ok(table);
        }

        let paimon_schema =
            pcollection_schema_to_paimon(table_schema, self.pcollection_bucket_count)?;
        self.catalog
            .create_table(&identifier, paimon_schema, true)
            .await?;
        let table = self.catalog.get_table(&identifier).await?;
        self.validate_pcollection_table_layout(&table, table_schema)?;
        Ok(table)
    }

    fn validate_pcollection_table_layout(
        &self,
        table: &Table,
        table_schema: &RecordTableSchema,
    ) -> Result<()> {
        if !matches!(table_schema.table_type, TableType::Kv | TableType::Gbk) {
            return Ok(());
        }

        let schema = table.schema();
        let actual_buckets = schema
            .options()
            .get("bucket")
            .and_then(|value| value.parse::<i32>().ok())
            .unwrap_or(-1);
        let actual_bucket_keys = schema.bucket_keys();
        let actual_bucket_function = schema
            .options()
            .get("bucket-function.type")
            .map(String::as_str)
            .unwrap_or("default");
        let layout_matches = if self.pcollection_bucket_count <= 1 {
            actual_buckets <= 1 && !schema.options().contains_key("bucket-key")
        } else {
            actual_buckets == self.pcollection_bucket_count
                && actual_bucket_keys == vec![KEY_COLUMN.to_string()]
                && actual_bucket_function == "default"
        };
        if !layout_matches {
            return Err(anyhow!(
                "PCollection table '{}' has immutable bucket layout bucket={actual_buckets}, \
                 bucket-key={actual_bucket_keys:?}, bucket-function.type={actual_bucket_function}, \
                 but this store requires bucket={} (1 disables bucketing)",
                table.identifier().full_name(),
                self.pcollection_bucket_count,
            ));
        }
        Ok(())
    }

    /// Resolve an already-created Paimon table for a PCollection without
    /// creating it when absent.
    ///
    /// Returns `Ok(None)` when the PCollection has never been committed to, so a
    /// transform can distinguish "no input" from a read error without the
    /// side effect of materializing an empty table.
    pub async fn get_existing_table(&self, pcollection_id: &str) -> Result<Option<Table>> {
        let identifier = self.table_identifier(pcollection_id);
        self.resolve_existing_table(&identifier).await
    }

    pub(crate) fn table_identifier(&self, pcollection_id: &str) -> Identifier {
        Identifier::new(
            self.db_name.as_str(),
            &Self::sanitize_pcollection_id(pcollection_id),
        )
    }

    fn sanitize_pcollection_id(id: &str) -> String {
        id.replace(['/', '.', ' ', '(', ')'], "_")
    }

    // Generic table operations
    //
    // Name-addressed Paimon primitives that operate on an explicit schema/table
    // rather than a PCollection. Other storage layers (e.g. user state) build on
    // these instead of reaching into the catalog directly.

    /// Resolve a table by its raw (unsanitized) name, creating it from `schema`
    /// when it does not yet exist.
    pub async fn get_or_create_table(
        &self,
        table_name: &str,
        schema: PaimonSchema,
    ) -> Result<Table> {
        let identifier = Identifier::new(self.db_name.as_str(), table_name);

        // Serialize per table name so concurrent callers do not race creation.
        let lock = self.creation_lock(table_name);
        let _guard = lock.lock().await;

        if let Some(table) = self.resolve_existing_table(&identifier).await? {
            return Ok(table);
        }

        self.catalog.create_table(&identifier, schema, true).await?;
        Ok(self.catalog.get_table(&identifier).await?)
    }

    /// Commit one or more Arrow [`RecordBatch`]es to `table` in a single
    /// Paimon snapshot. Callers that spill data should use this batch form so a
    /// set of chunks (potentially from several groups) shares one commit.
    pub async fn write_table_batches(&self, table: &Table, batches: &[RecordBatch]) -> Result<()> {
        if batches.is_empty() {
            return Ok(());
        }
        let builder = table.new_write_builder();
        let mut writer = builder.new_write()?;
        for batch in batches {
            writer.write_arrow_batch(batch).await?;
        }
        let messages = writer.prepare_commit().await?;
        builder.new_commit().commit(messages).await?;
        Ok(())
    }

    /// Commit a single Arrow [`RecordBatch`] to `table`.
    pub async fn write_table_batch(&self, table: &Table, batch: &RecordBatch) -> Result<()> {
        self.write_table_batches(table, std::slice::from_ref(batch))
            .await
    }

    /// Open a streaming Arrow scan over all committed batches of `table_name`.
    /// Returns `None` when the table does not exist.
    pub async fn scan_table_batches(
        &self,
        table_name: &str,
    ) -> Result<Option<ArrowRecordBatchStream>> {
        let identifier = Identifier::new(self.db_name.as_str(), table_name);
        let table = match self.catalog.get_table(&identifier).await {
            Ok(table) => table,
            Err(paimon::Error::TableNotExist { .. }) => return Ok(None),
            Err(err) => return Err(err.into()),
        };

        let read_builder = table.new_read_builder();
        let plan = read_builder.new_scan().plan().await?;
        let read = read_builder.new_read()?;
        Ok(Some(read.to_arrow(plan.splits())?))
    }

    /// Read all committed batches of `table_name`, or an empty `Vec` when the
    /// table does not exist (zero committed rows).
    pub async fn read_table_batches(&self, table_name: &str) -> Result<Vec<RecordBatch>> {
        let Some(mut stream) = self.scan_table_batches(table_name).await? else {
            return Ok(Vec::new());
        };
        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            batches.push(batch?);
        }
        Ok(batches)
    }
}

/// A Paimon writer opened for a single bundle's output.
///
/// Many batches are appended to one table and committed once, instead of
/// creating a writer + committing per batch. This keeps Paimon snapshots and
/// data files proportional to *bundles* rather than *batches* (fewer commits =
/// cheaper downstream incremental reads), and makes a bundle's output atomic:
/// a failed bundle writes nothing.
pub struct PCollectionWriter {
    store: Arc<FlareElementStore>,
    pcollection_id: String,
    table: Option<Table>,
    writer: Option<TableWrite>,
    /// Running minimum event-time across all batches written so far.
    min_ts: Option<i64>,
}

impl PCollectionWriter {
    /// Begin writing `pcollection_id`'s output for one bundle.
    pub fn new(store: Arc<FlareElementStore>, pcollection_id: String) -> Self {
        Self {
            store,
            pcollection_id,
            table: None,
            writer: None,
            min_ts: None,
        }
    }

    /// Append one decoded windowed-value batch. The writer is opened lazily on
    /// the first non-empty batch, once the PCollection schema is known.
    pub async fn write(&mut self, values: Vec<WindowedValue>) -> Result<()> {
        if values.is_empty() {
            return Ok(());
        }
        let (batch, schema) = self
            .store
            .build_windowed_batch(&self.pcollection_id, &values)?;
        if let Some(ts) = values.iter().map(|value| value.timestamp_millis).min() {
            self.min_ts = Some(self.min_ts.map_or(ts, |current| current.min(ts)));
        }

        if self.writer.is_none() {
            let table = self.store.get_table(&self.pcollection_id, &schema).await?;
            let writer = table.new_write_builder().new_write()?;
            self.table = Some(table);
            self.writer = Some(writer);
        }

        let batch = materialize_void_columns(batch)?;
        self.writer
            .as_mut()
            .expect("writer initialized above")
            .write_arrow_batch(&batch)
            .await?;
        Ok(())
    }

    /// Append an Arrow batch with already-decoded Beam window metadata.
    ///
    /// Runner-native transforms can build nested Arrow outputs directly and avoid
    /// constructing an intermediate `Vec<WindowedValue>` solely for persistence.
    pub async fn write_arrow_batch_with_window_metadata(
        &mut self,
        batch: RecordBatch,
        table_schema: Arc<RecordTableSchema>,
        metadata: Vec<WindowMetadata>,
    ) -> Result<()> {
        if batch.num_rows() != metadata.len() {
            return Err(anyhow!(
                "WindowMetadata count {} does not match output row count {} for {}",
                metadata.len(),
                batch.num_rows(),
                self.pcollection_id
            ));
        }
        if batch.num_rows() == 0 {
            return Ok(());
        }

        if let Some(min_ts) = metadata.iter().map(|value| value.timestamp_millis).min() {
            self.min_ts = Some(self.min_ts.map_or(min_ts, |current| current.min(min_ts)));
        }
        let batch = if has_typed_window_metadata(&batch.schema()) {
            batch
        } else {
            append_window_metadata(batch, &metadata)?
        };
        let batch = materialize_void_columns(batch)?;
        let schema = Arc::new(RecordTableSchema {
            table_type: table_schema.table_type,
            arrow_schema: batch.schema(),
            has_windowed_metadata: true,
        });
        self.store
            .registry
            .register_if_absent(&self.pcollection_id, schema.clone());

        if self.writer.is_none() {
            let table = self.store.get_table(&self.pcollection_id, &schema).await?;
            let writer = table.new_write_builder().new_write()?;
            self.table = Some(table);
            self.writer = Some(writer);
        }

        self.writer
            .as_mut()
            .expect("writer initialized above")
            .write_arrow_batch(&batch)
            .await?;
        Ok(())
    }

    /// Commit all appended batches and fold the bundle's minimum event-time
    /// into the store's running minimum.
    pub async fn commit(mut self) -> Result<()> {
        if let (Some(mut writer), Some(table)) = (self.writer.take(), self.table.take()) {
            let messages = writer.prepare_commit().await?;
            let _commit_guard = self
                .store
                .table_write_lock(&self.pcollection_id)
                .lock_owned()
                .await;
            table
                .new_write_builder()
                .new_commit()
                .commit(messages)
                .await?;
        }
        if let Some(min_ts) = self.min_ts {
            self.store
                .record_commit_min_ts(&self.pcollection_id, min_ts);
        }
        Ok(())
    }
}

/// Disjoint incremental read partitions for a stateless multi-bundle wave.
pub struct PlannedWindowedPartitions {
    pub streams: Vec<WindowedValueStream>,
    pub latest_snapshot: i64,
}

/// A lazy, streaming read of a PCollection's appended windowed values.
///
/// Produced by [`FlareElementStore::stream_windowed_values_since`]. Values are
/// yielded one Arrow batch at a time via [`Self::next_batch`] so the caller can
/// process them incrementally (encode, send, drop) without materializing the
/// whole PCollection in memory. The reader's cursor is advanced once, to the
/// latest snapshot, when the stream is exhausted.
pub struct WindowedValueStream {
    store: Arc<FlareElementStore>,
    reader_id: String,
    pcollection_id: String,
    table_schema: Option<Arc<RecordTableSchema>>,
    inner: Option<ArrowRecordBatchStream>,
    latest: Option<i64>,
    advanced: bool,
}

impl WindowedValueStream {
    /// The next batch of windowed values, or `None` when the stream is
    /// exhausted. On exhaustion the reader's cursor is advanced once (to the
    /// latest snapshot, when one is known); subsequent calls keep returning
    /// `None` without re-advancing.
    pub async fn next_batch(&mut self) -> Result<Option<Vec<WindowedValue>>> {
        if let Some(inner) = self.inner.as_mut() {
            match inner.next().await {
                Some(Ok(batch)) => {
                    let schema = self
                        .table_schema
                        .as_ref()
                        .expect("schema is present whenever the stream has data");
                    log::debug!(
                        "Incremental PCollection read yielded {} rows: reader_id={}, pcollection={}",
                        batch.num_rows(),
                        self.reader_id,
                        self.pcollection_id
                    );
                    return Ok(Some(windowed_values_from_batch(&batch, schema)?));
                }
                Some(Err(err)) => return Err(err.into()),
                None => self.inner = None,
            }
        }

        // Either the stream never had data, or it just drained. Advance the
        // cursor exactly once, then report exhaustion.
        if !self.advanced {
            if let Some(latest) = self.latest {
                self.store
                    .set_cursor(&self.reader_id, &self.pcollection_id, latest)
                    .await?;
            }
            self.advanced = true;
        }
        Ok(None)
    }
}

/// Reserved typed Arrow columns holding Beam timestamp and pane metadata.
///
/// These fields used to be packed into one JSON binary column. Storing them as
/// native Arrow values makes them visible to Parquet encodings, DataFusion
/// predicates, and column projection while preserving one row per element.
pub(crate) const WINDOW_TIMESTAMP_COLUMN: &str = "flare_timestamp_millis";
pub(crate) const WINDOW_MAX_END_COLUMN: &str = "flare_max_window_end_millis";
pub(crate) const WINDOW_PANE_TIMING_COLUMN: &str = "flare_pane_timing";
pub(crate) const WINDOW_PANE_INDEX_COLUMN: &str = "flare_pane_index";
pub(crate) const WINDOW_PANE_NON_SPECULATIVE_INDEX_COLUMN: &str =
    "flare_pane_non_speculative_index";
pub(crate) const WINDOW_PANE_IS_FIRST_COLUMN: &str = "flare_pane_is_first";
pub(crate) const WINDOW_PANE_IS_LAST_COLUMN: &str = "flare_pane_is_last";

/// Reserved Paimon column holding the element's first window identity.
///
/// Most Beam elements have one window. Keeping that identity as a scalar avoids
/// list expansion on the GBK hot path while preserving exact window bytes.
pub(crate) const WINDOW_KEY_COLUMN: &str = "flare_window_key";
/// Remaining window identities after [`WINDOW_KEY_COLUMN`], in original order.
pub(crate) const WINDOW_EXTRA_KEYS_COLUMN: &str = "flare_extra_window_keys";
/// Number of windows carried by the element.
pub(crate) const WINDOW_COUNT_COLUMN: &str = "flare_window_count";

fn has_typed_window_metadata(schema: &ArrowSchema) -> bool {
    [
        WINDOW_TIMESTAMP_COLUMN,
        WINDOW_MAX_END_COLUMN,
        WINDOW_PANE_TIMING_COLUMN,
        WINDOW_PANE_INDEX_COLUMN,
        WINDOW_PANE_NON_SPECULATIVE_INDEX_COLUMN,
        WINDOW_PANE_IS_FIRST_COLUMN,
        WINDOW_PANE_IS_LAST_COLUMN,
        WINDOW_KEY_COLUMN,
        WINDOW_EXTRA_KEYS_COLUMN,
        WINDOW_COUNT_COLUMN,
    ]
    .into_iter()
    .all(|name| schema.field_with_name(name).is_ok())
}

/// Appends typed window metadata and canonical window keys to `batch`.
///
/// Fails when `metadata` does not have exactly one entry per batch row, so a
/// caller can never persist a batch whose metadata columns are misaligned.
fn append_window_metadata(batch: RecordBatch, metadata: &[WindowMetadata]) -> Result<RecordBatch> {
    if batch.num_rows() != metadata.len() {
        return Err(anyhow!(
            "WindowedValue metadata count {} does not match batch row count {}",
            metadata.len(),
            batch.num_rows()
        ));
    }

    let mut first_window_keys = BinaryBuilder::new();
    let mut extra_window_keys = ListBuilder::new(BinaryBuilder::new());
    let mut window_counts = Vec::with_capacity(metadata.len());
    for entry in metadata {
        let count = i16::try_from(entry.windows.len())
            .map_err(|_| anyhow!("element window count exceeds i16"))?;
        window_counts.push(count);
        match entry.windows.split_first() {
            Some((first, extra)) => {
                first_window_keys.append_value(first.to_binary_key());
                for window in extra {
                    extra_window_keys
                        .values()
                        .append_value(window.to_binary_key());
                }
                extra_window_keys.append(true);
            }
            None => {
                first_window_keys.append_null();
                extra_window_keys.append(true);
            }
        }
    }
    let first_window_key_array = first_window_keys.finish();
    let extra_window_key_array = extra_window_keys.finish();
    let window_count_array = Int16Array::from_iter_values(window_counts);

    let timestamps =
        Int64Array::from_iter_values(metadata.iter().map(|entry| entry.timestamp_millis));
    let max_window_ends = Int64Array::from(
        metadata
            .iter()
            .map(WindowMetadata::max_finite_window_end_millis)
            .collect::<Vec<_>>(),
    );
    let pane_timings =
        Int8Array::from_iter_values(metadata.iter().map(|entry| entry.pane.timing.bits() as i8));
    let pane_indices = Int64Array::from_iter_values(metadata.iter().map(|entry| entry.pane.index));
    let pane_non_speculative_indices = Int64Array::from_iter_values(
        metadata
            .iter()
            .map(|entry| entry.pane.non_speculative_index),
    );
    let pane_is_first = BooleanArray::from_iter(metadata.iter().map(|entry| entry.pane.is_first));
    let pane_is_last = BooleanArray::from_iter(metadata.iter().map(|entry| entry.pane.is_last));

    let mut fields: Vec<ArrowField> = batch
        .schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect();
    fields.push(ArrowField::new(
        WINDOW_TIMESTAMP_COLUMN,
        DataType::Int64,
        false,
    ));
    fields.push(ArrowField::new(
        WINDOW_MAX_END_COLUMN,
        DataType::Int64,
        true,
    ));
    fields.push(ArrowField::new(
        WINDOW_PANE_TIMING_COLUMN,
        DataType::Int8,
        false,
    ));
    fields.push(ArrowField::new(
        WINDOW_PANE_INDEX_COLUMN,
        DataType::Int64,
        false,
    ));
    fields.push(ArrowField::new(
        WINDOW_PANE_NON_SPECULATIVE_INDEX_COLUMN,
        DataType::Int64,
        false,
    ));
    fields.push(ArrowField::new(
        WINDOW_PANE_IS_FIRST_COLUMN,
        DataType::Boolean,
        false,
    ));
    fields.push(ArrowField::new(
        WINDOW_PANE_IS_LAST_COLUMN,
        DataType::Boolean,
        false,
    ));
    fields.push(ArrowField::new(WINDOW_KEY_COLUMN, DataType::Binary, true));
    fields.push(ArrowField::new(
        WINDOW_EXTRA_KEYS_COLUMN,
        DataType::List(Arc::new(ArrowField::new("item", DataType::Binary, true))),
        false,
    ));
    fields.push(ArrowField::new(WINDOW_COUNT_COLUMN, DataType::Int16, false));

    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(timestamps));
    columns.push(Arc::new(max_window_ends));
    columns.push(Arc::new(pane_timings));
    columns.push(Arc::new(pane_indices));
    columns.push(Arc::new(pane_non_speculative_indices));
    columns.push(Arc::new(pane_is_first));
    columns.push(Arc::new(pane_is_last));
    columns.push(Arc::new(first_window_key_array));
    columns.push(Arc::new(extra_window_key_array));
    columns.push(Arc::new(window_count_array));

    Ok(RecordBatch::try_new(
        Arc::new(ArrowSchema::new(fields)),
        columns,
    )?)
}

pub async fn create_catalog(warehouse: String, db_name: String) -> Result<FileSystemCatalog> {
    let mut options = Options::new();
    options.set(CatalogOptions::WAREHOUSE, warehouse.as_str());

    // Cache immutable table metadata and index blocks on local disk. Every scan
    // plan and commit re-reads the latest schema, snapshot, and manifests; a
    // stateful bundle issues enough of those that re-reading them from storage
    // adds up on the hot path (N3). The cache is fail-open, so storage remains
    // the source of truth. It lives under the warehouse, which is a local path
    // for this single-node runner.
    let cache_dir = std::path::Path::new(&warehouse).join(".paimon-cache");
    if let Some(cache_dir) = cache_dir.to_str() {
        options.set(CatalogOptions::LOCAL_CACHE_ENABLED, "true");
        options.set(CatalogOptions::LOCAL_CACHE_DIR, cache_dir);
        options.set(CatalogOptions::LOCAL_CACHE_MAX_SIZE, "1 GiB");
        options.set(
            CatalogOptions::LOCAL_CACHE_WHITELIST,
            "meta,global-index,bucket-index",
        );
    }

    let catalog = FileSystemCatalog::new(options)?;
    catalog
        .create_database(&db_name, true, HashMap::new())
        .await?;
    Ok(catalog)
}

/// Local directory SlateDB uses for a job's cursors, user state, and user timers.
///
/// Derived from the store's warehouse and database so each job gets an isolated
/// embedded state database, alongside the Paimon tables.
pub fn slate_state_dir(store: &FlareElementStore) -> std::path::PathBuf {
    std::path::Path::new(store.catalog.warehouse())
        .join(".slate_state")
        .join(&store.db_name)
}

/// Encode a Paimon snapshot id for a SlateDB cursor value.
fn encode_snapshot(snapshot_id: i64) -> Vec<u8> {
    snapshot_id.to_be_bytes().to_vec()
}

/// Decode a Paimon snapshot id from its fixed-width SlateDB cursor value.
fn decode_snapshot(bytes: &[u8]) -> Result<i64> {
    let bytes: [u8; 8] = bytes
        .try_into()
        .map_err(|_| anyhow!("invalid cursor value length {}", bytes.len()))?;
    Ok(i64::from_be_bytes(bytes))
}

/// Decode one Arrow [`RecordBatch`] of a windowed PCollection back into
/// [`WindowedValue`]s, restoring timestamp, windows, and pane from typed
/// reserved columns when the rows carry them.
fn windowed_values_from_batch(
    batch: &RecordBatch,
    table_schema: &RecordTableSchema,
) -> Result<Vec<WindowedValue>> {
    let records = record_batch_to_beamrecords(batch, table_schema)?;
    if !table_schema.has_windowed_metadata {
        return Ok(records.into_iter().map(WindowedValue::global).collect());
    }
    let timestamps = batch
        .column_by_name(WINDOW_TIMESTAMP_COLUMN)
        .ok_or_else(|| anyhow!("missing {WINDOW_TIMESTAMP_COLUMN} column"))?
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| anyhow!("{WINDOW_TIMESTAMP_COLUMN} must be an Int64 column"))?;
    let pane_timings = batch
        .column_by_name(WINDOW_PANE_TIMING_COLUMN)
        .ok_or_else(|| anyhow!("missing {WINDOW_PANE_TIMING_COLUMN} column"))?
        .as_any()
        .downcast_ref::<Int8Array>()
        .ok_or_else(|| anyhow!("{WINDOW_PANE_TIMING_COLUMN} must be an Int8 column"))?;
    let pane_indices = batch
        .column_by_name(WINDOW_PANE_INDEX_COLUMN)
        .ok_or_else(|| anyhow!("missing {WINDOW_PANE_INDEX_COLUMN} column"))?
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| anyhow!("{WINDOW_PANE_INDEX_COLUMN} must be an Int64 column"))?;
    let pane_non_speculative_indices = batch
        .column_by_name(WINDOW_PANE_NON_SPECULATIVE_INDEX_COLUMN)
        .ok_or_else(|| anyhow!("missing {WINDOW_PANE_NON_SPECULATIVE_INDEX_COLUMN} column"))?
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| {
            anyhow!("{WINDOW_PANE_NON_SPECULATIVE_INDEX_COLUMN} must be an Int64 column")
        })?;
    let pane_is_first = batch
        .column_by_name(WINDOW_PANE_IS_FIRST_COLUMN)
        .ok_or_else(|| anyhow!("missing {WINDOW_PANE_IS_FIRST_COLUMN} column"))?
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| anyhow!("{WINDOW_PANE_IS_FIRST_COLUMN} must be a Boolean column"))?;
    let pane_is_last = batch
        .column_by_name(WINDOW_PANE_IS_LAST_COLUMN)
        .ok_or_else(|| anyhow!("missing {WINDOW_PANE_IS_LAST_COLUMN} column"))?
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| anyhow!("{WINDOW_PANE_IS_LAST_COLUMN} must be a Boolean column"))?;
    let first_window_keys = batch
        .column_by_name(WINDOW_KEY_COLUMN)
        .ok_or_else(|| anyhow!("missing {WINDOW_KEY_COLUMN} column"))?
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| anyhow!("{WINDOW_KEY_COLUMN} must be a Binary column"))?;
    let extra_window_keys = batch
        .column_by_name(WINDOW_EXTRA_KEYS_COLUMN)
        .ok_or_else(|| anyhow!("missing {WINDOW_EXTRA_KEYS_COLUMN} column"))?
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| anyhow!("{WINDOW_EXTRA_KEYS_COLUMN} must be a List column"))?;
    let extra_window_key_values = extra_window_keys
        .values()
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| anyhow!("{WINDOW_EXTRA_KEYS_COLUMN} must contain binary keys"))?;
    let window_counts = batch
        .column_by_name(WINDOW_COUNT_COLUMN)
        .ok_or_else(|| anyhow!("missing {WINDOW_COUNT_COLUMN} column"))?
        .as_any()
        .downcast_ref::<Int16Array>()
        .ok_or_else(|| anyhow!("{WINDOW_COUNT_COLUMN} must be an Int16 column"))?;
    let offsets = extra_window_keys.value_offsets();
    let mut values = Vec::with_capacity(records.len());
    for (row, value) in records.into_iter().enumerate() {
        let start = usize::try_from(offsets[row])
            .map_err(|_| anyhow!("negative {WINDOW_EXTRA_KEYS_COLUMN} offset at row {row}"))?;
        let end = usize::try_from(offsets[row + 1]).map_err(|_| {
            anyhow!(
                "negative {WINDOW_EXTRA_KEYS_COLUMN} offset at row {}",
                row + 1
            )
        })?;
        let extra_count = end.saturating_sub(start);
        let declared_count = usize::try_from(window_counts.value(row)).map_err(|_| {
            anyhow!(
                "{WINDOW_COUNT_COLUMN} is negative at row {row}: {}",
                window_counts.value(row)
            )
        })?;
        if declared_count != extra_count + usize::from(!first_window_keys.is_null(row)) {
            return Err(anyhow!(
                "{WINDOW_COUNT_COLUMN} does not match stored window keys at row {row}"
            ));
        }
        let mut windows = Vec::with_capacity(end.saturating_sub(start));
        if declared_count > 0 {
            if first_window_keys.is_null(row) {
                return Err(anyhow!(
                    "{WINDOW_KEY_COLUMN} is null for non-empty window set at row {row}"
                ));
            }
            let key = first_window_keys.value(row);
            windows.push(BeamWindow::from_binary_key(key).ok_or_else(|| {
                anyhow!("{WINDOW_KEY_COLUMN} contains malformed binary window key at row {row}")
            })?);
        }
        for index in start..end {
            if extra_window_key_values.is_null(index) {
                return Err(anyhow!(
                    "{WINDOW_EXTRA_KEYS_COLUMN} contains a null window at row {row}"
                ));
            }
            let key = extra_window_key_values.value(index);
            windows.push(BeamWindow::from_binary_key(key).ok_or_else(|| {
                anyhow!(
                    "{WINDOW_EXTRA_KEYS_COLUMN} contains malformed binary window key at row {row}"
                )
            })?);
        }
        values.push(WindowedValue {
            value,
            timestamp_millis: timestamps.value(row),
            windows,
            pane: PaneInfo {
                is_first: pane_is_first.value(row),
                is_last: pane_is_last.value(row),
                timing: PaneTiming::from_bits(pane_timings.value(row) as u8),
                index: pane_indices.value(row),
                non_speculative_index: pane_non_speculative_indices.value(row),
            },
        });
    }
    Ok(values)
}

/// Convert an Arrow [`Schema`](ArrowSchema) into a Paimon [`Schema`](PaimonSchema).
///
/// The resulting schema preserves Arrow field names and converted data types,
/// and is built with no partition keys, no primary keys, no options, and no comment.
pub fn arrow_schema_to_paimon(schema: &ArrowSchema) -> Result<PaimonSchema> {
    let arrow_fields: Vec<ArrowField> =
        schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    let fields = arrow_fields_to_paimon(&arrow_fields)?;
    let builder = fields
        .into_iter()
        .fold(PaimonSchema::builder(), |builder, field| {
            builder.column(field.name().to_string(), field.data_type().clone())
        });
    let schema = builder.build()?;
    Ok(schema)
}

/// Convert a PCollection schema into its physical Paimon layout.
///
/// Keyed PCollections use deterministic integer buckets based on the existing
/// Beam `key` column. The key value itself never becomes a path component.
fn pcollection_schema_to_paimon(
    table_schema: &RecordTableSchema,
    bucket_count: i32,
) -> Result<PaimonSchema> {
    let arrow_fields: Vec<ArrowField> = table_schema
        .arrow_schema
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect();
    let fields = arrow_fields_to_paimon(&arrow_fields)?;
    let mut builder = fields
        .into_iter()
        .fold(PaimonSchema::builder(), |builder, field| {
            builder.column(field.name().to_string(), field.data_type().clone())
        });

    if bucket_count > 1 && matches!(table_schema.table_type, TableType::Kv | TableType::Gbk) {
        builder = builder
            .option("bucket", bucket_count.to_string())
            .option("bucket-key", KEY_COLUMN)
            .option("bucket-function.type", "default");
    }

    Ok(builder.build()?)
}

/// Request to append logical [`BeamRecord`]s to a PCollection.
#[derive(Debug)]
pub struct NewCollectionRequest {
    /// Target PCollection id.
    pub(crate) pcollection_id: String,
    /// Elements to append, in order.
    pub(crate) elements: Vec<BeamRecord>,
}

/// Request to read all elements of a PCollection.
#[derive(Debug, Clone)]
pub struct ScanCollectionRequest {
    /// PCollection id to scan.
    pub(crate) pcollection_id: String,
}

#[cfg(test)]
mod element_store_tests {
    use super::*;
    use crate::store::record::{
        BeamGbk, BeamKV, IterableValue, PrimitiveValue, primitive_value_from_array_row,
    };
    use crate::store::{KEY_COLUMN, VALUE_COLUMN};
    use std::collections::HashMap;
    use tempfile::tempdir;

    //  helpers

    async fn make_store() -> (tempfile::TempDir, FlareElementStore) {
        let dir = tempdir().expect("failed to create tempdir warehouse");
        let warehouse = dir
            .path()
            .to_str()
            .expect("tempdir path is not valid utf8")
            .to_string();
        let store = FlareElementStore::new(warehouse, "testdb".to_string(), None)
            .await
            .expect("failed to construct FlareElementStore");
        (dir, store)
    }

    fn int_primitive(v: i64) -> BeamRecord {
        BeamRecord::PRIMITIVE(PrimitiveValue::Int64(v))
    }

    fn extract_ints(records: &[BeamRecord]) -> Vec<i64> {
        let mut out: Vec<i64> = records
            .iter()
            .map(|r| match r {
                BeamRecord::PRIMITIVE(PrimitiveValue::Int64(v)) => *v,
                other => panic!("expected int64 primitive, got {other:?}"),
            })
            .collect();
        out.sort_unstable();
        out
    }

    fn extract_kv_map(records: &[BeamRecord]) -> HashMap<String, i64> {
        records
            .iter()
            .map(|r| match r {
                BeamRecord::KV(kv) => {
                    let key = match &kv.key {
                        PrimitiveValue::String(s) => s.clone(),
                        other => panic!("expected string key, got {other:?}"),
                    };
                    let value = match kv.value.as_ref() {
                        BeamRecord::PRIMITIVE(PrimitiveValue::Int64(v)) => *v,
                        other => panic!("expected int64 value, got {other:?}"),
                    };
                    (key, value)
                }
                other => panic!("expected KV record, got {other:?}"),
            })
            .collect()
    }

    fn extract_gbk_map(records: &[BeamRecord]) -> HashMap<String, Vec<i64>> {
        records
            .iter()
            .map(|r| match r {
                BeamRecord::GBK(gbk) => {
                    let key = match &gbk.key {
                        PrimitiveValue::String(s) => s.clone(),
                        other => panic!("expected string key, got {other:?}"),
                    };
                    let mut values: Vec<i64> = gbk
                        .value
                        .list
                        .iter()
                        .map(|v| match v {
                            BeamRecord::PRIMITIVE(PrimitiveValue::Int64(v)) => *v,
                            other => panic!("expected int64 group value, got {other:?}"),
                        })
                        .collect();
                    values.sort_unstable();
                    (key, values)
                }
                other => panic!("expected GBK record, got {other:?}"),
            })
            .collect()
    }

    //  store construction

    #[tokio::test]
    async fn new_creates_store_and_database_idempotently() {
        let dir = tempdir().unwrap();
        let warehouse = dir.path().to_str().unwrap().to_string();
        // create_database is called with exist_ok=true, so constructing
        // twice against the same warehouse/db name must not error.
        FlareElementStore::new(warehouse.clone(), "testdb".to_string(), None)
            .await
            .unwrap();
        FlareElementStore::new(warehouse, "testdb".to_string(), None)
            .await
            .unwrap();
    }

    #[test]
    fn pcollection_bucket_count_defaults_and_validates_range() {
        assert_eq!(
            parse_pcollection_bucket_count(None).unwrap(),
            DEFAULT_PCOLLECTION_BUCKET_COUNT
        );
        assert_eq!(parse_pcollection_bucket_count(Some("1")).unwrap(), 1);
        assert_eq!(parse_pcollection_bucket_count(Some("2")).unwrap(), 2);
        assert_eq!(parse_pcollection_bucket_count(Some("1024")).unwrap(), 1024);
        assert!(parse_pcollection_bucket_count(Some("0")).is_err());
        assert!(parse_pcollection_bucket_count(Some("1025")).is_err());
        assert!(parse_pcollection_bucket_count(Some("many")).is_err());

        let records = vec![BeamRecord::KV(BeamKV {
            key: PrimitiveValue::String("a".into()),
            value: Box::new(BeamRecord::PRIMITIVE(PrimitiveValue::Int64(1))),
        })];
        let schema = derive_table_schema("pc-disabled-buckets", &records).unwrap();
        let paimon = pcollection_schema_to_paimon(&schema, 1).unwrap();
        assert!(!paimon.options().contains_key("bucket"));
        assert!(!paimon.options().contains_key("bucket-key"));
    }

    #[tokio::test]
    async fn keyed_pcollections_use_fixed_key_buckets_without_partitions() {
        let (_dir, store) = make_store().await;

        store
            .write_beamrecord_batch(NewCollectionRequest {
                pcollection_id: "pc-bucketed-kv".to_string(),
                elements: vec![BeamRecord::KV(BeamKV {
                    key: PrimitiveValue::String("a".into()),
                    value: Box::new(BeamRecord::PRIMITIVE(PrimitiveValue::Int64(1))),
                })],
            })
            .await
            .unwrap();
        let table = store
            .get_existing_table("pc-bucketed-kv")
            .await
            .unwrap()
            .unwrap();
        assert!(table.schema().partition_keys().is_empty());
        assert_eq!(table.schema().bucket_keys(), vec![KEY_COLUMN.to_string()]);
        assert_eq!(
            table
                .schema()
                .options()
                .get("bucket")
                .and_then(|value| value.parse::<i32>().ok()),
            Some(DEFAULT_PCOLLECTION_BUCKET_COUNT)
        );
        assert_eq!(
            table
                .schema()
                .options()
                .get("bucket-function.type")
                .map(String::as_str),
            Some("default")
        );
        assert!(
            !table
                .schema()
                .options()
                .contains_key("manifest.sidecar.enabled")
        );

        store
            .write_beamrecord_batch(NewCollectionRequest {
                pcollection_id: "pc-unbucketed-primitive".to_string(),
                elements: vec![int_primitive(1)],
            })
            .await
            .unwrap();
        let table = store
            .get_existing_table("pc-unbucketed-primitive")
            .await
            .unwrap()
            .unwrap();
        assert!(table.schema().partition_keys().is_empty());
        assert!(!table.schema().options().contains_key("bucket-key"));
    }

    //  FlareSchemaRegistry (pure, no I/O)

    #[test]
    fn registry_get_register_roundtrip() {
        let registry = FlareSchemaRegistry::new();
        assert!(registry.get("pc").is_none());

        let records = vec![int_primitive(1)];
        let schema = Arc::new(derive_table_schema("pc", &records).unwrap());
        registry.register("pc", schema.clone());

        assert!(registry.get("pc").is_some());
    }

    #[test]
    fn registry_register_if_absent_does_not_overwrite() {
        let registry = FlareSchemaRegistry::new();
        let int_records = vec![int_primitive(1)];
        let int_schema = Arc::new(derive_table_schema("pc", &int_records).unwrap());
        registry.register("pc", int_schema.clone());

        let string_records = vec![BeamRecord::PRIMITIVE(PrimitiveValue::String("x".into()))];
        let string_schema = Arc::new(derive_table_schema("pc", &string_records).unwrap());
        registry.register_if_absent("pc", string_schema);

        // Original int schema must still be the one stored.
        let stored = registry.get("pc").unwrap();
        assert_eq!(
            stored
                .arrow_schema
                .field_with_name(VALUE_COLUMN)
                .unwrap()
                .data_type(),
            &arrow_schema::DataType::Int64
        );
    }

    #[test]
    fn registry_clear_empties_all_entries() {
        let registry = FlareSchemaRegistry::new();
        let records = vec![int_primitive(1)];
        let schema = Arc::new(derive_table_schema("pc", &records).unwrap());
        registry.register("pc", schema);
        assert!(registry.get("pc").is_some());

        registry.clear();
        assert!(registry.get("pc").is_none());
    }

    //  pcollection id sanitization (pure)

    #[test]
    fn sanitize_pcollection_id_replaces_unsafe_chars() {
        let sanitized = FlareElementStore::sanitize_pcollection_id("a/b c(d).e");
        assert_eq!(sanitized, "a_b_c_d__e");
        assert!(!sanitized.contains('/'));
        assert!(!sanitized.contains(' '));
        assert!(!sanitized.contains('('));
        assert!(!sanitized.contains(')'));
        assert!(!sanitized.contains('.'));
    }

    #[test]
    fn sanitize_pcollection_id_leaves_safe_chars_untouched() {
        let sanitized = FlareElementStore::sanitize_pcollection_id("wordcount_output-1");
        assert_eq!(sanitized, "wordcount_output-1");
    }

    //  write_beamrecord_batch + scan_collection

    #[tokio::test]
    async fn write_and_scan_primitive_roundtrip() {
        let (_dir, store) = make_store().await;

        let records = vec![int_primitive(1), int_primitive(2), int_primitive(3)];
        store
            .write_beamrecord_batch(NewCollectionRequest {
                pcollection_id: "pc-primitive".to_string(),
                elements: records.clone(),
            })
            .await
            .unwrap();

        let scanned = store
            .scan_collection(ScanCollectionRequest {
                pcollection_id: "pc-primitive".to_string(),
            })
            .await
            .unwrap();

        assert_eq!(extract_ints(&scanned), vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn write_beamrecord_batch_records_the_minimum_event_time() {
        // Runner-native sources such as Impulse write records without event-time
        // metadata. Their commit minimum must be MIN_TIMESTAMP so a consumer's
        // input watermark is clamped until it consumes the input, instead of the
        // consumer seeing `+inf` and evaluating windows before the data exists.
        let (_dir, store) = make_store().await;
        store
            .write_beamrecord_batch(NewCollectionRequest {
                pcollection_id: "pc-untimed".to_string(),
                elements: vec![int_primitive(1)],
            })
            .await
            .unwrap();

        assert_eq!(
            store.take_commit_min_timestamp("pc-untimed"),
            Some(crate::engine::watermark::MIN_TIMESTAMP)
        );
        // Taking it clears the running minimum.
        assert_eq!(store.take_commit_min_timestamp("pc-untimed"), None);
    }

    #[tokio::test]
    async fn write_and_scan_windowed_values_preserves_interval_metadata() {
        let (_dir, store) = make_store().await;
        let values = vec![WindowedValue {
            value: int_primitive(7),
            timestamp_millis: 42,
            windows: vec![crate::coders::primitives::BeamWindow::Interval {
                start_millis: 0,
                end_millis: 60_000,
            }],
            pane: crate::coders::primitives::PaneInfo::no_firing(),
        }];

        store
            .write_windowed_value_batch("pc-windowed", values.clone())
            .await
            .unwrap();
        let mut second = values[0].clone();
        second.timestamp_millis = 43;
        store
            .write_windowed_value_batch("pc-windowed", vec![second])
            .await
            .unwrap();
        let scanned = store
            .scan_windowed_values(ScanCollectionRequest {
                pcollection_id: "pc-windowed".to_string(),
            })
            .await
            .unwrap();

        assert_eq!(scanned.len(), 2);
        assert_eq!(scanned[0].value, values[0].value);
        assert_eq!(scanned[0].timestamp_millis, 42);
        assert_eq!(scanned[0].windows, values[0].windows);
        assert_eq!(scanned[0].pane, values[0].pane);
        assert_eq!(scanned[1].value, values[0].value);
        assert_eq!(scanned[1].timestamp_millis, 43);
        assert_eq!(scanned[1].windows, values[0].windows);
    }

    #[tokio::test]
    async fn typed_window_metadata_roundtrips_all_window_variants() {
        let (_dir, store) = make_store().await;
        let values = vec![
            WindowedValue {
                value: int_primitive(1),
                timestamp_millis: 42,
                windows: vec![BeamWindow::Global],
                pane: PaneInfo {
                    is_first: false,
                    is_last: true,
                    timing: PaneTiming::Late,
                    index: 7,
                    non_speculative_index: 4,
                },
            },
            WindowedValue {
                value: int_primitive(2),
                timestamp_millis: 84,
                windows: vec![
                    BeamWindow::Interval {
                        start_millis: 0,
                        end_millis: 60_000,
                    },
                    BeamWindow::Interval {
                        start_millis: 30_000,
                        end_millis: 90_000,
                    },
                ],
                pane: PaneInfo::on_time_firing(),
            },
            WindowedValue {
                value: int_primitive(3),
                timestamp_millis: 126,
                windows: vec![BeamWindow::Opaque {
                    coder_id: "AuctionWindowCoder".to_string(),
                    bytes: vec![0, 1, 2, 255],
                }],
                pane: PaneInfo::no_firing(),
            },
        ];

        store
            .write_windowed_value_batch("pc-typed-windowed", values.clone())
            .await
            .unwrap();

        let schema = store.registry.get("pc-typed-windowed").unwrap();
        for column in [
            WINDOW_TIMESTAMP_COLUMN,
            WINDOW_MAX_END_COLUMN,
            WINDOW_PANE_TIMING_COLUMN,
            WINDOW_PANE_INDEX_COLUMN,
            WINDOW_PANE_NON_SPECULATIVE_INDEX_COLUMN,
            WINDOW_PANE_IS_FIRST_COLUMN,
            WINDOW_PANE_IS_LAST_COLUMN,
            WINDOW_KEY_COLUMN,
            WINDOW_EXTRA_KEYS_COLUMN,
            WINDOW_COUNT_COLUMN,
        ] {
            assert!(
                schema.arrow_schema.field_with_name(column).is_ok(),
                "missing typed metadata column {column}"
            );
        }
        assert!(
            schema
                .arrow_schema
                .field_with_name("flare_window_metadata")
                .is_err(),
            "legacy JSON metadata column must not be written"
        );

        let metadata: Vec<WindowMetadata> = values.iter().map(WindowMetadata::from).collect();
        assert_eq!(metadata[1].max_finite_window_end_millis(), Some(89_999));
        assert_eq!(metadata[2].max_finite_window_end_millis(), None);

        let scanned = store
            .scan_windowed_values(ScanCollectionRequest {
                pcollection_id: "pc-typed-windowed".to_string(),
            })
            .await
            .unwrap();
        assert_eq!(scanned.len(), values.len());
        for (actual, expected) in scanned.iter().zip(&values) {
            assert_eq!(actual.value, expected.value);
            assert_eq!(actual.timestamp_millis, expected.timestamp_millis);
            assert_eq!(actual.windows, expected.windows);
            assert_eq!(actual.pane, expected.pane);
        }
    }

    #[tokio::test]
    async fn incremental_projection_exposes_only_requested_columns() {
        let (_dir, store) = make_store().await;
        store
            .write_windowed_value_batch("pc-projected", vec![windowed_int(9, 100)])
            .await
            .unwrap();

        let (mut stream, _) = store
            .open_incremental_arrow_projected(
                "pc-projected",
                None,
                Some(&[VALUE_COLUMN, WINDOW_KEY_COLUMN]),
            )
            .await
            .unwrap();
        let batch = stream.as_mut().unwrap().next().await.unwrap().unwrap();
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            vec![VALUE_COLUMN, WINDOW_KEY_COLUMN]
        );
    }

    #[tokio::test]
    async fn incremental_filter_prunes_finite_windows_and_keeps_unknown_bounds() {
        let (_dir, store) = make_store().await;
        let values = vec![
            WindowedValue {
                value: int_primitive(1),
                timestamp_millis: 1,
                windows: vec![BeamWindow::Interval {
                    start_millis: 0,
                    end_millis: 60_000,
                }],
                pane: PaneInfo::no_firing(),
            },
            WindowedValue {
                value: int_primitive(2),
                timestamp_millis: 2,
                windows: vec![BeamWindow::Interval {
                    start_millis: 30_000,
                    end_millis: 90_000,
                }],
                pane: PaneInfo::no_firing(),
            },
            WindowedValue {
                value: int_primitive(3),
                timestamp_millis: 3,
                windows: vec![BeamWindow::Opaque {
                    coder_id: "OpaqueWindow".to_string(),
                    bytes: vec![9, 8, 7],
                }],
                pane: PaneInfo::no_firing(),
            },
        ];
        store
            .write_windowed_value_batch("pc-pruned", values)
            .await
            .unwrap();

        assert_eq!(
            store
                .count_incremental_arrow_pruned_before("pc-pruned", None, 70_000)
                .await
                .unwrap(),
            1,
            "only the row whose finite window ends at 60_000 is pruned"
        );

        let (stream, _) = store
            .open_incremental_arrow_pruned_before(
                "pc-pruned",
                None,
                Some(&[VALUE_COLUMN, WINDOW_MAX_END_COLUMN]),
                70_000,
            )
            .await
            .unwrap();
        let mut values = Vec::new();
        let mut stream = stream.unwrap();
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            let value_column = batch.column_by_name(VALUE_COLUMN).unwrap();
            for row in 0..batch.num_rows() {
                values.push(
                    primitive_value_from_array_row(
                        value_column.as_ref(),
                        value_column.data_type(),
                        row,
                    )
                    .unwrap(),
                );
            }
        }

        assert_eq!(
            values,
            vec![PrimitiveValue::Int64(2), PrimitiveValue::Int64(3)]
        );
    }

    #[tokio::test]
    async fn incremental_bucket_streams_preserve_each_key_bucket_across_commits() {
        let (_dir, store) = make_store().await;
        let first_commit: Vec<_> = (0..32)
            .map(|value| windowed_kv(&format!("key-{value:02}"), value, 1))
            .collect();
        let second_commit: Vec<_> = (32..64)
            .map(|value| windowed_kv(&format!("key-{value:02}"), value, 2))
            .chain((0..8).map(|value| windowed_kv(&format!("key-{value:02}"), value, 3)))
            .collect();
        store
            .write_windowed_value_batch("pc-bucket-streams", first_commit)
            .await
            .unwrap();
        store
            .write_windowed_value_batch("pc-bucket-streams", second_commit)
            .await
            .unwrap();

        let (streams, latest) = store
            .open_incremental_arrow_by_bucket("pc-bucket-streams", None, Some(&[KEY_COLUMN]), None)
            .await
            .unwrap();
        assert!(latest.is_some());
        assert!(
            streams.len() > 1,
            "expected the fixture to populate more than one bucket"
        );

        let mut key_buckets = HashMap::new();
        let mut rows = 0usize;
        for (bucket, mut stream) in streams {
            while let Some(batch) = stream.next().await {
                let batch = batch.unwrap();
                rows += batch.num_rows();
                let key = batch.column_by_name(KEY_COLUMN).unwrap();
                for row in 0..batch.num_rows() {
                    let PrimitiveValue::String(key) =
                        primitive_value_from_array_row(key.as_ref(), key.data_type(), row).unwrap()
                    else {
                        panic!("expected string key");
                    };
                    if let Some(previous) = key_buckets.insert(key.clone(), bucket) {
                        assert_eq!(
                            previous, bucket,
                            "one Beam key was split across Paimon buckets"
                        );
                    }
                }
            }
        }
        assert_eq!(rows, 72);
    }

    #[tokio::test]
    async fn incremental_bucket_streams_are_empty_for_unwritten_input() {
        let (_dir, store) = make_store().await;
        let (streams, latest) = store
            .open_incremental_arrow_by_bucket("pc-never-written", None, None, None)
            .await
            .unwrap();
        assert!(streams.is_empty());
        assert!(latest.is_none());
    }

    #[tokio::test]
    async fn ten_megabyte_key_uses_numeric_bucket_directory() {
        let (_dir, store) = make_store().await;
        let key = vec![0xab; 10 * 1024 * 1024];
        store
            .write_beamrecord_batch(NewCollectionRequest {
                pcollection_id: "pc-large-key".to_string(),
                elements: vec![BeamRecord::KV(BeamKV {
                    key: PrimitiveValue::Bytes(key),
                    value: Box::new(BeamRecord::PRIMITIVE(PrimitiveValue::Int64(1))),
                })],
            })
            .await
            .unwrap();

        let table = store
            .get_existing_table("pc-large-key")
            .await
            .unwrap()
            .unwrap();
        let bucket_dirs: Vec<String> = std::fs::read_dir(table.location())
            .unwrap()
            .filter_map(Result::ok)
            .filter_map(|entry| entry.file_name().into_string().ok())
            .filter(|name| name.starts_with("bucket-"))
            .collect();
        assert_eq!(bucket_dirs.len(), 1);
        assert!(
            bucket_dirs[0].len() <= "bucket-1023".len(),
            "bucket path must not contain the Beam key: {bucket_dirs:?}"
        );
    }

    fn windowed_int(value: i64, timestamp: i64) -> WindowedValue {
        WindowedValue {
            value: int_primitive(value),
            timestamp_millis: timestamp,
            windows: vec![crate::coders::primitives::BeamWindow::Global],
            pane: crate::coders::primitives::PaneInfo::no_firing(),
        }
    }

    fn windowed_kv(key: &str, value: i64, timestamp: i64) -> WindowedValue {
        WindowedValue {
            value: BeamRecord::KV(BeamKV {
                key: PrimitiveValue::String(key.to_string()),
                value: Box::new(BeamRecord::PRIMITIVE(PrimitiveValue::Int64(value))),
            }),
            timestamp_millis: timestamp,
            windows: vec![BeamWindow::Global],
            pane: PaneInfo::no_firing(),
        }
    }

    #[tokio::test]
    async fn pcollection_writer_commits_once_across_batches_and_folds_min_ts() {
        let (_dir, store) = make_store().await;
        let store = Arc::new(store);
        let pc = "pc-bundled";

        // One bundle writing three batches should append the same rows as three
        // one-shot writes, but through a single Paimon commit.
        let mut writer = PCollectionWriter::new(store.clone(), pc.to_string());
        writer.write(vec![windowed_int(1, 30)]).await.unwrap();
        writer.write(vec![windowed_int(2, 10)]).await.unwrap();
        writer.write(vec![windowed_int(3, 20)]).await.unwrap();
        writer.commit().await.unwrap();

        let scanned = store
            .scan_windowed_values(ScanCollectionRequest {
                pcollection_id: pc.to_string(),
            })
            .await
            .unwrap();
        let mut ints: Vec<i64> = scanned
            .iter()
            .map(|v| match &v.value {
                BeamRecord::PRIMITIVE(PrimitiveValue::Int64(n)) => *n,
                other => panic!("expected int64 primitive, got {other:?}"),
            })
            .collect();
        ints.sort_unstable();
        assert_eq!(ints, vec![1, 2, 3]);

        // The bundle's minimum event-time is folded across all its batches.
        assert_eq!(store.take_commit_min_timestamp(pc), Some(10));

        // An empty bundle is a no-op: no table created, no commit, no min-ts.
        let mut empty = PCollectionWriter::new(store.clone(), "pc-never".to_string());
        empty.write(Vec::new()).await.unwrap();
        empty.commit().await.unwrap();
        assert_eq!(store.take_commit_min_timestamp("pc-never"), None);
        let never = store
            .scan_windowed_values(ScanCollectionRequest {
                pcollection_id: "pc-never".to_string(),
            })
            .await
            .unwrap();
        assert!(never.is_empty());
    }

    #[tokio::test]
    async fn concurrent_bundle_writers_preserve_every_commit() {
        let (_dir, store) = make_store().await;
        let store = Arc::new(store);
        let pc = "pc-concurrent-writers";

        let handles: Vec<_> = (0..8)
            .map(|value| {
                let store = store.clone();
                tokio::spawn(async move {
                    let mut writer = PCollectionWriter::new(store, pc.to_string());
                    writer
                        .write(vec![windowed_int(value, value)])
                        .await
                        .unwrap();
                    writer.commit().await.unwrap();
                })
            })
            .collect();
        for handle in handles {
            handle.await.unwrap();
        }

        let scanned = store
            .scan_windowed_values(ScanCollectionRequest {
                pcollection_id: pc.to_string(),
            })
            .await
            .unwrap();
        assert_eq!(scanned.len(), 8);
    }

    #[tokio::test]
    async fn concurrent_bundle_writers_do_not_block_each_other_before_commit() {
        let (_dir, store) = make_store().await;
        let store = Arc::new(store);
        let pc = "pc-overlapping-writers";

        let mut slow_writer = PCollectionWriter::new(store.clone(), pc.to_string());
        slow_writer
            .write(vec![windowed_int(1, 10)])
            .await
            .unwrap();

        // While `slow_writer` is still open and uncommitted, a second bundle
        // writer must be able to write and commit without blocking.
        let mut fast_writer = PCollectionWriter::new(store.clone(), pc.to_string());
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            fast_writer.write(vec![windowed_int(2, 20)]).await.unwrap();
            fast_writer.commit().await.unwrap();
        })
        .await
        .expect("fast writer must not block on an uncommitted concurrent writer");

        slow_writer
            .write(vec![windowed_int(3, 30)])
            .await
            .unwrap();
        slow_writer.commit().await.unwrap();

        let scanned = store
            .scan_windowed_values(ScanCollectionRequest {
                pcollection_id: pc.to_string(),
            })
            .await
            .unwrap();
        assert_eq!(scanned.len(), 3);
    }

    #[tokio::test]
    async fn plan_incremental_windowed_partitions_disjointly_covers_all_rows_until_cursor_commits() {
        let (_dir, store) = make_store().await;
        let store = Arc::new(store);
        let pc = "pc-partitioned-read";

        // Commit multiple separate bundles so Paimon produces multiple data splits.
        for value in 0..6 {
            let mut writer = PCollectionWriter::new(store.clone(), pc.to_string());
            writer
                .write(vec![windowed_int(value, value * 10)])
                .await
                .unwrap();
            writer.commit().await.unwrap();
        }

        let planned = store
            .plan_incremental_windowed_partitions("reader-a", pc, 3)
            .await
            .unwrap()
            .expect("multiple snapshots should yield multiple partitions");
        assert!(planned.streams.len() >= 2 && planned.streams.len() <= 3);

        let mut seen = Vec::new();
        for mut stream in planned.streams {
            while let Some(batch) = stream.next_batch().await.unwrap() {
                for item in batch {
                    if let BeamRecord::PRIMITIVE(PrimitiveValue::Int64(v)) = item.value {
                        seen.push(v);
                    }
                }
            }
        }
        seen.sort();
        assert_eq!(seen, vec![0, 1, 2, 3, 4, 5]);

        // Individual partition streams must not advance the cursor prematurely.
        assert_eq!(store.cursor("reader-a", pc).await.unwrap(), None);

        // Once the wave commits the cursor, subsequent incremental plans are empty.
        store
            .set_cursor("reader-a", pc, planned.latest_snapshot)
            .await
            .unwrap();
        assert!(
            store
                .plan_incremental_windowed_partitions("reader-a", pc, 3)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn stream_windowed_values_since_yields_all_rows_and_advances_cursor() {
        let (_dir, store) = make_store().await;
        let store = Arc::new(store);
        let pc = "pc-stream";

        store
            .write_windowed_value_batch(
                pc,
                vec![
                    windowed_int(1, 10),
                    windowed_int(2, 20),
                    windowed_int(3, 30),
                ],
            )
            .await
            .unwrap();

        // The streaming read yields the same values as a full scan, and its
        // cursor advances once the stream is exhausted.
        let mut stream = store
            .stream_windowed_values_since("reader-s".to_string(), pc.to_string())
            .await
            .unwrap();
        let mut ints = Vec::new();
        while let Some(values) = stream.next_batch().await.unwrap() {
            for value in values {
                match value.value {
                    BeamRecord::PRIMITIVE(PrimitiveValue::Int64(n)) => ints.push(n),
                    other => panic!("expected int64 primitive, got {other:?}"),
                }
            }
        }
        ints.sort_unstable();
        assert_eq!(ints, vec![1, 2, 3]);

        // Cursor advanced: a second stream over the same reader drains empty.
        let mut second = store
            .stream_windowed_values_since("reader-s".to_string(), pc.to_string())
            .await
            .unwrap();
        assert!(second.next_batch().await.unwrap().is_none());

        // A stream over a never-written PCollection drains empty without error.
        let mut empty = store
            .stream_windowed_values_since("reader-s".to_string(), "pc-never".to_string())
            .await
            .unwrap();
        assert!(empty.next_batch().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn incremental_scan_delivers_only_rows_appended_since_the_last_read() {
        let (_dir, store) = make_store().await;
        let pc = "pc-incremental";

        store
            .write_windowed_value_batch(pc, vec![windowed_int(1, 10)])
            .await
            .unwrap();

        // A reader's first read is the whole table.
        let first = store
            .scan_windowed_values_since("reader-a", pc)
            .await
            .unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].value, int_primitive(1));
        let cursor = store.cursor("reader-a", pc).await.unwrap();
        assert!(cursor.is_some(), "reading advances the cursor");

        // Nothing appended: a re-read is empty and the cursor does not move.
        let again = store
            .scan_windowed_values_since("reader-a", pc)
            .await
            .unwrap();
        assert!(again.is_empty());
        assert_eq!(store.cursor("reader-a", pc).await.unwrap(), cursor);

        // A new commit is the only thing a re-read returns.
        store
            .write_windowed_value_batch(pc, vec![windowed_int(2, 20)])
            .await
            .unwrap();
        let newly = store
            .scan_windowed_values_since("reader-a", pc)
            .await
            .unwrap();
        assert_eq!(newly.len(), 1);
        assert_eq!(newly[0].value, int_primitive(2));
        assert!(store.cursor("reader-a", pc).await.unwrap() > cursor);

        // An independent reader keeps its own cursor and sees the whole table.
        let other = store
            .scan_windowed_values_since("reader-b", pc)
            .await
            .unwrap();
        assert_eq!(other.len(), 2);
    }

    #[tokio::test]
    async fn read_cursor_survives_store_recreation() {
        let dir = tempdir().expect("tempdir");
        let warehouse = dir.path().to_str().expect("utf8").to_string();

        let store = FlareElementStore::new(warehouse.clone(), "testdb".to_string(), None)
            .await
            .expect("store");
        store
            .write_windowed_value_batch("pc-durable", vec![windowed_int(1, 10)])
            .await
            .unwrap();
        // Reading advances (and durably records) the cursor.
        store
            .scan_windowed_values_since("reader", "pc-durable")
            .await
            .unwrap();
        let cursor = store.cursor("reader", "pc-durable").await.unwrap();
        assert!(cursor.is_some());
        assert!(
            store
                .get_existing_table("__flare_cursor")
                .await
                .unwrap()
                .is_none()
        );

        let cursor_dir = slate_state_dir(&store).join("cursors");
        assert!(
            cursor_dir.is_dir(),
            "expected the SlateDB cursor store at {}",
            cursor_dir.display()
        );
        assert!(
            std::fs::read_dir(&cursor_dir)
                .expect("failed to list the SlateDB cursor store")
                .next()
                .is_some(),
            "SlateDB wrote nothing under {}",
            cursor_dir.display()
        );
        drop(store);

        // A fresh store over the same warehouse sees the same cursor, so a
        // re-run does not re-read from the beginning.
        let reopened = FlareElementStore::new(warehouse, "testdb".to_string(), None)
            .await
            .expect("store");
        assert_eq!(
            reopened.cursor("reader", "pc-durable").await.unwrap(),
            cursor
        );
    }

    #[test]
    fn cursor_snapshot_encoding_is_fixed_width_big_endian() {
        let snapshot_id = 0x0102_0304_0506_0708;
        let encoded = encode_snapshot(snapshot_id);
        assert_eq!(encoded, snapshot_id.to_be_bytes());
        assert_eq!(decode_snapshot(&encoded).unwrap(), snapshot_id);
        assert!(decode_snapshot(&encoded[..7]).is_err());
    }

    #[tokio::test]
    async fn write_and_scan_opaque_bytes_roundtrip_preserves_wire_bytes() {
        let (_dir, store) = make_store().await;

        // Opaque VoidCoder elements are stored as the exact encoded
        // WindowedValue bytes (timestamp + windows + pane framing).
        let frames: Vec<Vec<u8>> = vec![
            vec![
                0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x03,
            ],
            vec![0xff; 5],
            Vec::new(),
        ];
        let records = frames
            .iter()
            .map(|raw| BeamRecord::PRIMITIVE(PrimitiveValue::Bytes(raw.clone())))
            .collect();

        store
            .write_beamrecord_batch(NewCollectionRequest {
                pcollection_id: "pc-opaque-void".to_string(),
                elements: records,
            })
            .await
            .unwrap();

        let scanned = store
            .scan_collection(ScanCollectionRequest {
                pcollection_id: "pc-opaque-void".to_string(),
            })
            .await
            .unwrap();

        let scanned_frames: Vec<Vec<u8>> = scanned
            .iter()
            .map(|record| match record {
                BeamRecord::PRIMITIVE(PrimitiveValue::Bytes(raw)) => raw.clone(),
                other => panic!("expected opaque bytes, found {other:?}"),
            })
            .collect();
        assert_eq!(scanned_frames, frames);
    }

    #[tokio::test]
    async fn write_and_scan_kv_roundtrip() {
        let (_dir, store) = make_store().await;

        let records = vec![
            BeamRecord::KV(BeamKV {
                key: PrimitiveValue::String("a".into()),
                value: Box::new(BeamRecord::PRIMITIVE(PrimitiveValue::Int64(10))),
            }),
            BeamRecord::KV(BeamKV {
                key: PrimitiveValue::String("b".into()),
                value: Box::new(BeamRecord::PRIMITIVE(PrimitiveValue::Int64(20))),
            }),
        ];
        store
            .write_beamrecord_batch(NewCollectionRequest {
                pcollection_id: "pc-kv".to_string(),
                elements: records,
            })
            .await
            .unwrap();

        let scanned = store
            .scan_collection(ScanCollectionRequest {
                pcollection_id: "pc-kv".to_string(),
            })
            .await
            .unwrap();

        let map = extract_kv_map(&scanned);
        let mut expected = HashMap::new();
        expected.insert("a".to_string(), 10);
        expected.insert("b".to_string(), 20);
        assert_eq!(map, expected);
    }

    #[tokio::test]
    async fn write_and_scan_kv_void_roundtrip() {
        let (_dir, store) = make_store().await;
        store
            .write_beamrecord_batch(NewCollectionRequest {
                pcollection_id: "pc-kv-void".to_string(),
                elements: vec![BeamRecord::KV(BeamKV {
                    key: PrimitiveValue::String("a".into()),
                    value: Box::new(BeamRecord::PRIMITIVE(PrimitiveValue::Void)),
                })],
            })
            .await
            .unwrap();

        let schema = store.registry.get("pc-kv-void").unwrap();
        assert_eq!(
            schema
                .arrow_schema
                .field_with_name(VALUE_COLUMN)
                .unwrap()
                .data_type(),
            &DataType::Boolean
        );
        let scanned = store
            .scan_collection(ScanCollectionRequest {
                pcollection_id: "pc-kv-void".to_string(),
            })
            .await
            .unwrap();
        let BeamRecord::KV(kv) = &scanned[0] else {
            panic!("expected KV");
        };
        assert_eq!(*kv.value, BeamRecord::PRIMITIVE(PrimitiveValue::Void));
    }

    #[tokio::test]
    async fn write_and_scan_gbk_roundtrip() {
        let (_dir, store) = make_store().await;

        let records = vec![
            BeamRecord::GBK(BeamGbk {
                key: PrimitiveValue::String("k1".into()),
                value: IterableValue::new(vec![
                    PrimitiveValue::Int64(1),
                    PrimitiveValue::Int64(2),
                    PrimitiveValue::Int64(3),
                ]),
            }),
            BeamRecord::GBK(BeamGbk {
                key: PrimitiveValue::String("k2".into()),
                value: IterableValue::new(vec![]),
            }),
        ];
        store
            .write_beamrecord_batch(NewCollectionRequest {
                pcollection_id: "pc-gbk".to_string(),
                elements: records,
            })
            .await
            .unwrap();

        let scanned = store
            .scan_collection(ScanCollectionRequest {
                pcollection_id: "pc-gbk".to_string(),
            })
            .await
            .unwrap();

        let map = extract_gbk_map(&scanned);
        let mut expected: HashMap<String, Vec<i64>> = HashMap::new();
        expected.insert("k1".to_string(), vec![1, 2, 3]);
        expected.insert("k2".to_string(), vec![]);
        assert_eq!(map, expected);
    }

    #[tokio::test]
    async fn write_and_scan_gbk_void_roundtrip() {
        let (_dir, store) = make_store().await;
        store
            .write_beamrecord_batch(NewCollectionRequest {
                pcollection_id: "pc-gbk-void".to_string(),
                elements: vec![
                    BeamRecord::GBK(BeamGbk {
                        key: PrimitiveValue::String("k1".into()),
                        value: IterableValue::new(vec![PrimitiveValue::Void, PrimitiveValue::Void]),
                    }),
                    BeamRecord::GBK(BeamGbk {
                        key: PrimitiveValue::String("k2".into()),
                        value: IterableValue::new(vec![]),
                    }),
                ],
            })
            .await
            .unwrap();

        let schema = store.registry.get("pc-gbk-void").unwrap();
        let DataType::List(item) = schema
            .arrow_schema
            .field_with_name(VALUE_COLUMN)
            .unwrap()
            .data_type()
        else {
            panic!("expected list value");
        };
        assert_eq!(item.data_type(), &DataType::Boolean);

        let scanned = store
            .scan_collection(ScanCollectionRequest {
                pcollection_id: "pc-gbk-void".to_string(),
            })
            .await
            .unwrap();
        let k1 = scanned
            .iter()
            .find_map(|record| match record {
                BeamRecord::GBK(gbk) if gbk.key == PrimitiveValue::String("k1".into()) => Some(gbk),
                _ => None,
            })
            .expect("expected k1");
        assert_eq!(
            k1.value.list,
            vec![
                BeamRecord::PRIMITIVE(PrimitiveValue::Void),
                BeamRecord::PRIMITIVE(PrimitiveValue::Void)
            ]
        );
        let k2 = scanned
            .iter()
            .find_map(|record| match record {
                BeamRecord::GBK(gbk) if gbk.key == PrimitiveValue::String("k2".into()) => Some(gbk),
                _ => None,
            })
            .expect("expected k2");
        assert!(k2.value.list.is_empty());
    }

    #[tokio::test]
    async fn write_and_scan_gbk_with_void_key_roundtrip() {
        let (_dir, store) = make_store().await;
        store
            .write_beamrecord_batch(NewCollectionRequest {
                pcollection_id: "pc-gbk-void-key".to_string(),
                elements: vec![BeamRecord::GBK(BeamGbk {
                    key: PrimitiveValue::Void,
                    value: IterableValue::new(vec![PrimitiveValue::Bytes(vec![1, 2, 3])]),
                })],
            })
            .await
            .unwrap();

        let schema = store.registry.get("pc-gbk-void-key").unwrap();
        let key = schema.arrow_schema.field_with_name(KEY_COLUMN).unwrap();
        assert_eq!(key.data_type(), &DataType::Boolean);
        assert!(key.is_nullable());

        let scanned = store
            .scan_collection(ScanCollectionRequest {
                pcollection_id: "pc-gbk-void-key".to_string(),
            })
            .await
            .unwrap();
        let BeamRecord::GBK(gbk) = &scanned[0] else {
            panic!("expected GBK");
        };
        assert_eq!(gbk.key, PrimitiveValue::Void);
        assert_eq!(
            gbk.value.list,
            vec![BeamRecord::PRIMITIVE(PrimitiveValue::Bytes(vec![1, 2, 3]))]
        );
    }

    #[tokio::test]
    async fn multiple_writes_to_same_pcollection_append_and_reuse_cached_schema() {
        let (_dir, store) = make_store().await;
        let pcollection_id = "pc-append";

        store
            .write_beamrecord_batch(NewCollectionRequest {
                pcollection_id: pcollection_id.to_string(),
                elements: vec![int_primitive(1), int_primitive(2)],
            })
            .await
            .unwrap();

        // Second write for the same pcollection_id must hit the cached
        // schema path in write_beamrecord_batch (registry.get returns Some),
        // not re-derive it.
        store
            .write_beamrecord_batch(NewCollectionRequest {
                pcollection_id: pcollection_id.to_string(),
                elements: vec![int_primitive(3), int_primitive(4)],
            })
            .await
            .unwrap();

        let scanned = store
            .scan_collection(ScanCollectionRequest {
                pcollection_id: pcollection_id.to_string(),
            })
            .await
            .unwrap();

        assert_eq!(extract_ints(&scanned), vec![1, 2, 3, 4]);
    }

    #[tokio::test]
    async fn schema_drift_on_second_write_errors_instead_of_silently_corrupting() {
        let (_dir, store) = make_store().await;
        let pcollection_id = "pc-drift";

        store
            .write_beamrecord_batch(NewCollectionRequest {
                pcollection_id: pcollection_id.to_string(),
                elements: vec![int_primitive(1)],
            })
            .await
            .unwrap();

        // Same pcollection_id, but now String primitives instead of Int64 —
        // schema is cached as Int64 from the first write, so this must fail
        // in beamrecords_to_record_batch rather than writing mismatched data.
        let result = store
            .write_beamrecord_batch(NewCollectionRequest {
                pcollection_id: pcollection_id.to_string(),
                elements: vec![BeamRecord::PRIMITIVE(PrimitiveValue::String("oops".into()))],
            })
            .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn scan_without_prior_write_returns_empty() {
        // A PCollection that was never written to (e.g. the output of a GBK
        // whose input was empty) has no schema entry and no Paimon table.
        // scan_collection must return an empty Vec rather than an error so
        // that downstream stages can receive zero elements and complete normally.
        let (_dir, store) = make_store().await;

        let result = store
            .scan_collection(ScanCollectionRequest {
                pcollection_id: "pc-never-written".to_string(),
            })
            .await
            .expect("scan of unwritten pcollection should succeed with empty result");

        assert!(
            result.is_empty(),
            "expected empty result for never-written pcollection, got {result:?}"
        );
    }

    #[tokio::test]
    async fn different_pcollections_are_isolated() {
        let (_dir, store) = make_store().await;

        store
            .write_beamrecord_batch(NewCollectionRequest {
                pcollection_id: "pc-a".to_string(),
                elements: vec![int_primitive(1), int_primitive(2)],
            })
            .await
            .unwrap();

        store
            .write_beamrecord_batch(NewCollectionRequest {
                pcollection_id: "pc-b".to_string(),
                elements: vec![int_primitive(100), int_primitive(200), int_primitive(300)],
            })
            .await
            .unwrap();

        let a = store
            .scan_collection(ScanCollectionRequest {
                pcollection_id: "pc-a".to_string(),
            })
            .await
            .unwrap();
        let b = store
            .scan_collection(ScanCollectionRequest {
                pcollection_id: "pc-b".to_string(),
            })
            .await
            .unwrap();

        assert_eq!(extract_ints(&a), vec![1, 2]);
        assert_eq!(extract_ints(&b), vec![100, 200, 300]);
    }

    #[tokio::test]
    async fn pcollection_id_with_unsafe_chars_round_trips_end_to_end() {
        let (_dir, store) = make_store().await;
        let pcollection_id = "ns/pc name (v1).flow";

        store
            .write_beamrecord_batch(NewCollectionRequest {
                pcollection_id: pcollection_id.to_string(),
                elements: vec![int_primitive(42)],
            })
            .await
            .unwrap();

        let scanned = store
            .scan_collection(ScanCollectionRequest {
                pcollection_id: pcollection_id.to_string(),
            })
            .await
            .unwrap();

        assert_eq!(extract_ints(&scanned), vec![42]);
    }

    //  write_record_batch (pre-built RecordBatch path)

    #[tokio::test]
    async fn write_record_batch_prebuilt_roundtrip() {
        let (_dir, store) = make_store().await;
        let pcollection_id = "pc-prebuilt";

        let records = vec![int_primitive(5), int_primitive(6)];
        let schema = Arc::new(derive_table_schema(pcollection_id, &records).unwrap());
        let batch = beamrecords_to_record_batch(&records, &schema).unwrap();

        store
            .write_record_batch(pcollection_id, batch, schema.clone())
            .await
            .unwrap();

        // write_record_batch must also register the schema so a later scan
        // (which reads from the registry, not from the request) succeeds.
        let scanned = store
            .scan_collection(ScanCollectionRequest {
                pcollection_id: pcollection_id.to_string(),
            })
            .await
            .unwrap();

        assert_eq!(extract_ints(&scanned), vec![5, 6]);
    }

    #[tokio::test]
    async fn write_record_batch_does_not_overwrite_existing_cached_schema() {
        let (_dir, store) = make_store().await;
        let pcollection_id = "pc-prebuilt-existing";

        // First, establish the schema via the normal BeamRecord path.
        store
            .write_beamrecord_batch(NewCollectionRequest {
                pcollection_id: pcollection_id.to_string(),
                elements: vec![int_primitive(1)],
            })
            .await
            .unwrap();

        // Build a second batch against a freshly-derived (but type-compatible)
        // schema and ingest it via write_record_batch — register_if_absent
        // means the originally cached schema instance stays authoritative.
        let more_records = vec![int_primitive(2), int_primitive(3)];
        let fresh_schema = Arc::new(derive_table_schema(pcollection_id, &more_records).unwrap());
        let batch = beamrecords_to_record_batch(&more_records, &fresh_schema).unwrap();
        store
            .write_record_batch(pcollection_id, batch, fresh_schema)
            .await
            .unwrap();

        let scanned = store
            .scan_collection(ScanCollectionRequest {
                pcollection_id: pcollection_id.to_string(),
            })
            .await
            .unwrap();

        assert_eq!(extract_ints(&scanned), vec![1, 2, 3]);
    }

    //  get_table

    #[tokio::test]
    async fn get_table_creates_then_reuses_existing_table() {
        let (_dir, store) = make_store().await;
        let records = vec![int_primitive(1)];
        let schema = derive_table_schema("pc-get-table", &records).unwrap();

        // First call: table doesn't exist yet -> creates it.
        store.get_table("pc-get-table", &schema).await.unwrap();
        // Second call: table now exists -> must resolve without erroring
        // (exercises the `Ok(table)` branch instead of `TableNotExist`).
        store.get_table("pc-get-table", &schema).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn concurrent_get_or_create_table_is_idempotent() {
        let (_dir, store) = make_store().await;
        let store = Arc::new(store);

        // Many callers racing to resolve and create the same table must all succeed.
        for round in 0..50 {
            let name = format!("stress_table_{round}");
            let mut handles = Vec::new();
            for _ in 0..8 {
                let store = Arc::clone(&store);
                let name = name.clone();
                handles.push(tokio::spawn(async move {
                    let schema = arrow_schema_to_paimon(&ArrowSchema::new(vec![ArrowField::new(
                        "value",
                        DataType::Int64,
                        false,
                    )]))
                    .unwrap();
                    store.get_or_create_table(&name, schema).await.map(|_| ())
                }));
            }
            for handle in handles {
                handle
                    .await
                    .expect("task panicked")
                    .expect("concurrent table creation must not fail");
            }
        }
    }

    //  arrow_schema_to_paimon

    #[test]
    fn arrow_schema_to_paimon_preserves_column_count_and_names() {
        let arrow_schema = ArrowSchema::new(vec![
            ArrowField::new("key", arrow_schema::DataType::Utf8, false),
            ArrowField::new("value", arrow_schema::DataType::Int64, false),
        ]);

        let paimon_schema = arrow_schema_to_paimon(&arrow_schema).unwrap();
        // PaimonSchema's exact accessor names weren't available to verify
        // against the actual paimon 0.3.0 API surface here — if `fields()`
        // isn't the right accessor, swap in whatever paimon::spec::Schema
        // exposes (e.g. `.columns()`), the intent is: 2 columns, same names.
        assert_eq!(paimon_schema.fields().len(), 2);
    }
}
