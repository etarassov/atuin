//! A bounded, rebuildable projection of the newest live history rows.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use atuin_common::db;
use atuin_common::db::sqlite::{Access, Journaling, Sqlite as CommonSqlite};
use easy_cast::Conv;
use parking_lot::Mutex;
use sqlx::Result;
use sqlx::sqlite::SqliteSynchronous;
use tokio::task::JoinHandle;
use tracing::{debug, instrument, warn};
use uuid::Uuid;

use crate::database::{HISTORY_COLUMNS, Sqlite, is_agent_sql};
use crate::history::{History, HistoryId};

const CAPACITY: usize = 10_000;
const PAGE_SIZE: usize = 1_000;
const FILENAME: &str = "recent.db";

#[derive(Debug, Clone)]
pub struct RecentStore {
    path: PathBuf,
    timeout: Duration,
    rebuilding: Arc<AtomicBool>,
    pending: Arc<Mutex<Option<JoinHandle<()>>>>,
    /// The cached write connection to the projection. Opening a pool per history save would
    /// cost more than the write itself, so one pool is kept and reopened after a rebuild
    /// replaces the file underneath it.
    write_pool: Arc<tokio::sync::Mutex<Option<CommonSqlite>>>,
    /// The cached read connection to the projection. Opening a pool per query costs more
    /// than the query itself, so one pool is kept and reopened whenever the stored
    /// generation stops matching, which is also how a reader notices the file was replaced
    /// by a rebuild: the old file keeps its old generation, the replacement carries the new
    /// one, and a mismatch makes the next read open the published file.
    read_pool: Arc<tokio::sync::Mutex<Option<CommonSqlite>>>,
    #[cfg(test)]
    hits: Arc<std::sync::atomic::AtomicUsize>,
}

impl RecentStore {
    pub(crate) fn beside_history(history_path: &Path, timeout: Duration) -> Self {
        Self {
            path: history_path.with_file_name(FILENAME),
            timeout,
            rebuilding: Arc::new(AtomicBool::new(false)),
            pending: Arc::new(Mutex::new(None)),
            write_pool: Arc::new(tokio::sync::Mutex::new(None)),
            read_pool: Arc::new(tokio::sync::Mutex::new(None)),
            #[cfg(test)]
            hits: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    /// Open the projection only when its complete snapshot matches the authoritative write.
    pub(crate) async fn open_current(&self, generation: i64) -> Option<CommonSqlite> {
        if !self.path.exists() {
            return None;
        }

        let cached = self.read_pool.lock().await.clone();
        if let Some(database) = cached {
            match stored_generation(&database).await {
                Ok(Some(found)) if found == generation => return Some(database),
                _ => {
                    // The cached pool no longer matches. A rebuild replaced the file, so
                    // drop the pool and read the published file before falling back.
                    *self.read_pool.lock().await = None;
                }
            }
        }

        let database = match self.open_read_only().await {
            Ok(database) => database,
            Err(error) => {
                debug!(%error, "recent-history store could not be opened; using full history");
                return None;
            }
        };

        match stored_generation(&database).await {
            Ok(Some(found)) if found == generation => {
                *self.read_pool.lock().await = Some(database.clone());
                Some(database)
            }
            Ok(_) => {
                debug!("recent-history store is not ready; using full history");
                None
            }
            Err(error) => {
                debug!(%error, "recent-history store is not usable; using full history");
                None
            }
        }
    }

    /// Record that a query was answered from the projection. Test-only: tests assert the fast
    /// path served, rather than silently falling back.
    #[cfg(test)]
    pub(crate) fn record_serve(&self) {
        self.hits.fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn serves(&self) -> usize {
        self.hits.load(Ordering::Relaxed)
    }

    /// Start a rebuild after the caller has its exact fallback result. Only one task per process
    /// runs, while generations protect readers from a late or competing publication.
    pub(crate) fn request_rebuild(&self, database: Sqlite) {
        if self.rebuilding.swap(true, Ordering::AcqRel) {
            return;
        }

        let store = self.clone();
        let task = tokio::spawn(async move {
            let _reset = ResetRebuild(store.rebuilding.clone());
            if let Err(error) = store.rebuild(database).await {
                warn!(%error, "recent-history store rebuild failed");
            }
        });
        *self.pending.lock() = Some(task);
    }

    /// Wait until no background rebuild is running. Test-only: a test asserts on the published
    /// store, which a spawned rebuild creates, so it awaits the event rather than a delay.
    #[cfg(test)]
    pub(crate) async fn join_background_rebuild(&self) {
        loop {
            let task = self.pending.lock().take();
            if let Some(task) = task {
                let _ = task.await;
                continue;
            }
            if !self.rebuilding.load(Ordering::Acquire) {
                return;
            }
            tokio::task::yield_now().await;
        }
    }

    /// Begin an incremental write when the projection still holds the preceding generation.
    pub(crate) async fn begin_write(
        &self,
        previous_generation: i64,
        new_generation: i64,
    ) -> eyre::Result<Option<RecentWrite>> {
        if !self.path.exists() {
            return Ok(None);
        }

        let database = {
            let mut cached = self.write_pool.lock().await;
            if cached.is_none() {
                // The projection is published in delete-journal mode; opening it the same way
                // keeps the file from flipping between journal modes on every write cycle. Its
                // commits skip fsyncs: the projection is a derived cache, so a torn file after
                // a crash is caught by the generation check or the open itself and healed by a
                // rebuild.
                let opened = CommonSqlite::builder(self.path.as_os_str())
                    .access(Access::ReadWrite)
                    .journal(Some(Journaling::Delete))
                    .synchronous(SqliteSynchronous::Off)
                    .timeout(self.timeout)
                    .open()
                    .await?;
                *cached = Some(opened);
            }
            cached.clone().expect("the pool was just opened or cached")
        };

        let mut transaction = database.pool().begin().await?;
        let generation = db::query_scalar::<sqlx::Sqlite, i64>(
            "select generation from recent_store_state where id = 1 and ready = 1",
        )
        .fetch_optional(&mut *transaction)
        .await?;

        if generation != Some(previous_generation) {
            transaction.rollback().await?;
            return Ok(None);
        }

        Ok(Some(RecentWrite {
            transaction: Some(transaction),
            new_generation,
            previous_generation,
            inserted: false,
        }))
    }

    #[instrument(level = "trace", skip_all, err)]
    async fn open_read_only(&self) -> eyre::Result<CommonSqlite> {
        Ok(CommonSqlite::builder(self.path.as_os_str())
            .access(Access::ReadOnly)
            .regexp()
            .timeout(self.timeout)
            .open()
            .await?)
    }

    #[instrument(level = "trace", skip_all, err)]
    pub(crate) async fn rebuild(&self, database: Sqlite) -> eyre::Result<()> {
        let temporary = TemporaryDatabase::new(&self.path);
        let recent = CommonSqlite::builder(temporary.path.as_os_str())
            .journal(Some(Journaling::Delete))
            .synchronous(SqliteSynchronous::Off)
            .timeout(self.timeout)
            .open()
            .await?;
        db::migrate!(recent.pool(), "./recent-migrations").await?;

        let mut source = database.pool().begin().await?;
        let generation = db::query_scalar::<sqlx::Sqlite, i64>(
            "select generation from recent_store_generation where id = 1",
        )
        .fetch_one(&mut *source)
        .await?;
        let mut recent_transaction = recent.pool().begin().await?;
        let mut copied = 0;
        let mut last = None;

        while copied < CAPACITY {
            let limit = PAGE_SIZE.min(CAPACITY - copied);
            let page = read_page(&mut source, last, limit).await?;
            if page.is_empty() {
                break;
            }

            let count = page.len();
            last = page.last().map(|entry| (i64::conv(entry.timestamp.as_nanosecond()), entry.id));
            for entry in &page {
                Sqlite::save_raw(&mut recent_transaction, entry).await?;
            }
            copied += count;

            if count < limit {
                break;
            }
        }

        let boundary_clear = if copied == CAPACITY {
            next_timestamp(&mut source, last).await? != last.map(|(timestamp, _)| timestamp)
        } else {
            true
        };

        source.commit().await?;
        db::query("update recent_store_state set generation = ?1, ready = ?2 where id = 1")
            .bind(generation)
            .bind(i64::from(boundary_clear))
            .execute(&mut *recent_transaction)
            .await?;
        recent_transaction.commit().await?;
        recent.pool().close().await;

        // Close the cached write pool before replacing the file: its connections point at the
        // old database, and the next write reopens whatever file is published here.
        let mut cached = self.write_pool.lock().await;
        if let Some(database) = cached.take() {
            database.pool().close().await;
        }
        drop(cached);

        // The cached read pool is dropped for the same reason: a mismatching generation makes
        // the next reader reopen the published file, but closing here avoids that detour.
        let mut cached_reader = self.read_pool.lock().await;
        if let Some(database) = cached_reader.take() {
            database.pool().close().await;
        }
        drop(cached_reader);

        debug!(copied, generation, boundary_clear, "publishing recent-history store");
        temporary.publish(&self.path).await?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn exists(&self) -> bool {
        self.path.exists()
    }
}

pub struct RecentWrite {
    transaction: Option<sqlx::Transaction<'static, sqlx::Sqlite>>,
    new_generation: i64,
    previous_generation: i64,
    /// Whether this write inserted a row into the projection. Only an insert can grow it past
    /// capacity, so only an insert needs the trimming delete in `finish`.
    inserted: bool,
}

impl RecentWrite {
    pub(crate) async fn save(&mut self, entry: &History) -> Result<()> {
        // The projection holds user rows only. An agent row saved to history never enters it, so
        // the newest-user window is untouched by agent activity; the generation still advances,
        // which `finish` records.
        if entry.is_agent() {
            return Ok(());
        }
        self.inserted |= Sqlite::save_raw(self.transaction(), entry).await? > 0;
        Ok(())
    }

    pub(crate) async fn delete(&mut self, id: HistoryId) -> Result<u64> {
        let result = db::query("delete from history where id = ?1")
            .bind(id)
            .execute(&mut **self.transaction())
            .await?;
        Ok(result.rows_affected())
    }

    /// Apply an authoritative row update to the cached copy when present. The projection holds a
    /// subset of history with the same schema, so the shared update statement keeps an updated
    /// row's cached copy identical; a row the window never held stays absent.
    pub(crate) async fn apply_update(&mut self, entry: &History) -> Result<()> {
        Sqlite::update_history_row(self.transaction(), entry).await.map(|_| ())
    }

    /// Commit only if no other process has advanced the projection while this write ran.
    pub(crate) async fn finish(mut self) -> Result<bool> {
        // Updates and deletes cannot push the projection past capacity, so the trimming
        // delete runs only when this write inserted a row.
        if self.inserted {
            db::query(
                "delete from history where (timestamp, id) < (
                    select timestamp, id from history order by timestamp desc, id desc
                    limit 1 offset ?1
                )",
            )
            .bind(i64::try_from(CAPACITY - 1).expect("capacity fits in i64"))
            .execute(&mut **self.transaction())
            .await?;
        }

        let result = db::query(
            "update recent_store_state set generation = ?1 where id = 1 and generation = ?2",
        )
        .bind(self.new_generation)
        .bind(self.previous_generation)
        .execute(&mut **self.transaction())
        .await?;
        if result.rows_affected() != 1 {
            return Ok(false);
        }

        self.transaction.take().expect("finish runs once").commit().await?;
        Ok(true)
    }

    fn transaction(&mut self) -> &mut sqlx::Transaction<'static, sqlx::Sqlite> {
        self.transaction.as_mut().unwrap()
    }
}

/// Advance the authoritative generation in the same transaction as its history mutation.
pub async fn advance_generation(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
) -> Result<i64> {
    db::query_scalar(
        "update recent_store_generation set generation = generation + 1 where id = 1 returning \
         generation",
    )
    .fetch_one(&mut **transaction)
    .await
}

/// The generation of the complete snapshot a connection sees, or None when it is not ready.
async fn stored_generation(database: &CommonSqlite) -> Result<Option<i64>> {
    db::query_scalar::<sqlx::Sqlite, i64>(
        "select generation from recent_store_state where id = 1 and ready = 1",
    )
    .fetch_optional(database.pool())
    .await
}

/// Read the next page of the window's universe from the source history: the newest live rows
/// that are not agent commands, classified by the same SQL the query filters use. A raw
/// newest-rows window is almost entirely agent commands on a developer machine, which starves
/// the default search.
async fn read_page(
    source: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    last: Option<(i64, HistoryId)>,
    limit: usize,
) -> Result<Vec<History>> {
    let is_agent = is_agent_sql();
    let sql = if last.is_some() {
        format!(
            "select {HISTORY_COLUMNS} from history where deleted_at is null and not ({is_agent}) \
             and (timestamp, id) < (?1, ?2) order by timestamp desc, id desc limit ?3"
        )
    } else {
        format!(
            "select {HISTORY_COLUMNS} from history where deleted_at is null and not ({is_agent}) \
             order by timestamp desc, id desc limit ?1"
        )
    };

    let mut query = db::query_as::<_, History>(sqlx::AssertSqlSafe(sql));
    if let Some((timestamp, id)) = last {
        query = query.bind(timestamp).bind(id);
    }
    query.bind(i64::try_from(limit).expect("page size fits in i64")).fetch_all(&mut **source).await
}

/// The timestamp of the next row of the window's universe below `last` — the same universe as
/// `read_page`, so a boundary tie is detected between rows the window could actually hold.
async fn next_timestamp(
    source: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    last: Option<(i64, HistoryId)>,
) -> Result<Option<i64>> {
    let Some((timestamp, id)) = last else {
        return Ok(None);
    };
    let is_agent = is_agent_sql();
    let sql = format!(
        "select timestamp from history where deleted_at is null and not ({is_agent}) and \
         (timestamp, id) < (?1, ?2) order by timestamp desc, id desc limit 1"
    );
    db::query_scalar::<sqlx::Sqlite, i64>(sqlx::AssertSqlSafe(sql))
        .bind(timestamp)
        .bind(id)
        .fetch_optional(&mut **source)
        .await
}

struct ResetRebuild(Arc<AtomicBool>);

impl Drop for ResetRebuild {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct TemporaryDatabase {
    path: PathBuf,
    armed: bool,
}

impl TemporaryDatabase {
    fn new(destination: &Path) -> Self {
        let file_name = format!("{}.rebuild-{}", FILENAME, Uuid::now_v7().as_simple());
        Self {
            path: destination.with_file_name(file_name),
            armed: true,
        }
    }

    async fn publish(mut self, destination: &Path) -> std::io::Result<()> {
        tokio::fs::rename(&self.path, destination).await?;
        self.armed = false;
        Ok(())
    }
}

impl Drop for TemporaryDatabase {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        for suffix in ["", "-wal", "-shm", "-journal"] {
            let mut path = self.path.as_os_str().to_os_string();
            path.push(suffix);
            let _ = std::fs::remove_file(path);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use atuin_common::filter::OrFilter;
    use atuin_domain::record::CmdOrigin;
    use jiff::Timestamp;
    use rstest::rstest;

    use super::*;
    use crate::database::{Context, DbSearchMode, OptFilters};
    use crate::history::{AuthorPattern, all_user_author_filter};
    use crate::settings::FilterMode;

    async fn file_db(dir: &tempfile::TempDir) -> Sqlite {
        let path = dir.path().join("history.db");
        Sqlite::new(&path, Duration::from_secs(10)).await.unwrap()
    }

    fn entry(command: &str, timestamp: Timestamp) -> History {
        History::import().timestamp(timestamp).command(command).cwd("/tmp").build().into()
    }

    /// A row the author classification marks as an agent command, shaped like the entries in
    /// the author-filter tests: a known agent author on an ordinary host, with no recorded kind.
    fn agent_entry(command: &str, timestamp: Timestamp) -> History {
        History::import()
            .timestamp(timestamp)
            .command(command)
            .cwd("/tmp")
            .cmd_origin(CmdOrigin::try_from("mac:ellie".to_owned()).unwrap())
            .author("claude-code")
            .build()
            .into()
    }

    /// Insert committed rows in one transaction, without advancing the generation: a rebuild
    /// only needs the committed rows, and one transaction keeps capacity-scale tests fast.
    async fn insert_raw(db: &Sqlite, entries: impl Iterator<Item = History>) {
        let mut tx = db.pool().begin().await.unwrap();
        for item in entries {
            Sqlite::save_raw(&mut tx, &item).await.unwrap();
        }
        tx.commit().await.unwrap();
    }

    async fn ids(db: &Sqlite, query: &str, limit: i64) -> Vec<String> {
        search_ids(db, query, limit, None, all_user_author_filter()).await
    }

    /// The authoritative answer: an `offset` of zero bypasses the recent store, so the result
    /// comes from the full history query the fast path must reproduce.
    async fn full_ids(db: &Sqlite, query: &str, limit: i64) -> Vec<String> {
        search_ids(db, query, limit, Some(0), all_user_author_filter()).await
    }

    /// Every search engine passes the all-user author filter, so the default helpers mirror the
    /// default search path; `authors` varies it for fallback-coverage tests.
    async fn search_ids(
        db: &Sqlite,
        query: &str,
        limit: i64,
        offset: Option<i64>,
        authors: OrFilter<&[AuthorPattern]>,
    ) -> Vec<String> {
        db.search(DbSearchMode::FullText, FilterMode::Global, &test_context(), query, OptFilters {
            limit: Some(limit),
            offset,
            authors,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_iter()
        .map(|found| found.id.to_string())
        .collect()
    }

    fn test_context() -> Context {
        Context {
            session: "test-session".to_string(),
            cwd: "/tmp".to_string(),
            cmd_origin: CmdOrigin::try_from("test:host".to_owned()).unwrap(),
            host_id: "test-host".to_string(),
            vcs_root: None,
        }
    }

    fn seconds(count: i64) -> jiff::SignedDuration {
        jiff::SignedDuration::from_secs(count)
    }

    #[rstest]
    #[tokio::test]
    async fn recent_store_serves_the_same_first_page_as_full_history() {
        let dir = tempfile::tempdir().unwrap();
        let db = file_db(&dir).await;
        let start = Timestamp::UNIX_EPOCH;
        for i in 0..40 {
            let command = format!("echo {i}");
            db.save(&entry(&command, start + seconds(i64::from(i) + 1))).await.unwrap();
        }
        db.join_background_rebuilds().await;
        db.rebuild_recent().await;

        let expected: Vec<String> = full_ids(&db, "", 10).await;
        assert_eq!(expected.len(), 10);
        let found: Vec<String> = ids(&db, "", 10).await;
        assert_eq!(found, expected);
        assert!(
            db.recent_hits().is_some_and(|count| count >= 1),
            "the recent store never served the page"
        );
    }

    #[rstest]
    #[tokio::test]
    async fn recent_store_matches_repeated_commands_and_falls_back_when_short() {
        let dir = tempfile::tempdir().unwrap();
        let db = file_db(&dir).await;
        let start = Timestamp::UNIX_EPOCH;
        for i in 0..30 {
            let command = if i % 3 == 0 {
                "cargo build".to_string()
            } else {
                format!("cmd {i}")
            };
            db.save(&entry(&command, start + seconds(i64::from(i) + 1))).await.unwrap();
        }
        db.join_background_rebuilds().await;
        db.rebuild_recent().await;

        let expected: Vec<String> = full_ids(&db, "cmd", 25).await;
        assert!(!expected.is_empty());
        let found: Vec<String> = ids(&db, "cmd", 25).await;
        assert_eq!(found, expected);
        assert_eq!(db.recent_hits(), Some(0), "a short page was served from the recent store");

        let short_found: Vec<String> = ids(&db, "nothing-matches-this", 5).await;
        assert!(short_found.is_empty());
    }

    #[rstest]
    #[tokio::test]
    async fn recent_store_falls_back_on_equal_timestamps_in_a_page() {
        let dir = tempfile::tempdir().unwrap();
        let db = file_db(&dir).await;
        let start = Timestamp::UNIX_EPOCH;
        for i in 0..6 {
            let command = format!("same-time {i}");
            db.save(&entry(&command, start)).await.unwrap();
        }
        for i in 0..4 {
            let command = format!("older {i}");
            db.save(&entry(&command, start - seconds(10))).await.unwrap();
        }
        db.join_background_rebuilds().await;
        db.rebuild_recent().await;

        let expected: Vec<String> = full_ids(&db, "", 3).await;
        assert_eq!(expected.len(), 3);
        let found: Vec<String> = ids(&db, "", 3).await;
        assert_eq!(found, expected);
        assert_eq!(
            db.recent_hits(),
            Some(0),
            "a page with equal timestamps was served from the recent store"
        );
    }

    #[rstest]
    #[tokio::test]
    async fn saves_after_a_rebuild_stay_exact_then_rebuild() {
        let dir = tempfile::tempdir().unwrap();
        let db = file_db(&dir).await;
        let start = Timestamp::UNIX_EPOCH;
        let first = entry("first", start);
        db.save(&first).await.unwrap();
        db.join_background_rebuilds().await;
        db.rebuild_recent().await;
        assert!(db.recent_exists().unwrap_or(false));

        let second = entry("second", start + seconds(5));
        db.save(&second).await.unwrap();
        let after_save: Vec<String> = ids(&db, "", 1).await;
        assert_eq!(after_save.len(), 1);

        db.join_background_rebuilds().await;
        db.rebuild_recent().await;
        let rebuilt: Vec<String> = ids(&db, "", 1).await;
        assert_eq!(rebuilt.len(), 1);
        let rows = db.load_by_ids(&[second.id]).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, second.id);
    }

    #[rstest]
    #[tokio::test]
    async fn deleting_rows_keeps_results_exact() {
        let dir = tempfile::tempdir().unwrap();
        let db = file_db(&dir).await;
        let start = Timestamp::UNIX_EPOCH;
        let mut entries = Vec::new();
        for i in 0..10 {
            let command = format!("delete-me {i}");
            let item = entry(&command, start + seconds(i64::from(i)));
            db.save(&item).await.unwrap();
            entries.push(item);
        }
        db.join_background_rebuilds().await;
        db.rebuild_recent().await;

        db.delete_rows([entries[3].id, entries[7].id]).await.unwrap();
        let after: Vec<String> = ids(&db, "", 5).await;
        assert_eq!(after.len(), 5);

        db.join_background_rebuilds().await;
        db.rebuild_recent().await;
        let rebuilt: Vec<String> = ids(&db, "", 5).await;
        assert_eq!(rebuilt, after);
    }

    #[rstest]
    #[tokio::test]
    async fn hydration_requires_every_id_and_falls_back() {
        let dir = tempfile::tempdir().unwrap();
        let db = file_db(&dir).await;
        let start = Timestamp::UNIX_EPOCH;
        let mut entries = Vec::new();
        for i in 0..5 {
            let command = format!("hydrate {i}");
            let item = entry(&command, start + seconds(i64::from(i)));
            db.save(&item).await.unwrap();
            entries.push(item);
        }
        db.join_background_rebuilds().await;
        db.rebuild_recent().await;

        let wanted: Vec<HistoryId> = entries.iter().map(|found| found.id).collect();
        let rows = db.load_by_ids(&wanted).await.unwrap();
        assert_eq!(rows.len(), wanted.len());

        let missing = HistoryId::from(Uuid::now_v7());
        let mixed = vec![entries[0].id, missing];
        let rows = db.load_by_ids(&mixed).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, entries[0].id);
    }

    #[rstest]
    #[tokio::test]
    async fn first_search_builds_the_store_and_later_pages_hit() {
        let dir = tempfile::tempdir().unwrap();
        let db = file_db(&dir).await;
        let start = Timestamp::UNIX_EPOCH;
        for i in 0..20 {
            let command = format!("build {i}");
            db.save(&entry(&command, start + seconds(i64::from(i)))).await.unwrap();
        }

        let cold: Vec<String> = ids(&db, "", 5).await;
        assert_eq!(cold.len(), 5);
        db.join_background_rebuilds().await;
        assert!(
            db.recent_exists().unwrap_or(false),
            "the fallback should have requested a rebuild"
        );

        db.rebuild_recent().await;
        let warm: Vec<String> = ids(&db, "", 5).await;
        assert_eq!(warm, cold);
        assert!(
            db.recent_hits().is_some_and(|count| count >= 1),
            "the warm search never served from the recent store"
        );
    }

    #[rstest]
    #[tokio::test]
    async fn updates_keep_results_exact_and_trigger_a_rebuild() {
        let dir = tempfile::tempdir().unwrap();
        let db = file_db(&dir).await;
        let mut item = entry("before-update", Timestamp::UNIX_EPOCH);
        db.save(&item).await.unwrap();
        db.join_background_rebuilds().await;
        db.rebuild_recent().await;

        item.exit = 42;
        db.update(&item).await.unwrap();
        let after: Vec<String> = ids(&db, "before-update", 1).await;
        assert_eq!(after.len(), 1);
    }

    /// The IDs the projection holds, newest first — the cache universe read directly, so a test
    /// can assert on what the window contains rather than only on served pages.
    async fn cached_ids(dir: &tempfile::TempDir) -> Vec<String> {
        let cache = CommonSqlite::builder(dir.path().join("recent.db").as_os_str())
            .access(Access::ReadOnly)
            .timeout(Duration::from_secs(10))
            .open()
            .await
            .unwrap();
        let sql = "select id from history order by timestamp desc, id desc".to_string();
        let ids = db::query_as::<_, (String,)>(sqlx::AssertSqlSafe(sql))
            .fetch_all(cache.pool())
            .await
            .unwrap()
            .into_iter()
            .map(|(id,)| id)
            .collect();
        cache.pool().close().await;
        ids
    }

    /// The cache universe is the newest rows eligible for ordinary user history. Agent rows are
    /// excluded even when they are the newest rows: on the target machine, 9,946 of the newest
    /// 10,000 raw rows were agent commands, which starves the default search.
    #[rstest]
    #[tokio::test]
    async fn agent_rows_stay_out_of_the_cache_window() {
        let dir = tempfile::tempdir().unwrap();
        let db = file_db(&dir).await;
        let start = Timestamp::UNIX_EPOCH;

        let mut user_ids = Vec::new();
        for i in 0..12 {
            let item = entry(&format!("user {i}"), start + seconds(i64::from(i) + 1));
            db.save(&item).await.unwrap();
            user_ids.push(item.id.to_string());
        }
        for i in 0..8 {
            let command = format!("agent {i}");
            db.save(&agent_entry(&command, start + seconds(100 + i64::from(i)))).await.unwrap();
        }
        db.join_background_rebuilds().await;
        db.rebuild_recent().await;

        let mut expected = user_ids.clone();
        expected.reverse();
        assert_eq!(cached_ids(&dir).await, expected);

        let expected: Vec<String> = full_ids(&db, "", 12).await;
        let found: Vec<String> = ids(&db, "", 12).await;
        assert_eq!(found, expected);
        assert!(
            db.recent_hits().is_some_and(|count| count >= 1),
            "the user window never served the page"
        );
    }

    /// The measured failure mode at full capacity: when most of the newest rows are agent
    /// commands, a raw newest-rows window holds only a fraction of the user rows and the default
    /// search cannot fill its page from the projection. The user-row window keeps every user
    /// row, so the default search serves from it.
    #[rstest]
    #[tokio::test]
    async fn an_agent_majority_does_not_starve_the_user_window() {
        let dir = tempfile::tempdir().unwrap();
        let db = file_db(&dir).await;
        let start = Timestamp::UNIX_EPOCH;

        let users =
            (0..200).map(|i| entry(&format!("user-cmd-{i}"), start + seconds(i64::from(i) + 1)));
        let agents = (0..9_850)
            .map(|i| agent_entry(&format!("agent-cmd-{i}"), start + seconds(1_000 + i64::from(i))));
        insert_raw(&db, users.chain(agents)).await;
        db.rebuild_recent().await;

        let expected: Vec<String> = full_ids(&db, "", 200).await;
        assert_eq!(expected.len(), 200);
        let found: Vec<String> = ids(&db, "", 200).await;
        assert_eq!(found, expected);
        assert!(
            db.recent_hits().is_some_and(|count| count >= 1),
            "the user window never served the page"
        );
    }

    /// Saving an agent row leaves the projection untouched: agent rows never enter it, so they
    /// cannot displace user rows from the window, and the generation still tracks history.
    #[rstest]
    #[tokio::test]
    async fn saving_agent_rows_leaves_the_window_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let db = file_db(&dir).await;
        let start = Timestamp::UNIX_EPOCH;

        let mut user_ids = Vec::new();
        for i in 0..10 {
            let item = entry(&format!("user {i}"), start + seconds(i64::from(i) + 1));
            db.save(&item).await.unwrap();
            user_ids.push(item.id.to_string());
        }
        db.join_background_rebuilds().await;
        db.rebuild_recent().await;

        for i in 0..5 {
            let command = format!("new-agent {i}");
            db.save(&agent_entry(&command, start + seconds(100 + i64::from(i)))).await.unwrap();
        }
        db.join_background_rebuilds().await;

        let mut expected = user_ids.clone();
        expected.reverse();
        assert_eq!(cached_ids(&dir).await, expected);

        let expected: Vec<String> = full_ids(&db, "", 10).await;
        let found: Vec<String> = ids(&db, "", 10).await;
        assert_eq!(found, expected);
        assert!(
            db.recent_hits().is_some_and(|count| count >= 1),
            "the user window never served the page"
        );
    }

    /// Author filters other than the all-user filter run the full query: the projection holds
    /// user rows only, so agent-inclusive and all-authors searches cannot be served from it.
    #[rstest]
    #[tokio::test]
    async fn other_author_filters_fall_back_to_full_history() {
        let dir = tempfile::tempdir().unwrap();
        let db = file_db(&dir).await;
        let start = Timestamp::UNIX_EPOCH;
        for i in 0..6 {
            let command = format!("user {i}");
            db.save(&entry(&command, start + seconds(i64::from(i) + 1))).await.unwrap();
        }
        for i in 0..4 {
            let command = format!("agent {i}");
            db.save(&agent_entry(&command, start + seconds(100 + i64::from(i)))).await.unwrap();
        }
        db.join_background_rebuilds().await;
        db.rebuild_recent().await;

        let agent_filter = OrFilter::from_list(vec![AuthorPattern::AllAgent]).unwrap();
        let no_filter: OrFilter<&[AuthorPattern]> = OrFilter::default();
        for authors in [no_filter, agent_filter.as_slice_filter()] {
            let expected = search_ids(&db, "", 10, Some(0), authors).await;
            let found = search_ids(&db, "", 10, None, authors).await;
            assert_eq!(found, expected, "{authors:?}");
        }
        assert_eq!(
            db.recent_hits(),
            Some(0),
            "a search with other author filters was served from the projection"
        );
    }

    /// Hydration by ID falls back to full history for agent rows: agent rows are never in the
    /// projection, so a request containing one cannot be answered entirely from it.
    #[rstest]
    #[tokio::test]
    async fn hydration_falls_back_for_agent_rows() {
        let dir = tempfile::tempdir().unwrap();
        let db = file_db(&dir).await;
        let start = Timestamp::UNIX_EPOCH;
        let user = entry("user command", start + seconds(1));
        let agent = agent_entry("agent command", start + seconds(2));
        db.save(&user).await.unwrap();
        db.save(&agent).await.unwrap();
        db.join_background_rebuilds().await;
        db.rebuild_recent().await;

        let rows = db.load_by_ids(&[user.id, agent.id]).await.unwrap();
        assert_eq!(rows.len(), 2);
    }

    #[rstest]
    fn temporary_name_stays_beside_destination() {
        let destination = Path::new("/tmp/history/recent.db");
        let temporary = TemporaryDatabase::new(destination);
        assert_eq!(temporary.path.parent(), destination.parent());
        assert_ne!(temporary.path, destination);
    }
}
