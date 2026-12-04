mod lanes;
mod narrow;
mod plan;
mod preflight;
mod segments;
mod side;

use crate::{error::VerifyError, pair::SideSpecs, profile::BlockProfile};
use connectors::{session::SessionSettings, sql::metadata::table::TableMetadata};
use engine_core::{drivers::DriverRef, plan::pair::PairSpec};
use futures_util::future::try_join_all;
use model::{core::value::Value, execution::connection::Connection};
use std::time::Instant;
use tracing::info;

/// Ranges per query, in fingerprints and leaf reads.
pub(crate) const MAX_RANGES_PER_QUERY: usize = 200;

/// A closed range of first-key values.
pub(crate) type KeyRange = (i64, i64);

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BlockStats {
    pub rounds: u32,      // fingerprint rounds after level 0
    pub segments: u64,    // segments compared over all levels
    pub rows: [u64; 2],   // rows per side at level 0
    pub leaf_ranges: u64, // ranges handed to the leaf read
}

#[derive(Debug)]
pub(crate) enum Narrowed {
    Match(BlockStats),
    Leaves {
        ranges: LeafRanges,
        stats: BlockStats,
    },
    Fallback(String),
}

/// The key ranges left to read, as each side binds them: the same ranges,
/// as key values of each side's own type. `nulls`: the rows whose first key
/// is NULL differ too, and are read as well.
#[derive(Debug)]
pub(crate) struct LeafRanges {
    pub source: Vec<(Value, Value)>,
    pub target: Vec<(Value, Value)>,
    pub nulls: bool,
}

pub(crate) struct BlockRun {
    pub source: DriverRef,
    pub target: DriverRef,
    pub narrowed: Narrowed,
}

/// Open `lanes` sessions per side and narrow the pair down to the key ranges
/// that differ. The leaf read reuses each side's first session.
pub(crate) async fn run(
    spec: &PairSpec,
    specs: &SideSpecs,
    source_meta: &TableMetadata,
    target_meta: &TableMetadata,
) -> Result<BlockRun, VerifyError> {
    let settings = SessionSettings {
        statement_timeout: spec.block.statement_timeout,
    };
    let lanes = spec.block.lanes.max(1);
    let mut profile = BlockProfile::default();
    let start = Instant::now();
    let (mut sources, mut targets) = tokio::try_join!(
        sessions(&spec.source.connection, &settings, lanes),
        sessions(&spec.target.connection, &settings, lanes),
    )?;
    profile.sessions = start.elapsed();

    let narrowed = narrow::narrow(
        spec,
        specs,
        source_meta,
        target_meta,
        &sources,
        &targets,
        &mut profile,
    )
    .await?;
    profile.log(&spec.name, lanes);
    if let Narrowed::Match(stats) | Narrowed::Leaves { stats, .. } = &narrowed {
        info!(
            pair = %spec.name,
            lanes,
            rounds = stats.rounds,
            segments = stats.segments,
            leaf_ranges = stats.leaf_ranges,
            source_rows = stats.rows[0],
            target_rows = stats.rows[1],
            "block mode",
        );
    }
    // The other lanes' sessions close here.
    Ok(BlockRun {
        source: sources.swap_remove(0),
        target: targets.swap_remove(0),
        narrowed,
    })
}

async fn sessions(
    connection: &Connection,
    settings: &SessionSettings,
    lanes: usize,
) -> Result<Vec<DriverRef>, VerifyError> {
    Ok(try_join_all((0..lanes).map(|_| DriverRef::open_session(connection, settings))).await?)
}
