use super::{
    BlockStats, KeyRange, LeafRanges, MAX_RANGES_PER_QUERY, Narrowed,
    lanes::Lanes,
    plan::{column_plan, normal_sql},
    segments::{Grid, Segment, differing, merge, split},
    side::{DEFAULT_QUERY_WAIT, Probe, TIMEOUT_MARGIN},
};
use crate::{error::VerifyError, pair::SideSpecs, profile::BlockProfile};
use connectors::sql::{
    checksum::{ColumnKind, NULL_SEGMENT, bound_of},
    metadata::table::TableMetadata,
};
use engine_core::{drivers::DriverRef, plan::pair::PairSpec};
use std::{
    collections::BTreeSet,
    future::Future,
    time::{Duration, Instant},
};
use tracing::info;

/// How often a running phase logs its progress. Its queries return nothing
/// until they finish, so without this a long level 0 is silent.
const HEARTBEAT: Duration = Duration::from_secs(5);

pub(super) async fn narrow(
    spec: &PairSpec,
    specs: &SideSpecs,
    source_meta: &TableMetadata,
    target_meta: &TableMetadata,
    source_drivers: &[DriverRef],
    target_drivers: &[DriverRef],
    profile: &mut BlockProfile,
) -> Result<Narrowed, VerifyError> {
    let (Some(source_driver), Some(target_driver)) =
        (source_drivers.first(), target_drivers.first())
    else {
        return Err(VerifyError::InitializationError(
            "block mode needs a session per side".into(),
        ));
    };
    let plan = match column_plan(
        specs,
        source_meta,
        target_meta,
        normal_sql(source_driver),
        normal_sql(target_driver),
    ) {
        Ok(plan) => plan,
        Err(reason) => return Ok(Narrowed::Fallback(reason)),
    };

    let wait = spec
        .block
        .statement_timeout
        .map_or(DEFAULT_QUERY_WAIT, |t| t + TIMEOUT_MARGIN);
    let source = Lanes::new(
        "source",
        source_drivers,
        &spec.source,
        source_meta,
        &specs.source,
        plan.source,
        wait,
    )?;
    let target = Lanes::new(
        "target",
        target_drivers,
        &spec.target,
        target_meta,
        &specs.target,
        plan.target,
        wait,
    )?;

    // Pre-flight: the SQL must say what the reader says.
    let mut mark = Instant::now();
    let (a, b) = tokio::try_join!(
        source.first().preflight(&plan.families),
        target.first().preflight(&plan.families)
    )?;
    profile.preflight = lap(&mut mark);
    if let Some(reason) = a.or(b) {
        return Ok(Narrowed::Fallback(format!("pre-flight: {reason}")));
    }

    // Level 0 covers both sides' key ranges.
    let (a, b) = tokio::try_join!(source.first().key_range(), target.first().key_range())?;
    profile.probe = lap(&mut mark);
    let (lo, hi) = match (a, b) {
        (Probe::Unsupported(reason), _) | (_, Probe::Unsupported(reason)) => {
            return Ok(Narrowed::Fallback(reason));
        }
        // No key that isn't NULL: level 0 still compares the NULL ones.
        (Probe::Empty, Probe::Empty) => (0, 0),
        (Probe::Range(lo, hi), Probe::Empty) | (Probe::Empty, Probe::Range(lo, hi)) => (lo, hi),
        (Probe::Range(l1, h1), Probe::Range(l2, h2)) => (l1.min(l2), h1.max(h2)),
    };

    let keys = [source.first().key.kind, target.first().key.kind];
    let grid = Grid::new(lo, hi);
    let queries = source.level0_queries(&grid) + target.level0_queries(&grid);

    info!(
        pair = %spec.name,
        segments = grid.count,
        queries,
        "level 0: fingerprinting both tables",
    );

    let (a, b) = watched(&spec.name, "level 0", &source, &target, queries, async {
        tokio::try_join!(source.level0(&grid), target.level0(&grid))
    })
    .await?;
    profile.level0 = lap(&mut mark);

    let mut stats = BlockStats {
        rows: [
            a.values().map(|h| h.rows).sum(),
            b.values().map(|h| h.rows).sum(),
        ],
        segments: a.keys().chain(b.keys()).collect::<BTreeSet<_>>().len() as u64,
        ..BlockStats::default()
    };

    // Rows with a NULL first key have no key range: they're compared as one
    // segment and, if it differs, read whole by the leaf read.
    let (mut a, mut b) = (a, b);
    let (null_a, null_b) = (a.remove(&NULL_SEGMENT), b.remove(&NULL_SEGMENT));
    let nulls = !matches!((null_a, null_b), (Some(x), Some(y)) if (x.rows, x.h1, x.h2) == (y.rows, y.h1, y.h2))
        && (null_a.is_some() || null_b.is_some());
    let null_rows = if nulls {
        null_a
            .map_or(0, |h| h.rows)
            .max(null_b.map_or(0, |h| h.rows))
    } else {
        0
    };
    let mut current = differing(&a, &b, |seg| grid.range(seg))?;

    info!(
        pair = %spec.name,
        differing = current.len(),
        elapsed_s = profile.level0.as_secs(),
        "level 0: done",
    );

    // Segment grace: drop segments whose writes were still in flight.
    if !current.is_empty() && !spec.grace.is_zero() {
        info!(pair = %spec.name, segments = current.len(), grace = ?spec.grace, "re-checking differing segments after grace");
        tokio::time::sleep(spec.grace).await;
        mark = Instant::now();
        let ranges: Vec<KeyRange> = current.iter().map(|s| s.range).collect();
        current = recompare(
            &spec.name,
            "grace re-check",
            &source,
            &target,
            &ranges,
            &mut stats,
        )
        .await?;
        profile.rounds += lap(&mut mark);
    }

    // Wide differences: narrowing would only add round trips.
    let total = stats.rows[0].max(stats.rows[1]);
    let differing_rows: u64 = current.iter().map(|s| s.rows).sum::<u64>() + null_rows;
    if differing_rows.saturating_mul(2) > total {
        info!(pair = %spec.name, differing_rows, total, "differences span over half the rows; reading those segments in full");
        return Ok(finish(
            current.into_iter().map(|s| s.range).collect(),
            stats,
            keys,
            nulls,
        ));
    }

    let mut leaves = Vec::new();
    while !current.is_empty() {
        let mut children = Vec::new();
        for seg in current {
            if seg.rows > spec.block.leaf_rows && seg.range.0 < seg.range.1 {
                children.extend(split(seg.range));
            } else {
                leaves.push(seg.range);
            }
        }
        if children.is_empty() {
            break;
        }
        mark = Instant::now();
        let round = format!("round {}", stats.rounds + 1);
        current = recompare(&spec.name, &round, &source, &target, &children, &mut stats).await?;
        profile.rounds += lap(&mut mark);
    }

    Ok(finish(leaves, stats, keys, nulls))
}

/// Fingerprint `segments` again on both sides; keep those that still differ.
async fn recompare(
    pair: &str,
    phase: &str,
    source: &Lanes<'_>,
    target: &Lanes<'_>,
    ranges: &[KeyRange],
    stats: &mut BlockStats,
) -> Result<Vec<Segment>, VerifyError> {
    let queries = 2 * ranges.len().div_ceil(MAX_RANGES_PER_QUERY);

    info!(
        pair = %pair,
        ranges = ranges.len(),
        queries,
        "{phase}: fingerprinting ranges"
    );

    let started = Instant::now();
    let (a, b) = watched(pair, phase, source, target, queries, async {
        tokio::try_join!(source.ranges(ranges), target.ranges(ranges))
    })
    .await?;
    stats.rounds += 1;
    stats.segments += ranges.len() as u64;
    let found = differing(&a, &b, |id| {
        usize::try_from(id)
            .ok()
            .and_then(|i| ranges.get(i).copied())
    })?;

    info!(
        pair = %pair,
        differing = found.len(),
        elapsed_s = started.elapsed().as_secs(),
        "{phase}: done",
    );

    Ok(found)
}

/// Run `work`, logging every [`HEARTBEAT`] how many of its `queries` (both
/// sides together) have finished.
async fn watched<T>(
    pair: &str,
    phase: &str,
    source: &Lanes<'_>,
    target: &Lanes<'_>,
    queries: usize,
    work: impl Future<Output = Result<T, VerifyError>>,
) -> Result<T, VerifyError> {
    let before = source.done() + target.done();
    let started = Instant::now();
    let mut work = std::pin::pin!(work);
    let mut beat = tokio::time::interval_at(tokio::time::Instant::now() + HEARTBEAT, HEARTBEAT);

    loop {
        tokio::select! {
            result = &mut work => return result,
            _ = beat.tick() => info!(
                pair = %pair,
                queries_done = source.done() + target.done() - before,
                queries,
                elapsed_s = started.elapsed().as_secs(),
                "{phase}: fingerprinting",
            ),
        }
    }
}

/// The leaf read's ranges, as each side binds them. `nulls`: the NULL-key
/// segment differs, so its rows are read too.
fn finish(
    ranges: Vec<KeyRange>,
    mut stats: BlockStats,
    keys: [ColumnKind; 2],
    nulls: bool,
) -> Narrowed {
    let ranges = merge(ranges);
    stats.leaf_ranges = ranges.len() as u64 + u64::from(nulls);

    if ranges.is_empty() && !nulls {
        return Narrowed::Match(stats);
    }

    let bounds = |kind| {
        ranges
            .iter()
            .map(|&(lo, hi)| (bound_of(kind, lo), bound_of(kind, hi)))
            .collect()
    };

    Narrowed::Leaves {
        ranges: LeafRanges {
            source: bounds(keys[0]),
            target: bounds(keys[1]),
            nulls,
        },
        stats,
    }
}

/// The time since `mark`, restarting it.
fn lap(mark: &mut Instant) -> std::time::Duration {
    let elapsed = mark.elapsed();
    *mark = Instant::now();
    elapsed
}
