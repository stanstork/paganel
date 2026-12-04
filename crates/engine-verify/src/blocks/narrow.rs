use super::{
    BlockStats, KeyRange, Narrowed,
    lanes::Lanes,
    plan::{column_plan, normal_sql},
    segments::{Grid, Segment, differing, merge, split},
    side::{DEFAULT_QUERY_WAIT, Probe, TIMEOUT_MARGIN},
};
use crate::{error::VerifyError, pair::SideSpecs, profile::BlockProfile};
use connectors::sql::metadata::table::TableMetadata;
use engine_core::{drivers::DriverRef, plan::pair::PairSpec};
use std::{collections::BTreeSet, time::Instant};
use tracing::info;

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
        (Probe::Empty, Probe::Empty) => return Ok(Narrowed::Match(BlockStats::default())),
        (Probe::Range(lo, hi), Probe::Empty) | (Probe::Empty, Probe::Range(lo, hi)) => (lo, hi),
        (Probe::Range(l1, h1), Probe::Range(l2, h2)) => (l1.min(l2), h1.max(h2)),
    };

    let grid = Grid::new(lo, hi);
    let (a, b) = tokio::try_join!(source.level0(&grid), target.level0(&grid))?;
    profile.level0 = lap(&mut mark);

    let mut stats = BlockStats {
        rows: [
            a.values().map(|h| h.rows).sum(),
            b.values().map(|h| h.rows).sum(),
        ],
        segments: a.keys().chain(b.keys()).collect::<BTreeSet<_>>().len() as u64,
        ..BlockStats::default()
    };
    let mut current = differing(&a, &b, |seg| grid.range(seg))?;

    // Segment grace: drop segments whose writes were still in flight.
    if !current.is_empty() && !spec.grace.is_zero() {
        info!(pair = %spec.name, segments = current.len(), grace = ?spec.grace, "re-checking differing segments after grace");
        tokio::time::sleep(spec.grace).await;
        mark = Instant::now();
        let ranges: Vec<KeyRange> = current.iter().map(|s| s.range).collect();
        current = recompare(&source, &target, &ranges, &mut stats).await?;
        profile.rounds += lap(&mut mark);
    }

    // Wide differences: narrowing would only add round trips.
    let total = stats.rows[0].max(stats.rows[1]);
    let differing_rows: u64 = current.iter().map(|s| s.rows).sum();
    if differing_rows.saturating_mul(2) > total {
        info!(pair = %spec.name, differing_rows, total, "differences span over half the rows; reading those segments in full");
        return Ok(finish(
            current.into_iter().map(|s| s.range).collect(),
            stats,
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
        current = recompare(&source, &target, &children, &mut stats).await?;
        profile.rounds += lap(&mut mark);
    }

    Ok(finish(leaves, stats))
}

/// Fingerprint `segments` again on both sides; keep those that still differ.
async fn recompare(
    source: &Lanes<'_>,
    target: &Lanes<'_>,
    ranges: &[KeyRange],
    stats: &mut BlockStats,
) -> Result<Vec<Segment>, VerifyError> {
    let (a, b) = tokio::try_join!(source.ranges(ranges), target.ranges(ranges))?;
    stats.rounds += 1;
    stats.segments += ranges.len() as u64;
    differing(&a, &b, |id| {
        usize::try_from(id)
            .ok()
            .and_then(|i| ranges.get(i).copied())
    })
}

fn finish(ranges: Vec<KeyRange>, mut stats: BlockStats) -> Narrowed {
    let ranges = merge(ranges);
    stats.leaf_ranges = ranges.len() as u64;
    if ranges.is_empty() {
        Narrowed::Match(stats)
    } else {
        Narrowed::Leaves { ranges, stats }
    }
}

/// The time since `mark`, restarting it.
fn lap(mark: &mut Instant) -> std::time::Duration {
    let elapsed = mark.elapsed();
    *mark = Instant::now();
    elapsed
}
