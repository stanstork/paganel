use crate::{
    HashSpec,
    blocks::{KeyRange, MAX_RANGES_PER_QUERY, segments::Grid, side::Side},
    error::VerifyError,
};
use connectors::sql::{
    checksum::{NormalColumn, SegmentHash, Segments},
    metadata::table::TableMetadata,
};
use engine_core::{drivers::DriverRef, plan::pair::PairSide};
use futures_util::future::try_join_all;
use std::{
    collections::BTreeMap,
    future::Future,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

/// One side's block-mode sessions, fingerprinting in parallel. The first
/// session also runs the pre-flight, the key probe and the leaf read.
pub(super) struct Lanes<'a> {
    first: Side<'a>,
    rest: Vec<Side<'a>>,
    /// Fingerprint queries finished so far, for progress lines.
    done: AtomicUsize,
}

impl<'a> Lanes<'a> {
    pub(super) fn new(
        name: &'static str,
        drivers: &'a [DriverRef],
        side: &'a PairSide,
        meta: &'a TableMetadata,
        spec: &'a HashSpec,
        columns: Vec<NormalColumn>,
        wait: Duration,
    ) -> Result<Self, VerifyError> {
        let Some((first_driver, rest_drivers)) = drivers.split_first() else {
            return Err(VerifyError::InitializationError(format!(
                "{name} side: no block-mode session"
            )));
        };

        let rest = rest_drivers
            .iter()
            .map(|d| Side::new(name, d, side, meta, spec, columns.clone(), wait))
            .collect::<Result<_, _>>()?;
        let first = Side::new(name, first_driver, side, meta, spec, columns, wait)?;

        Ok(Self {
            first,
            rest,
            done: AtomicUsize::new(0),
        })
    }

    pub(super) fn first(&self) -> &Side<'a> {
        &self.first
    }

    /// Fingerprint queries this side has finished, over all phases.
    pub(super) fn done(&self) -> usize {
        self.done.load(Ordering::Relaxed)
    }

    /// Queries [`Self::level0`] runs: one per lane, but never more lanes than
    /// segments.
    pub(super) fn level0_queries(&self, grid: &Grid) -> usize {
        grid.lanes(self.len()).len()
    }

    /// Level 0, one query per lane, each over a contiguous run of whole
    /// segments.
    pub(super) async fn level0(
        &self,
        grid: &Grid,
    ) -> Result<BTreeMap<i64, SegmentHash>, VerifyError> {
        let segments = Segments::Grid {
            lo: grid.lo,
            width: grid.width,
        };
        let parts = try_join_all(
            self.all()
                .zip(grid.lanes(self.len()))
                .enumerate()
                // The first lane also counts the rows with a NULL key.
                .map(|(lane, (side, keys))| {
                    self.counted(side.fingerprint(&segments, keys, lane == 0))
                }),
        )
        .await?;
        Ok(by_segment(parts))
    }

    /// `ranges`, numbered by position, at most [`MAX_RANGES_PER_QUERY`] per
    /// query; the queries are dealt out to the lanes in turn.
    pub(super) async fn ranges(
        &self,
        ranges: &[KeyRange],
    ) -> Result<BTreeMap<i64, SegmentHash>, VerifyError> {
        let lanes = self.len();
        let parts = try_join_all(self.all().enumerate().map(|(lane, side)| async move {
            let mut hashes = Vec::new();
            for (chunk_idx, chunk) in ranges
                .chunks(MAX_RANGES_PER_QUERY)
                .enumerate()
                .skip(lane)
                .step_by(lanes)
            {
                let base = chunk_idx * MAX_RANGES_PER_QUERY;
                let query = Segments::Ranges(
                    chunk
                        .iter()
                        .enumerate()
                        .map(|(i, &(lo, hi))| ((base + i) as i64, lo, hi))
                        .collect(),
                );
                hashes.extend(
                    self.counted(side.fingerprint(&query, (None, None), false))
                        .await?,
                );
            }
            Ok::<_, VerifyError>(hashes)
        }))
        .await?;
        Ok(by_segment(parts))
    }

    /// `query`, counted in [`Self::done`] once it finishes.
    async fn counted<T>(&self, query: impl Future<Output = T>) -> T {
        let result = query.await;
        self.done.fetch_add(1, Ordering::Relaxed);
        result
    }

    fn all(&self) -> impl Iterator<Item = &Side<'a>> {
        std::iter::once(&self.first).chain(&self.rest)
    }

    fn len(&self) -> usize {
        1 + self.rest.len()
    }
}

/// Lanes cover disjoint segments, so no segment comes back twice.
fn by_segment(parts: Vec<Vec<SegmentHash>>) -> BTreeMap<i64, SegmentHash> {
    parts
        .into_iter()
        .flatten()
        .map(|hash| (hash.seg, hash))
        .collect()
}
