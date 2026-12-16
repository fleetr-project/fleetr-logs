//! Sparse index over segments: one entry per segment (never per
//! record), keyed by stream identity, labels, and the segment's time
//! range. A query returns the segments that *may* contain matching
//! records; the caller then scans those segments and filters records
//! exactly. There is deliberately no full-text index (PLAN.md).

use crate::ring::SegmentSummary;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexEntry {
    pub pod: String,
    pub container: String,
    pub labels: BTreeMap<String, String>,
    pub summary: SegmentSummary,
}

#[derive(Debug, Default, Clone)]
pub struct Query {
    /// Exact Pod name, if set.
    pub pod: Option<String>,
    /// Label subset: an entry matches only if it carries every pair.
    pub labels: BTreeMap<String, String>,
    /// Inclusive time window over record timestamps, milliseconds.
    pub from_ms: u64,
    pub to_ms: u64,
}

#[derive(Debug, Default)]
pub struct SparseIndex {
    entries: Vec<IndexEntry>,
}

impl SparseIndex {
    pub fn new() -> SparseIndex {
        SparseIndex::default()
    }

    pub fn add(&mut self, entry: IndexEntry) {
        self.entries.push(entry);
    }

    /// Drop every entry for one stream (retention at the aggregator
    /// tier removes index entries with their segments).
    pub fn remove_stream(&mut self, pod: &str, container: &str) {
        self.entries
            .retain(|e| !(e.pod == pod && e.container == container));
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Entries whose Pod/labels match and whose time range overlaps the
    /// query window. Overlap is inclusive on both ends: a segment whose
    /// newest record is exactly `from_ms` may contain a match.
    pub fn query(&self, query: &Query) -> Vec<&IndexEntry> {
        self.entries
            .iter()
            .filter(|e| {
                query.pod.as_deref().is_none_or(|pod| e.pod == pod)
                    && query.labels.iter().all(|(k, v)| e.labels.get(k) == Some(v))
                    && e.summary.min_ts_ms <= query.to_ms
                    && e.summary.max_ts_ms >= query.from_ms
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(pod: &str, app: &str, min: u64, max: u64, base: u64) -> IndexEntry {
        IndexEntry {
            pod: pod.into(),
            container: "app".into(),
            labels: BTreeMap::from([("app".to_string(), app.to_string())]),
            summary: SegmentSummary {
                base_seq: base,
                count: 10,
                bytes: 512,
                min_ts_ms: min,
                max_ts_ms: max,
            },
        }
    }

    fn index() -> SparseIndex {
        let mut ix = SparseIndex::new();
        ix.add(entry("web-0", "web", 1000, 2000, 0));
        ix.add(entry("web-0", "web", 2001, 3000, 10));
        ix.add(entry("db-0", "db", 1000, 3000, 0));
        ix
    }

    #[test]
    fn query_filters_by_label_subset_and_time_overlap() {
        let ix = index();
        let q = Query {
            labels: BTreeMap::from([("app".to_string(), "web".to_string())]),
            from_ms: 1500,
            to_ms: 2500,
            ..Query::default()
        };
        let got: Vec<u64> = ix.query(&q).iter().map(|e| e.summary.base_seq).collect();
        assert_eq!(got, vec![0, 10]);
        // A label value nobody carries matches nothing.
        let q = Query {
            labels: BTreeMap::from([("app".to_string(), "nope".to_string())]),
            from_ms: 0,
            to_ms: u64::MAX,
            ..Query::default()
        };
        assert!(ix.query(&q).is_empty());
    }

    #[test]
    fn time_window_boundaries_are_inclusive() {
        let ix = index();
        // Window touching only the first web segment's last millisecond.
        let q = Query {
            pod: Some("web-0".into()),
            from_ms: 2000,
            to_ms: 2000,
            ..Query::default()
        };
        let got: Vec<u64> = ix.query(&q).iter().map(|e| e.summary.base_seq).collect();
        assert_eq!(got, vec![0]);
        // Window entirely after every segment matches nothing.
        let q = Query {
            from_ms: 3001,
            to_ms: 4000,
            ..Query::default()
        };
        assert!(ix.query(&q).is_empty());
    }

    #[test]
    fn remove_stream_drops_only_that_stream() {
        let mut ix = index();
        ix.remove_stream("web-0", "app");
        assert_eq!(ix.len(), 1);
        let q = Query {
            from_ms: 0,
            to_ms: u64::MAX,
            ..Query::default()
        };
        assert_eq!(ix.query(&q)[0].pod, "db-0");
    }
}
