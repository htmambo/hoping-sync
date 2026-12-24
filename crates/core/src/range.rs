#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RangeSet {
    ranges: Vec<(u64, u64)>,
}

impl RangeSet {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_ranges<I: IntoIterator<Item = (u64, u64)>>(ranges: I) -> Self {
        let mut set = Self::new();
        for (start, end) in ranges {
            set.insert(start, end);
        }
        set
    }

    pub fn insert(&mut self, mut start: u64, mut end: u64) {
        if start >= end {
            return;
        }
        let mut merged = Vec::with_capacity(self.ranges.len() + 1);
        let mut placed = false;
        for &(s, e) in &self.ranges {
            if e < start {
                merged.push((s, e));
            } else if end < s {
                if !placed {
                    merged.push((start, end));
                    placed = true;
                }
                merged.push((s, e));
            } else {
                start = start.min(s);
                end = end.max(e);
            }
        }
        if !placed {
            merged.push((start, end));
        }
        self.ranges = merged;
    }

    pub fn ranges(&self) -> &[(u64, u64)] {
        &self.ranges
    }

    pub fn covered_bytes(&self) -> u64 {
        self.ranges.iter().map(|(s, e)| e - s).sum()
    }

    pub fn covers(&self, start: u64, end: u64) -> bool {
        start >= end || self.ranges.iter().any(|&(s, e)| s <= start && end <= e)
    }

    pub fn is_complete(&self, total_size: u64) -> bool {
        self.covered_bytes() == total_size && self.covers(0, total_size)
    }

    pub fn missing_ranges(&self, total_size: u64) -> Vec<(u64, u64)> {
        let mut missing = Vec::new();
        let mut pos = 0u64;
        for &(s, e) in &self.ranges {
            if s >= total_size {
                break;
            }
            if pos < s {
                missing.push((pos, s));
            }
            pos = pos.max(e);
        }
        if pos < total_size {
            missing.push((pos, total_size));
        }
        missing
    }

    /// Batch equivalent of calling [`RangeSet::insert`] for every pair, merging
    /// sorted batches in linear time instead of O(n) shifting per insertion.
    pub fn insert_sorted_batch<I: IntoIterator<Item = (u64, u64)>>(&mut self, ranges: I) {
        let mut incoming: Vec<(u64, u64)> = ranges.into_iter().filter(|(s, e)| s < e).collect();
        if incoming.is_empty() {
            return;
        }
        incoming.sort_unstable_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
        let mut merged_incoming: Vec<(u64, u64)> = Vec::with_capacity(incoming.len());
        for (s, e) in incoming {
            if let Some(last) = merged_incoming.last_mut() {
                if s <= last.1 {
                    if e > last.1 {
                        last.1 = e;
                    }
                    continue;
                }
            }
            merged_incoming.push((s, e));
        }
        let mut out: Vec<(u64, u64)> = Vec::with_capacity(self.ranges.len() + merged_incoming.len());
        let (mut i, mut j) = (0usize, 0usize);
        while i < self.ranges.len() || j < merged_incoming.len() {
            let next = if i < self.ranges.len() && (j >= merged_incoming.len() || self.ranges[i].0 < merged_incoming[j].0) {
                let r = self.ranges[i];
                i += 1;
                r
            } else {
                let r = merged_incoming[j];
                j += 1;
                r
            };
            if let Some(last) = out.last_mut() {
                if next.0 <= last.1 {
                    if next.1 > last.1 {
                        last.1 = next.1;
                    }
                    continue;
                }
            }
            out.push(next);
        }
        self.ranges = out;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merges_overlapping_and_adjacent_ranges() {
        let mut set = RangeSet::new();
        set.insert(10, 20);
        set.insert(30, 40);
        set.insert(20, 30);
        assert_eq!(set.ranges(), &[(10, 40)]);
        set.insert(15, 18);
        assert_eq!(set.ranges(), &[(10, 40)]);
        set.insert(0, 100);
        assert_eq!(set.ranges(), &[(0, 100)]);
        assert!(set.is_complete(100));
        assert!(set.missing_ranges(100).is_empty());
    }

    #[test]
    fn randomized_insertions_match_bitmap_oracle() {
        let total = 4096u64;
        let mut bitmap = vec![false; total as usize];
        let mut set = RangeSet::new();
        let mut state = 0x12345678_9abcdef0u64;
        for _ in 0..2000 {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            let start = (state >> 32) % total;
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            let end = (start + (state >> 32) % 256).min(total);
            set.insert(start, end);
            for byte in &mut bitmap[start as usize..end as usize] {
                *byte = true;
            }
        }
        let expected_missing = (0..total)
            .filter(|&i| !bitmap[i as usize])
            .fold(Vec::new(), |mut acc: Vec<(u64, u64)>, byte| {
                if let Some(last) = acc.last_mut() {
                    if last.1 == byte {
                        last.1 += 1;
                        return acc;
                    }
                }
                acc.push((byte, byte + 1));
                acc
            });
        assert_eq!(set.missing_ranges(total), expected_missing);
        assert_eq!(set.covered_bytes() as usize, bitmap.iter().filter(|b| **b).count());
    }

    #[test]
    fn insert_sorted_batch_matches_sequential_insert() {
        let mut a = RangeSet::new();
        let mut b = RangeSet::new();
        let initial = [(5, 10), (20, 30), (1, 3)];
        for (s, e) in initial {
            a.insert(s, e);
            b.insert(s, e);
        }
        let batch = [(15, 20), (10, 15), (40, 50), (28, 45), (2, 2), (60, 80), (0, 1), (79, 85), (100, 90)];
        for &(s, e) in &batch {
            a.insert(s, e);
        }
        b.insert_sorted_batch(batch);
        assert_eq!(a.ranges(), b.ranges());
        let empty: [(u64, u64); 0] = [];
        b.insert_sorted_batch(empty);
        assert_eq!(a.ranges(), b.ranges());
    }
}
