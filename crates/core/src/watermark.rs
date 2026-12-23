use std::collections::BTreeSet;

/// Tracks contiguous completion of server revisions. Out-of-order downloads or
/// applies never advance `last_server_rev` past an unfinished revision.
#[derive(Clone, Debug)]
pub struct RevTracker {
    last_committed: i64,
    completed: BTreeSet<i64>,
}

impl RevTracker {
    pub fn new(last_committed: i64) -> Self {
        Self { last_committed, completed: BTreeSet::new() }
    }

    pub fn last_committed(&self) -> i64 {
        self.last_committed
    }

    pub fn complete(&mut self, rev: i64) -> i64 {
        if rev > self.last_committed {
            self.completed.insert(rev);
        }
        while self.completed.remove(&(self.last_committed + 1)) {
            self.last_committed += 1;
        }
        self.last_committed
    }

    pub fn pending_completed(&self) -> Vec<i64> {
        self.completed.iter().copied().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn advances_only_across_contiguous_completed_revisions() {
        let mut tracker = RevTracker::new(10);
        assert_eq!(tracker.complete(12), 10);
        assert_eq!(tracker.complete(14), 10);
        assert_eq!(tracker.complete(11), 12);
        assert_eq!(tracker.complete(15), 12);
        assert_eq!(tracker.complete(13), 15);
        assert_eq!(tracker.complete(3), 15);
        assert!(tracker.pending_completed().is_empty());
    }
}
