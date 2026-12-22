use crate::hash::hex_digest;
use crate::rules::conflict_name;
use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileMeta {
    pub size: u64,
    pub mtime_ns: i64,
    pub hash: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EntryState {
    Absent,
    Tombstone,
    File(FileMeta),
    Dir,
}

impl EntryState {
    pub fn kind_code(&self) -> u32 {
        match self {
            Self::Absent => 0,
            Self::File(_) => 1,
            Self::Dir => 2,
            Self::Tombstone => 3,
        }
    }

    pub fn is_absent_like(&self) -> bool {
        matches!(self, Self::Absent | Self::Tombstone)
    }
}

pub fn content_eq(left: &EntryState, right: &EntryState) -> bool {
    if left.is_absent_like() && right.is_absent_like() {
        return true;
    }
    match (left, right) {
        (EntryState::Dir, EntryState::Dir) => true,
        (EntryState::File(a), EntryState::File(b)) => a.size == b.size && a.hash == b.hash,
        _ => false,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientIntent {
    Put(FileMeta),
    Mkdir,
    Remove,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ServerDecision {
    Apply,
    AlreadyConverged,
    /// Server keeps current state; client reconciles local toward server.
    RejectAndPullServer,
    SaveAsConflict { conflict_path: String },
    RejectPathTypeConflict,
}

pub fn decide_server_op(
    path: &str,
    base: &EntryState,
    server: &EntryState,
    intent: &ClientIntent,
    device: &str,
    delete_propagation: bool,
    reserved: &mut BTreeSet<String>,
) -> Result<ServerDecision, String> {
    match intent {
        ClientIntent::Put(meta) => {
            if let EntryState::File(existing) = server {
                if existing.hash == meta.hash && existing.size == meta.size {
                    return Ok(ServerDecision::AlreadyConverged);
                }
            }
            if server.is_absent_like() {
                // Either brand new file, or server deleted since base (restore/protect
                // or modify-wins). Clients that saw a remote delete and had no local
                // modification apply the tombstone locally rather than sending Put.
                return Ok(ServerDecision::Apply);
            }
            if matches!(server, EntryState::Dir) {
                return Ok(ServerDecision::RejectPathTypeConflict);
            }
            if content_eq(base, server) {
                return Ok(ServerDecision::Apply);
            }
            let conflict_path = conflict_name(path, device, &hex_digest(&meta.hash), reserved)?;
            Ok(ServerDecision::SaveAsConflict { conflict_path })
        }
        ClientIntent::Mkdir => {
            if matches!(server, EntryState::Dir) {
                return Ok(ServerDecision::AlreadyConverged);
            }
            if server.is_absent_like() {
                return Ok(ServerDecision::Apply);
            }
            Ok(ServerDecision::RejectPathTypeConflict)
        }
        ClientIntent::Remove => {
            if server.is_absent_like() {
                return Ok(ServerDecision::AlreadyConverged);
            }
            if !delete_propagation {
                return Ok(ServerDecision::RejectAndPullServer);
            }
            if content_eq(base, server) {
                Ok(ServerDecision::Apply)
            } else {
                // Remote modified while client deleted: modification wins.
                Ok(ServerDecision::RejectAndPullServer)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(id: u8) -> FileMeta {
        FileMeta { size: u64::from(id) * 100, mtime_ns: 1_000, hash: [id; 32] }
    }

    #[test]
    fn apply_when_server_matches_base_or_unchanged() {
        let base = EntryState::File(file(1));
        let mut reserved = BTreeSet::new();
        assert_eq!(
            decide_server_op("a.txt", &base, &base, &ClientIntent::Put(file(2)), "pc", true, &mut reserved).unwrap(),
            ServerDecision::Apply
        );
        assert_eq!(
            decide_server_op("a.txt", &base, &EntryState::Tombstone, &ClientIntent::Put(file(2)), "pc", true, &mut reserved).unwrap(),
            ServerDecision::Apply
        );
        assert_eq!(
            decide_server_op("a.txt", &base, &EntryState::File(file(2)), &ClientIntent::Put(file(2)), "pc", true, &mut reserved).unwrap(),
            ServerDecision::AlreadyConverged
        );
    }

    #[test]
    fn concurrent_modifications_produce_single_conflict_copy() {
        let base = EntryState::File(file(1));
        let mut reserved = BTreeSet::from(["a.txt".to_string()]);
        let decision = decide_server_op("a.txt", &base, &EntryState::File(file(3)), &ClientIntent::Put(file(2)), "pc-2", true, &mut reserved).unwrap();
        match decision {
            ServerDecision::SaveAsConflict { conflict_path } => {
                assert!(conflict_path.starts_with("a（冲突-pc-2-0202020202"));
                assert!(reserved.contains(&conflict_path));
            }
            other => panic!("expected conflict copy, got {other:?}"),
        }
    }

    #[test]
    fn deletion_rules_respect_policy_and_remote_modification() {
        let base = EntryState::File(file(1));
        let mut reserved = BTreeSet::new();
        assert_eq!(
            decide_server_op("a.txt", &base, &base, &ClientIntent::Remove, "pc", false, &mut reserved).unwrap(),
            ServerDecision::RejectAndPullServer
        );
        assert_eq!(
            decide_server_op("a.txt", &base, &base, &ClientIntent::Remove, "pc", true, &mut reserved).unwrap(),
            ServerDecision::Apply
        );
        assert_eq!(
            decide_server_op("a.txt", &base, &EntryState::File(file(9)), &ClientIntent::Remove, "pc", true, &mut reserved).unwrap(),
            ServerDecision::RejectAndPullServer
        );
    }

    #[test]
    fn exhaustive_states_never_panic_or_lose_convergence_safety() {
        let states = [
            EntryState::Absent,
            EntryState::Tombstone,
            EntryState::File(file(1)),
            EntryState::File(file(2)),
            EntryState::Dir,
        ];
        let intents = [
            ClientIntent::Put(file(1)),
            ClientIntent::Put(file(3)),
            ClientIntent::Mkdir,
            ClientIntent::Remove,
        ];
        for policy in [false, true] {
            for base in &states {
                for server in &states {
                    for intent in &intents {
                        let mut reserved = BTreeSet::new();
                        let first = decide_server_op("dir/x", base, server, intent, "pc", policy, &mut reserved).unwrap();
                        let mut reserved2 = BTreeSet::new();
                        let second = decide_server_op("dir/x", base, server, intent, "pc", policy, &mut reserved2).unwrap();
                        assert_eq!(first, second, "decision must be deterministic");
                        if matches!(intent, ClientIntent::Put(_)) {
                            assert_ne!(first, ServerDecision::RejectAndPullServer, "Put is never dropped silently");
                        }
                    }
                }
            }
        }
    }
}
