//! Kafka's `simple` assignor of share groups (KIP-932, `SimpleAssignor` with its homogeneous and heterogeneous
//! builders): partitions spread evenly over the members, a partition shared by several members only when there are
//! more members than partitions, and as much of the current assignment kept as balance allows.

use std::collections::{BTreeMap, BTreeSet};

use super::Tp;

/// The assignor's name, as Kafka's `ShareGroupDescribe` reports it.
pub(crate) const NAME: &str = "simple";

/// Assigns `partitions` to `members`, starting from `current` (each member's assignment so far; partitions not in
/// `partitions` are dropped). Every member gets an entry.
///
/// Kafka's rules, in its order:
///
/// 1. Each partition wants `sharing = ⌈members / partitions⌉` members: 1 while members are no more than partitions,
///    so a partition is shared only when there are more members than partitions.
/// 2. Member `i` (in the order of `members`) wants `⌈s·(i+1)⌉ − ⌈s·i⌉` partitions, `s = sharing · partitions /
///    members`: the `sharing · partitions` places split as evenly as whole numbers allow, no two counts more than one
///    apart. Kafka computes `s` in floating point; here the same ceilings are taken in whole numbers, exactly.
/// 3. Each member keeps what it holds of `partitions`, up to its count.
/// 4. A partition held by more than `sharing` members loses the extra ones.
/// 5. Every partition with room, in order, goes to members below their count, taken round-robin; a partition every
///    such member already holds stays short, as in Kafka.
///
/// Kafka walks its maps in hash order where it chooses which to keep, drop or fill; here every choice is by order
/// (the lowest partitions kept, the last members dropped from a partition, members by their place in `members`), so
/// the same input always gives the same output, and an assignment this computed is kept as it is.
pub(crate) fn assign(
    partitions: &[Tp],
    members: &[String],
    current: &BTreeMap<String, BTreeSet<Tp>>,
) -> BTreeMap<String, BTreeSet<Tp>> {
    let mut held: Vec<BTreeSet<Tp>> = vec![BTreeSet::new(); members.len()];
    let (m, p) = (members.len(), partitions.len());
    if m > 0 && p > 0 {
        let sharing = m.div_ceil(p);
        let places = sharing * p;
        // ⌈places·k / m⌉, the ceiling of Kafka's `s·k`.
        let upto = |k: usize| (places * k).div_ceil(m);
        let wants: Vec<usize> = (0..m).map(|i| upto(i + 1) - upto(i)).collect();
        let valid: BTreeSet<Tp> = partitions.iter().copied().collect();
        // 3: what each holds of the partitions, the lowest first, up to its count.
        for (i, id) in members.iter().enumerate() {
            if let Some(had) = current.get(id) {
                held[i] = had.intersection(&valid).copied().take(wants[i]).collect();
            }
        }
        // 4: no partition held by more than `sharing` members.
        let mut by_partition: BTreeMap<Tp, Vec<usize>> = partitions.iter().map(|tp| (*tp, Vec::new())).collect();
        for (i, tps) in held.iter().enumerate() {
            for tp in tps {
                by_partition.get_mut(tp).expect("a valid partition").push(i);
            }
        }
        for (tp, holders) in &mut by_partition {
            while holders.len() > sharing {
                let i = holders.pop().expect("more than sharing");
                held[i].remove(tp);
            }
        }
        // 5: fill, round-robin over the members below their count.
        let mut unfilled: Vec<usize> = (0..m).filter(|&i| held[i].len() < wants[i]).collect();
        let mut cursor = 0;
        for (tp, holders) in &mut by_partition {
            let mut misses = 0;
            while holders.len() < sharing && !unfilled.is_empty() && misses < unfilled.len() {
                if cursor >= unfilled.len() {
                    cursor = 0;
                }
                let i = unfilled[cursor];
                if holders.contains(&i) {
                    cursor += 1;
                    misses += 1;
                    continue;
                }
                held[i].insert(*tp);
                holders.push(i);
                misses = 0;
                if held[i].len() >= wants[i] {
                    unfilled.remove(cursor);
                } else {
                    cursor += 1;
                }
            }
        }
    }
    members.iter().cloned().zip(held).collect()
}

#[cfg(test)]
mod tests;
