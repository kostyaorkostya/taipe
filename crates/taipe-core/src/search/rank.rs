use super::TimeKey;
use crate::index::SessionHandle;

const K1: f64 = 1.2;
const B: f64 = 0.75;
/// How many of the best BM25 matches are reranked with recency.
const RECENCY_TOP: usize = 100;
const RECENCY_WEIGHT: f64 = 0.2;

/// A match as ranking sees it, kept in the search's arena.
pub(super) struct Match<'a> {
    pub key: TimeKey,
    /// The main session a search collapsed by session groups the match by.
    pub main_session: Option<SessionHandle>,
    /// Non-overlapping occurrences of each term, the terms sorted by their
    /// bytes.
    pub tf: &'a [u32],
    pub chars: usize,
}

/// Orders `matches` for [`Order::Relevance`](super::Order::Relevance),
/// returning each one's index into `matches` with its score, best first.
///
/// BM25 runs over the matches alone: every match holds every term, so each
/// term's document frequency is the number of matches and IDF is the same
/// for every term, leaving term frequency and length. The best
/// [`RECENCY_TOP`] are then reranked by a blend with their rank in time;
/// the rest keep their BM25 order below them. Ties go to the newer
/// [`DocId`](crate::index::DocId).
pub(super) fn rank(matches: &[Match<'_>]) -> Vec<(usize, f32)> {
    if matches.is_empty() {
        return Vec::new();
    }
    #[allow(clippy::cast_precision_loss, reason = "lengths far below 2^52")]
    let average = matches
        .iter()
        .map(|matched| matched.chars as f64)
        .sum::<f64>()
        / matches.len() as f64;
    let mut scored: Vec<(usize, f64)> = matches
        .iter()
        .enumerate()
        .map(|(i, matched)| (i, bm25(matched, average)))
        .collect();
    let by_score = |a: &(usize, f64), b: &(usize, f64)| {
        b.1.total_cmp(&a.1)
            .then_with(|| matches[b.0].key.doc.cmp(&matches[a.0].key.doc))
    };
    scored.sort_by(by_score);
    let best = scored.first().map_or(0.0, |&(_, score)| score);
    let scale = |score: f64| {
        if best > 0.0 {
            (1.0 - RECENCY_WEIGHT) * score / best
        } else {
            0.0
        }
    };
    let top = scored.len().min(RECENCY_TOP);
    let mut by_time: Vec<usize> = (0..top).collect();
    by_time.sort_by_key(|&i| matches[scored[i].0].key);
    let mut recency = vec![1.0; top];
    if top > 1 {
        for (place, &i) in by_time.iter().enumerate() {
            #[allow(clippy::cast_precision_loss, reason = "at most RECENCY_TOP")]
            let rank = place as f64 / (top - 1) as f64;
            recency[i] = rank;
        }
    }
    for (i, entry) in scored.iter_mut().enumerate() {
        entry.1 = scale(entry.1)
            + if i < top {
                RECENCY_WEIGHT * recency[i]
            } else {
                0.0
            };
    }
    scored[..top].sort_by(by_score);
    #[allow(clippy::cast_possible_truncation, reason = "scores are in [0, 1]")]
    scored
        .into_iter()
        .map(|(i, score)| (i, score as f32))
        .collect()
}

fn bm25(matched: &Match<'_>, average: f64) -> f64 {
    #[allow(clippy::cast_precision_loss, reason = "lengths far below 2^52")]
    let norm = K1 * (1.0 - B + B * matched.chars as f64 / average);
    matched
        .tf
        .iter()
        .map(|&tf| {
            let tf = f64::from(tf);
            tf * (K1 + 1.0) / (tf + norm)
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::{Match, RECENCY_TOP, rank};
    use crate::index::{DocId, Timestamp};
    use crate::log::Lsn;
    use crate::search::TimeKey;

    fn matched(lsn: u64, ts: i64, tf: &[u32], chars: usize) -> Match<'_> {
        Match {
            key: TimeKey::new(
                Some(Timestamp(ts)),
                DocId {
                    lsn: Lsn(lsn),
                    n: 0,
                },
            ),
            main_session: None,
            tf,
            chars,
        }
    }

    fn order(matches: &[Match<'_>]) -> Vec<usize> {
        rank(matches).into_iter().map(|(i, _)| i).collect()
    }

    #[test]
    fn more_occurrences_and_shorter_texts_rank_higher() {
        let matches = [
            matched(1, 0, &[1], 100),
            matched(2, 0, &[3], 100),
            matched(3, 0, &[1], 60),
        ];
        let ranked = rank(&matches);
        assert_eq!(ranked[0].0, 1);
        assert!(ranked.windows(2).all(|w| w[0].1 >= w[1].1));
    }

    #[test]
    fn recency_breaks_close_scores() {
        let matches = [matched(1, 100, &[1], 50), matched(2, 0, &[1], 50)];
        assert_eq!(order(&matches), [0, 1]);
    }

    #[test]
    fn equal_matches_go_to_the_newer_doc() {
        let same = [matched(1, 5, &[1], 50), matched(2, 5, &[1], 50)];
        assert_eq!(order(&same)[0], 1);
    }

    #[test]
    fn only_the_top_is_reranked_and_scores_stay_monotone() {
        let matches: Vec<_> = (0..RECENCY_TOP + 50)
            .map(|i| {
                let lsn = u64::try_from(i).unwrap();
                matched(lsn + 1, -i64::try_from(i).unwrap(), &[1], 10 + i)
            })
            .collect();
        let ranked = rank(&matches);
        assert_eq!(ranked.len(), matches.len());
        assert!(ranked.windows(2).all(|w| w[0].1 >= w[1].1));
        assert_eq!(ranked[RECENCY_TOP].0, RECENCY_TOP);
    }
}
