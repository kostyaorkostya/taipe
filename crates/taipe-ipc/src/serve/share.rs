use std::cmp::Ordering;
use std::num::NonZeroU64;
use std::time::Duration;

/// A channel's part of a server's time, as a weight against the other
/// channels' weights.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Share(NonZeroU64);

impl Share {
    /// The share of a channel served alone.
    pub const WHOLE: Self = Self(NonZeroU64::MAX);

    /// Splits a server's time into the rest and `fraction` of it, each
    /// within 2^-64 of its exact part. Returns `None` unless `fraction` is
    /// above 0 and below 1.
    pub fn split(fraction: f64) -> Option<(Self, Self)> {
        if !(fraction > 0.0 && fraction < 1.0) {
            return None;
        }
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "the product is in (0, 2^64) and is to be truncated"
        )]
        let part = NonZeroU64::new((fraction * Self::TWO_POW_64) as u64).unwrap_or(NonZeroU64::MIN);
        let rest = NonZeroU64::MIN.saturating_add(!part.get());
        Some((Self(rest), Self(part)))
    }

    const TWO_POW_64: f64 = 18_446_744_073_709_551_616.0;

    fn weight(self) -> u64 {
        self.0.get()
    }
}

/// Identifies a channel among those one server serves, in the order they
/// were bound.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct ChannelId(pub(crate) usize);

/// A channel's weighted run time, `units + rest / weight`: a run of `t` ns
/// adds `t · 2^64 / weight`, and a raise at a choice only increases it.
#[derive(Clone, Copy, PartialEq, Eq, Default, Debug)]
pub(crate) struct Charge {
    units: u128,
    rest: u64,
}

impl Charge {
    fn add(&mut self, ns: u64, weight: u64) {
        let n = u128::from(self.rest) + (u128::from(ns) << 64);
        let weight = u128::from(weight);
        self.units += n / weight;
        self.rest = u64::try_from(n % weight).expect("a remainder is below its weight");
    }

    fn cmp(self, weight: u64, other: Self, other_weight: u64) -> Ordering {
        self.units.cmp(&other.units).then_with(|| {
            (u128::from(self.rest) * u128::from(other_weight))
                .cmp(&(u128::from(other.rest) * u128::from(weight)))
        })
    }

    fn raised_to(other: Self, other_weight: u64, weight: u64) -> Self {
        let scaled = u128::from(other.rest) * u128::from(weight);
        let rest = scaled.div_ceil(u128::from(other_weight));
        if rest == u128::from(weight) {
            Self {
                units: other.units + 1,
                rest: 0,
            }
        } else {
            Self {
                units: other.units,
                rest: u64::try_from(rest).expect("a raised remainder is below its weight"),
            }
        }
    }
}

/// The charges of a server's channels and the choice between them.
#[derive(Default, Debug)]
pub(crate) struct Shares(Vec<(u64, Charge)>);

impl Shares {
    pub(crate) fn add(&mut self, share: Share) -> ChannelId {
        self.0.push((share.weight(), Charge::default()));
        ChannelId(self.0.len() - 1)
    }

    /// Returns the waiting channel with the lowest charge, ties going to the
    /// one bound first.
    pub(crate) fn pick(&self, waiting: impl Fn(ChannelId) -> bool) -> Option<ChannelId> {
        let mut lowest: Option<(ChannelId, u64, Charge)> = None;
        for (index, &(weight, charge)) in self.0.iter().enumerate() {
            let id = ChannelId(index);
            if waiting(id)
                && lowest.is_none_or(|(_, low_weight, low)| {
                    charge.cmp(weight, low, low_weight) == Ordering::Less
                })
            {
                lowest = Some((id, weight, charge));
            }
        }
        lowest.map(|(id, _, _)| id)
    }

    /// Raises each channel not waiting to the lowest waiting charge, then
    /// picks as [`Self::pick`] does.
    pub(crate) fn choose(&mut self, waiting: impl Fn(ChannelId) -> bool) -> Option<ChannelId> {
        let picked = self.pick(&waiting)?;
        let (low_weight, low) = self.0[picked.0];
        for (index, (weight, charge)) in self.0.iter_mut().enumerate() {
            if !waiting(ChannelId(index)) && charge.cmp(*weight, low, low_weight) == Ordering::Less
            {
                *charge = Charge::raised_to(low, low_weight, *weight);
            }
        }
        Some(picked)
    }

    /// Charges `channel` a run of `ran`, counted as at least 1 ns.
    pub(crate) fn charge(&mut self, channel: ChannelId, ran: Duration) {
        let ns = u64::try_from(ran.as_nanos()).unwrap_or(u64::MAX).max(1);
        let (weight, charge) = &mut self.0[channel.0];
        charge.add(ns, *weight);
    }

    #[cfg(test)]
    pub(crate) fn charges(&self) -> Vec<Charge> {
        self.0.iter().map(|&(_, charge)| charge).collect()
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const F: ChannelId = ChannelId(0);
    const B: ChannelId = ChannelId(1);

    fn shares(weights: &[Share]) -> Shares {
        let mut shares = Shares::default();
        for &share in weights {
            shares.add(share);
        }
        shares
    }

    fn halves() -> (Share, Share) {
        Share::split(0.5).unwrap()
    }

    fn ns(ns: u64) -> Duration {
        Duration::from_nanos(ns)
    }

    /// Runs one choice among `waiting`, charging the pick `cost(pick)`.
    fn step(
        shares: &mut Shares,
        waiting: &[ChannelId],
        cost: impl Fn(ChannelId) -> u64,
    ) -> Option<ChannelId> {
        let picked = shares.choose(|id| waiting.contains(&id))?;
        shares.charge(picked, ns(cost(picked)));
        Some(picked)
    }

    /// The exact `⌊fraction · 2^64⌋` of a finite `fraction` in (0, 1).
    fn exact_part(fraction: f64) -> u128 {
        let bits = fraction.to_bits();
        let exponent = i32::try_from((bits >> 52) & 0x7ff).unwrap();
        let (mantissa, exponent) = if exponent == 0 {
            (bits & ((1 << 52) - 1), -1074)
        } else {
            ((bits & ((1 << 52) - 1)) | (1 << 52), exponent - 1075)
        };
        let shift = exponent + 64;
        if shift >= 0 {
            u128::from(mantissa) << shift
        } else if shift > -128 {
            u128::from(mantissa) >> -shift
        } else {
            0
        }
    }

    #[test]
    fn every_share_the_key_admits_splits_within_2_pow_minus_64() {
        let two_pow_64 = 1_u128 << 64;
        for fraction in [
            f64::MIN_POSITIVE,
            5e-324,
            1.0 / Share::TWO_POW_64,
            0.5,
            1.0 - f64::EPSILON / 2.0,
            0.1,
            0.9,
        ] {
            let (rest, part) = Share::split(fraction).unwrap();
            let expected = exact_part(fraction).max(1);
            assert_eq!(u128::from(part.weight()), expected, "{fraction}");
            assert_eq!(
                u128::from(rest.weight()) + u128::from(part.weight()),
                two_pow_64,
                "{fraction}"
            );
        }
        assert_eq!(Share::split(5e-324).unwrap().1.weight(), 1);
        assert_eq!(Share::split(5e-324).unwrap().0.weight(), u64::MAX);
        assert_eq!(
            Share::split(1.0 - f64::EPSILON / 2.0).unwrap().0.weight(),
            1 << 11
        );
        for refused in [0.0, 1.0, f64::NAN, -0.5, 1.5, f64::INFINITY] {
            assert_eq!(Share::split(refused), None, "{refused}");
        }
    }

    #[test]
    fn ties_go_to_the_channel_bound_first() {
        let (rest, part) = halves();
        let mut shares = shares(&[rest, part]);
        assert_eq!(step(&mut shares, &[F, B], |_| 10), Some(F));
        assert_eq!(step(&mut shares, &[F, B], |_| 10), Some(B));
        assert_eq!(step(&mut shares, &[B, F], |_| 10), Some(F));
        assert_eq!(shares.pick(|_| false), None);
        assert_eq!(shares.choose(|_| false), None);
    }

    #[test]
    fn the_lowest_waiting_charge_runs() {
        let (rest, part) = halves();
        let mut shares = shares(&[rest, part]);
        shares.charge(F, ns(30));
        shares.charge(B, ns(20));
        assert_eq!(shares.pick(|_| true), Some(B));
        assert_eq!(shares.pick(|id| id == F), Some(F));
    }

    #[test]
    fn two_saturated_channels_share_in_the_configured_ratio_within_one_request() {
        for fraction in [0.5, 0.25, 0.9] {
            let (front, backup) = Share::split(fraction).unwrap();
            let (w_f, w_b) = (u128::from(front.weight()), u128::from(backup.weight()));
            let mut shares = shares(&[front, backup]);
            let cost = |id: ChannelId, n: u64| if id == F { 7 + n % 5 } else { 13 + n % 3 };
            let (mut sum_f, mut sum_b) = (0_u128, 0_u128);
            let mut costliest = 0_u128;
            for n in 0..20_000 {
                let picked = step(&mut shares, &[F, B], |id| cost(id, n)).unwrap();
                let ran = u128::from(cost(picked, n));
                if picked == F {
                    sum_f += ran;
                    costliest = costliest.max(ran * w_b);
                } else {
                    sum_b += ran;
                    costliest = costliest.max(ran * w_f);
                }
                let (weighted_f, weighted_b) = (sum_f * w_b, sum_b * w_f);
                assert!(
                    weighted_f.abs_diff(weighted_b) <= costliest,
                    "{fraction}: {sum_f} against {sum_b} after {n}"
                );
            }
        }
    }

    #[test]
    fn a_channel_idle_for_long_then_saturated_gets_no_more_than_its_share() {
        let (backup, front) = Share::split(0.25).unwrap();
        let mut shares = shares(&[front, backup]);
        for _ in 0..10_000 {
            assert_eq!(step(&mut shares, &[B], |_| 9), Some(B));
        }
        let (mut thirds_f, mut thirds_b) = (0_u64, 0_u64);
        for _ in 0..10_000 {
            let cost = |id| if id == F { 5 } else { 9 };
            let picked = step(&mut shares, &[F, B], cost).unwrap();
            if picked == F {
                thirds_f += 12 * cost(F);
            } else {
                thirds_b += 4 * cost(B);
            }
            assert!(
                thirds_f <= thirds_b + 2 * 12 * 5,
                "{thirds_f} against {thirds_b}"
            );
        }
        assert!(thirds_b <= thirds_f + 2 * 4 * 9);
    }

    /// Runs the front once at `front_cost`, then backup calls of 10 with the
    /// front idle for `idle` calls, then waiting. Returns how many backup
    /// calls ran from the one running when the front arrived until the
    /// front's next run.
    fn calls_waited_after(front_cost: u64, idle: usize) -> usize {
        let (rest, part) = halves();
        let mut shares = shares(&[rest, part]);
        let cost = |id| if id == F { front_cost } else { 10 };
        assert_eq!(step(&mut shares, &[F, B], cost), Some(F));
        for _ in 0..idle {
            assert_eq!(step(&mut shares, &[B], cost), Some(B));
        }
        let mut waited = 1;
        while step(&mut shares, &[F, B], cost) == Some(B) {
            waited += 1;
        }
        waited
    }

    #[test]
    fn a_request_after_a_costly_run_waits_for_its_lead_and_one_call() {
        assert_eq!(calls_waited_after(500, 2), 49);
        assert_eq!(calls_waited_after(1, 2), 1);

        let (rest, part) = halves();
        let mut shares = shares(&[rest, part]);
        let cost = |id| if id == F { 5 } else { 10 };
        assert_eq!(step(&mut shares, &[F, B], cost), Some(F));
        for _ in 0..10 {
            assert_eq!(step(&mut shares, &[B], cost), Some(B));
        }
        assert_eq!(step(&mut shares, &[F, B], cost), Some(F));
    }

    #[test]
    fn a_tiny_share_orders_without_overflow() {
        let second = 1_000_000_000;
        for (fraction, rare) in [(5e-324, B), (1.0 - f64::EPSILON / 2.0, F)] {
            let (front, backup) = Share::split(fraction).unwrap();
            let mut shares = shares(&[front, backup]);
            let first = step(&mut shares, &[F, B], |_| second).unwrap();
            assert_eq!(first, F);
            if rare == B {
                assert_eq!(step(&mut shares, &[F, B], |_| second), Some(B));
            }
            let common = if rare == B { F } else { B };
            for _ in 0..1_000_000 {
                assert_eq!(step(&mut shares, &[F, B], |_| second), Some(common));
            }
            let charges = shares.charges();
            assert_ne!(charges[0], charges[1]);
        }
    }

    #[test]
    fn one_extreme_run_fits_a_charge() {
        let mut charge = Charge::default();
        charge.add(u64::MAX, 1);
        assert_eq!(
            charge,
            Charge {
                units: u128::from(u64::MAX) << 64,
                rest: 0
            }
        );
        let mut charge = Charge {
            units: 0,
            rest: u64::MAX - 1,
        };
        charge.add(u64::MAX, u64::MAX);
        assert_eq!(
            charge,
            Charge {
                units: 1 << 64,
                rest: u64::MAX - 1
            }
        );

        let mut shares = shares(&[Share::WHOLE]);
        shares.charge(F, Duration::MAX);
        shares.charge(F, Duration::ZERO);
        let mut expected = Charge::default();
        expected.add(u64::MAX, u64::MAX);
        expected.add(1, u64::MAX);
        assert_eq!(shares.charges(), [expected]);
    }

    #[test]
    fn a_clamp_raises_and_never_lowers() {
        let (rest, part) = Share::split(0.3).unwrap();
        let mut shares = shares(&[rest, part, Share::WHOLE]);
        shares.charge(ChannelId(0), ns(70));
        shares.charge(ChannelId(1), ns(5));
        let before = shares.charges();
        assert_eq!(shares.choose(|id| id == ChannelId(1)), Some(ChannelId(1)));
        let after = shares.charges();
        assert_eq!(after[0], before[0]);
        assert_eq!(after[1], before[1]);
        assert_raised(&shares, ChannelId(2), ChannelId(1));

        shares.charge(ChannelId(1), ns(100));
        assert_eq!(shares.choose(|id| id == ChannelId(0)), Some(ChannelId(0)));
        assert_eq!(shares.charges()[1], after[1].after(&shares, 1, 100));
        assert_raised(&shares, ChannelId(2), ChannelId(0));
    }

    impl Charge {
        fn after(mut self, shares: &Shares, channel: usize, ns: u64) -> Self {
            self.add(ns, shares.0[channel].0);
            self
        }

        /// The charge one `1 / weight` of a unit below this one.
        fn just_below(self, weight: u64) -> Self {
            if self.rest == 0 {
                Self {
                    units: self.units - 1,
                    rest: weight - 1,
                }
            } else {
                Self {
                    units: self.units,
                    rest: self.rest - 1,
                }
            }
        }
    }

    /// Asserts that `raised` is at or above `to`, by less than `1 / weight`
    /// of a unit.
    fn assert_raised(shares: &Shares, raised: ChannelId, to: ChannelId) {
        let (weight, charge) = shares.0[raised.0];
        let (to_weight, to_charge) = shares.0[to.0];
        assert_ne!(charge.cmp(weight, to_charge, to_weight), Ordering::Less);
        assert_eq!(
            charge.just_below(weight).cmp(weight, to_charge, to_weight),
            Ordering::Less
        );
    }

    #[test]
    fn a_raise_onto_a_whole_unit_carries() {
        let to = Charge { units: 4, rest: 2 };
        assert_eq!(Charge::raised_to(to, 3, 5), Charge { units: 4, rest: 4 });
        let to = Charge { units: 4, rest: 0 };
        assert_eq!(Charge::raised_to(to, 3, 5), Charge { units: 4, rest: 0 });
        let to = Charge {
            units: 4,
            rest: u64::MAX - 1,
        };
        assert_eq!(
            Charge::raised_to(to, u64::MAX, 2),
            Charge { units: 5, rest: 0 }
        );
    }

    #[derive(Debug, Clone)]
    struct Choice {
        waiting: Vec<bool>,
        cost: u64,
    }

    fn fraction() -> impl Strategy<Value = f64> {
        prop_oneof![
            8 => 0.01_f64..0.99,
            1 => Just(5e-324),
            1 => Just(1.0 - f64::EPSILON / 2.0),
        ]
    }

    fn choices(channels: usize) -> impl Strategy<Value = Vec<Choice>> {
        let choice = (
            prop::collection::vec(prop::bool::weighted(0.7), channels),
            prop_oneof![1_u64..=100, 1_u64..=(1 << 40)],
        )
            .prop_map(|(waiting, cost)| Choice { waiting, cost });
        prop::collection::vec(choice, 1..300)
    }

    /// Asserts P2 and P3 of a choice: `picked` is the lowest waiting charge,
    /// ties to the channel bound first; no charge went down; and each channel
    /// not waiting that was below it was raised to within `1 / weight` of a
    /// unit above it.
    fn check_choice(
        shares: &Shares,
        before: &[Charge],
        waiting: &[bool],
        picked: ChannelId,
    ) -> Result<(), TestCaseError> {
        let (low_weight, low) = shares.0[picked.0];
        for (index, (&(weight, is), &was)) in shares.0.iter().zip(before).enumerate() {
            prop_assert_ne!(is.cmp(weight, was, weight), Ordering::Less);
            let order = is.cmp(weight, low, low_weight);
            if waiting[index] {
                prop_assert!(
                    order == Ordering::Greater || (order == Ordering::Equal && index >= picked.0)
                );
            } else {
                prop_assert_ne!(order, Ordering::Less);
                if was.cmp(weight, low, low_weight) == Ordering::Less {
                    prop_assert_eq!(
                        is.just_below(weight).cmp(weight, low, low_weight),
                        Ordering::Less
                    );
                }
            }
        }
        Ok(())
    }

    /// A stretch of choices with both of two channels waiting, from one
    /// at which `channel` rejoined: the weighted time each got since, and
    /// the costliest run since the one before the rejoin, in units rounded
    /// up.
    struct Rejoin {
        channel: usize,
        since: [Charge; 2],
        costliest: u128,
    }

    fn units_apart(charges: &[Charge]) -> u128 {
        charges[0].units.abs_diff(charges[1].units)
    }

    proptest! {
        #[test]
        fn a_wait_after_any_history_is_within_the_lead_and_one_call(
            fraction in fraction(),
            choices in choices(2),
        ) {
            let (front, backup) = Share::split(fraction).unwrap();
            let (w_f, w_b) = (u128::from(front.weight()), u128::from(backup.weight()));
            let mut shares = shares(&[front, backup]);
            let mut front_waiting = false;
            let mut last_front_run = 0_u64;
            let mut calls_waited: Vec<u64> = Vec::new();
            let mut stretch: Option<(u128, u128)> = None;
            let mut previous: Option<(&[bool], u128)> = None;
            let mut rejoin: Option<Rejoin> = None;
            for choice in &choices {
                let before = shares.charges();
                let Some(picked) = shares.choose(|id| choice.waiting[id.0]) else {
                    stretch = None;
                    previous = None;
                    rejoin = None;
                    continue;
                };
                check_choice(&shares, &before, &choice.waiting, picked)?;
                let mut run = Charge::default();
                run.add(choice.cost, shares.0[picked.0].0);

                if choice.waiting[F.0] && !front_waiting {
                    calls_waited.clear();
                }
                front_waiting = choice.waiting[F.0];
                if picked == F {
                    let counted: u128 = calls_waited
                        .split_last()
                        .map_or(0, |(_, counted)| counted.iter().copied().map(u128::from).sum());
                    prop_assert!(
                        counted == 0 || counted * w_f < u128::from(last_front_run) * w_b,
                        "backup calls of {} before the crossing one, after a front run of {}",
                        counted,
                        last_front_run
                    );
                    last_front_run = choice.cost;
                    calls_waited.clear();
                } else if front_waiting {
                    calls_waited.push(choice.cost);
                }

                let saturated = choice.waiting.iter().all(|&waiting| waiting);
                if !saturated {
                    stretch = None;
                    rejoin = None;
                } else if rejoin.is_none()
                    && let Some((was, last_run)) = previous
                    && let Some(channel) = was.iter().position(|&waiting| !waiting)
                {
                    rejoin = Some(Rejoin {
                        channel,
                        since: [Charge::default(); 2],
                        costliest: last_run,
                    });
                }
                previous = Some((&choice.waiting, run.units + 1));
                if let Some(rejoin) = &mut rejoin {
                    rejoin.since[picked.0].add(choice.cost, shares.0[picked.0].0);
                    rejoin.costliest = rejoin.costliest.max(run.units + 1);
                    let (rejoined, other) = (rejoin.since[rejoin.channel], rejoin.since[1 - rejoin.channel]);
                    prop_assert!(
                        rejoined.units <= other.units + 2 * rejoin.costliest,
                        "{:?} against {:?} since a rejoin, with runs of up to {}",
                        rejoined,
                        other,
                        rejoin.costliest
                    );
                }
                let start = units_apart(&shares.charges());
                shares.charge(picked, ns(choice.cost));
                if saturated {
                    let (start, costliest) = stretch.get_or_insert((start, 0));
                    *costliest = (*costliest).max(run.units + 1);
                    let apart = units_apart(&shares.charges());
                    prop_assert!(
                        apart <= *start + *costliest + 1,
                        "{} units apart, from {} with runs of up to {}",
                        apart,
                        start,
                        costliest
                    );
                }
            }
        }

        #[test]
        fn any_history_of_three_channels_picks_the_lowest_and_raises_the_rest(
            fractions in (fraction(), fraction()),
            choices in choices(3),
        ) {
            let (first, second) = Share::split(fractions.0).unwrap();
            let (_, third) = Share::split(fractions.1).unwrap();
            let mut shares = shares(&[first, second, third]);
            for choice in &choices {
                let before = shares.charges();
                if let Some(picked) = shares.choose(|id| choice.waiting[id.0]) {
                    check_choice(&shares, &before, &choice.waiting, picked)?;
                    shares.charge(picked, ns(choice.cost));
                }
            }
        }
    }
}
