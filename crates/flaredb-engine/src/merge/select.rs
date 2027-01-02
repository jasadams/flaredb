//! Which files of a table to merge next. Pure: it sees only what the catalog
//! holds of each file, and opens nothing.

use std::cmp::Ordering;

/// `ClickHouse`'s factor: a run that does not make a full file is merged when
/// its total is at least this many times its largest file, so a large file is
/// not rewritten each time a few small ones arrive.
const FACTOR: u64 = 5;

/// A column's smallest value in a file: none when the file records none, which
/// orders first, as nulls do.
#[derive(Debug, Clone, PartialEq, PartialOrd)]
pub(super) struct Lowest<K>(pub Option<K>);

/// What selection knows of one live file.
#[derive(Debug, Clone)]
pub(super) struct Candidate<K> {
    pub rows: u64,
    pub bytes: u64,
    /// Every index the table asks for is built for it. A file that is not
    /// ready separates its neighbours.
    pub ready: bool,
    /// `Some` when the file's rows are in the order of the table's sorted
    /// column, holding the column's smallest value (`None` when the file
    /// records none: nulls sort first). Files in that order are neighbours by
    /// value; the others are neighbours by commit order.
    pub order: Option<Lowest<K>>,
}

/// Where a table's merged files stop.
#[derive(Debug, Clone, Copy)]
pub(super) struct Limits {
    pub rows: u64,
    pub bytes: u64,
}

impl Limits {
    /// At 75% of either limit a file is full (Iceberg's rule).
    fn is_full(self, rows: u64, bytes: u64) -> bool {
        let reaches = |value: u64, limit: u64| u128::from(value) * 4 >= u128::from(limit) * 3;
        reaches(rows, self.rows) || reaches(bytes, self.bytes)
    }

    const fn holds(self, rows: u64, bytes: u64) -> bool {
        rows <= self.rows && bytes <= self.bytes
    }
}

/// Whether a run of `files` files totalling `total` bytes, its largest
/// `largest`, is worth rewriting though it does not make a full file.
///
/// A run as long as `max_inputs` cannot grow: with files of about one size it
/// totals about `max_inputs` times its largest, which for few inputs never
/// reaches [`FACTOR`], and nothing would ever merge. The factor is then
/// `(max_inputs + 1) / 2`, never above [`FACTOR`].
fn worth_rewriting(total: u64, largest: u64, files: usize, max_inputs: usize) -> bool {
    let twice_factor = if files == max_inputs {
        (max_inputs as u64).saturating_add(1).min(2 * FACTOR)
    } else {
        2 * FACTOR
    };
    u128::from(total) * 2 >= u128::from(largest) * u128::from(twice_factor)
}

/// The files to merge next, as positions in `files` (the table's files in
/// catalog order) in the order their rows are to be read: at least two
/// neighbours, at most `max_inputs` (at least two), that make a full file or
/// are [`worth_rewriting`], the oldest such run first and the longest from
/// there. A full file is left out, and the files around it are neighbours.
pub(super) fn select<K: PartialOrd>(
    files: &[Candidate<K>],
    limits: Limits,
    max_inputs: usize,
) -> Option<Vec<usize>> {
    let max_inputs = max_inputs.max(2);
    let mergeable = |&position: &usize| {
        let file = &files[position];
        !limits.is_full(file.rows, file.bytes)
    };

    let mut sorted: Vec<usize> = (0..files.len())
        .filter(|&position| files[position].order.is_some())
        .filter(mergeable)
        .collect();
    // Stable, so equal values keep their commit order.
    sorted.sort_by(|&left, &right| {
        files[left]
            .order
            .partial_cmp(&files[right].order)
            .unwrap_or(Ordering::Equal)
    });
    let unsorted: Vec<usize> = (0..files.len())
        .filter(|&position| files[position].order.is_none())
        .filter(mergeable)
        .collect();

    [sorted, unsorted]
        .iter()
        .find_map(|neighbours| run_of(files, neighbours, limits, max_inputs))
}

/// The first run of `neighbours` to merge.
fn run_of<K>(
    files: &[Candidate<K>],
    neighbours: &[usize],
    limits: Limits,
    max_inputs: usize,
) -> Option<Vec<usize>> {
    (0..neighbours.len()).find_map(|start| {
        let (mut rows, mut bytes, mut largest) = (0_u64, 0_u64, 0_u64);
        let mut longest = None;
        for (count, &position) in neighbours[start..].iter().take(max_inputs).enumerate() {
            let file = &files[position];
            rows = rows.saturating_add(file.rows);
            bytes = bytes.saturating_add(file.bytes);
            largest = largest.max(file.bytes);
            if !file.ready || !limits.holds(rows, bytes) {
                break;
            }
            let count = count + 1;
            if count >= 2
                && (limits.is_full(rows, bytes)
                    || worth_rewriting(bytes, largest, count, max_inputs))
            {
                longest = Some(count);
            }
        }
        longest.map(|count| neighbours[start..start + count].to_vec())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMITS: Limits = Limits {
        rows: 1_000,
        bytes: 1_000_000,
    };

    fn file(rows: u64) -> Candidate<u64> {
        Candidate {
            rows,
            bytes: rows * 100,
            ready: true,
            order: None,
        }
    }

    fn files(rows: &[u64]) -> Vec<Candidate<u64>> {
        rows.iter().map(|&rows| file(rows)).collect()
    }

    fn pick(rows: &[u64], max_inputs: usize) -> Option<Vec<usize>> {
        select(&files(rows), LIMITS, max_inputs)
    }

    #[test]
    fn a_run_must_make_a_full_file_or_five_times_its_largest() {
        assert_eq!(pick(&[10; 4], 100), None);
        assert_eq!(pick(&[10; 5], 100), Some(vec![0, 1, 2, 3, 4]));
        // 400 + 360 makes a full file though it is not five times its largest.
        assert_eq!(pick(&[400, 360], 100), Some(vec![0, 1]));
        assert_eq!(pick(&[400, 340], 100), None);
    }

    #[test]
    fn a_large_file_is_not_rewritten_for_a_few_small_ones() {
        assert_eq!(pick(&[500, 10, 10, 10, 10], 100), None);
        assert_eq!(
            pick(&[500, 10, 10, 10, 10, 10], 100),
            Some(vec![1, 2, 3, 4, 5])
        );
    }

    #[test]
    fn a_merged_file_stays_within_both_limits() {
        // Rows: three files of 300 are 900; a fourth would pass 1,000.
        assert_eq!(pick(&[300; 4], 100), Some(vec![0, 1, 2]));
        let wide: Vec<_> = (0..4)
            .map(|_| Candidate::<u64> {
                bytes: 300_000,
                ..file(10)
            })
            .collect();
        assert_eq!(select(&wide, LIMITS, 100), Some(vec![0, 1, 2]));
    }

    #[test]
    fn with_the_default_limits_a_narrow_table_stops_at_rows_and_a_wide_one_at_bytes() {
        let config = crate::merge::MergeConfig::default();
        let limits = Limits {
            rows: config.max_file_rows(),
            bytes: config.max_file_bytes(),
        };
        // Saves of 500,000 rows, at 50 and at 200 bytes a row on disk.
        for (row_bytes, files, rows) in [(50, 10, 5_000_000), (200, 5, 2_500_000)] {
            let candidates: Vec<Candidate<u64>> = (0..12)
                .map(|_| Candidate {
                    bytes: 500_000 * row_bytes,
                    ..file(500_000)
                })
                .collect();
            let run = select(&candidates, limits, 100).unwrap();
            assert_eq!(run.len(), files, "{row_bytes} bytes a row");
            assert_eq!(run.len() as u64 * 500_000, rows);
        }
    }

    #[test]
    fn a_full_file_is_left_out_and_does_not_separate_its_neighbours() {
        assert_eq!(pick(&[750; 3], 100), None);
        assert_eq!(
            pick(&[10, 10, 800, 10, 900, 10, 10], 100),
            Some(vec![0, 1, 3, 5, 6])
        );
    }

    #[test]
    fn a_file_that_is_not_ready_separates_its_neighbours() {
        let mut candidates = files(&[10; 9]);
        candidates[4].ready = false;
        assert_eq!(select(&candidates, LIMITS, 100), None);
        candidates.extend(files(&[10]));
        assert_eq!(select(&candidates, LIMITS, 100), Some(vec![5, 6, 7, 8, 9]));
    }

    #[test]
    fn a_run_that_the_input_count_limits_uses_a_smaller_factor() {
        // Two inputs: 1.5 times the larger.
        assert_eq!(pick(&[110, 100], 2), Some(vec![0, 1]));
        assert_eq!(pick(&[210, 100], 2), None);
        // Three inputs: twice the largest.
        assert_eq!(pick(&[110, 100, 90], 3), Some(vec![0, 1, 2]));
        assert_eq!(pick(&[300, 100, 90], 3), None);
        // Five inputs: three times.
        assert_eq!(pick(&[110, 100, 90, 105, 95], 5), Some(vec![0, 1, 2, 3, 4]));
        // A run shorter than the limit keeps the factor of five.
        assert_eq!(pick(&[110, 100], 3), None);
        assert_eq!(pick(&[110, 100, 90], 5), None);
    }

    #[test]
    fn sorted_files_are_neighbours_by_value_and_the_others_apart() {
        let sorted = |rows, lower| Candidate {
            order: Some(Lowest(lower)),
            ..file(rows)
        };
        let candidates = vec![
            sorted(10, Some(50)),
            sorted(10, Some(20)),
            file(10),
            sorted(10, None),
            sorted(10, Some(40)),
            sorted(10, Some(30)),
        ];
        assert_eq!(select(&candidates, LIMITS, 100), Some(vec![3, 1, 5, 4, 0]));
        assert_eq!(select(&candidates[..5], LIMITS, 100), None);
    }

    /// Save `saves` files of about `size` rows, merging after each as the
    /// worker does. Returns the most files that were not full at once, and how
    /// many times the average row was rewritten.
    fn simulate(size: u64, saves: usize, max_inputs: usize) -> (usize, f64) {
        let limits = Limits {
            rows: 5_000_000,
            bytes: u64::MAX / 4,
        };
        let mut live: Vec<Candidate<u64>> = Vec::new();
        let (mut saved, mut rewritten, mut most) = (0_u64, 0_u64, 0);
        for save in 0..saves {
            // Sizes within 10% of each other, as saves on a timer are.
            let rows = size * (90 + (save as u64 * 7) % 21) / 100;
            saved += rows;
            live.push(file(rows));
            while let Some(run) = select(&live, limits, max_inputs) {
                let rows = run.iter().map(|&position| live[position].rows).sum();
                rewritten += rows;
                let last = run[run.len() - 1];
                live[last] = file(rows);
                for &position in run[..run.len() - 1].iter().rev() {
                    live.remove(position);
                }
            }
            let partial = live
                .iter()
                .filter(|file| !limits.is_full(file.rows, file.bytes))
                .count();
            most = most.max(partial);
        }
        #[allow(clippy::cast_precision_loss)]
        let times = rewritten as f64 / saved as f64;
        (most, times)
    }

    #[test]
    fn over_many_saves_files_stay_few_and_rows_are_rewritten_as_the_factor_predicts() {
        for size in [500_000_u64, 10_000] {
            for max_inputs in [2, 3, 5, 9, 100] {
                let factor = f64::midpoint(max_inputs as f64, 1.0).min(5.0);
                // A row is rewritten once per `factor`-fold growth until it is
                // in a file of 75% of the limit.
                #[allow(clippy::cast_precision_loss)]
                let levels = (3_750_000.0 / size as f64).ln() / factor.ln();
                let (most, times) = simulate(size, 3_000, max_inputs);
                println!("size {size} inputs {max_inputs}: {most} files, {times:.2} rewrites");
                assert!(
                    times <= levels + 1.0,
                    "size {size}, {max_inputs} inputs: rewritten {times}, predicted {levels}"
                );
                #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                let bound = ((levels.ceil() + 1.0) * factor.ceil()) as usize;
                assert!(
                    most <= bound,
                    "size {size}, {max_inputs} inputs: {most} partial files, bound {bound}"
                );
            }
        }
    }
}
