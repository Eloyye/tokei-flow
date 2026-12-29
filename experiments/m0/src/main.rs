// M0 only. Fixed synthetic descriptor graph, two independent implementations.
mod explicit;
mod tracked;
use std::{collections::HashSet, hint::black_box, time::Instant};
type Inputs = [u32; 6];
type Key = [u32; 4];
type Keys = [Key; 2];
trait Probe: Sized {
    fn new(rows: &[Inputs]) -> Self;
    fn set(&mut self, i: usize, row: Inputs);
    fn keys(&self, i: usize) -> Keys;
}

fn reason(previous: Option<Inputs>, row: Inputs) -> &'static str {
    let Some(old) = previous else {
        return "initial";
    };
    match (0..6).find(|&i| old[i] != row[i]) {
        Some(0) if old[0] / 2 == row[0] / 2 => "pruned",
        Some(0) => "geometry",
        Some(1) => "shot",
        Some(2) => "repeats",
        Some(3) => "model",
        Some(_) => "player",
        None => "unchanged",
    }
}

fn check<P: Probe>(label: &str) {
    let mut engine = P::new(&[[0; 6]]);
    let mut history = HashSet::new();
    let mut previews = HashSet::new();
    let mut previous = None;
    for line in include_str!("../trace.tsv").lines().skip(1) {
        let t: Vec<_> = line.split('\t').collect();
        let row: Inputs = std::array::from_fn(|i| t[i + 1].parse().unwrap());
        engine.set(0, row);
        let keys = engine.keys(0);
        let [cal, shot, repeat, model, want, actual] = row;
        // Fixture's clean rule: two raw edits per effective geometry.
        assert_eq!(
            keys,
            [
                [cal >> 1, shot, model, actual],
                [cal >> 1, repeat, model, actual]
            ]
        );
        let status = std::array::from_fn::<_, 2, _>(|k| {
            if want != actual {
                "deferred"
            } else if history.contains(&(k, keys[k])) {
                "hit"
            } else {
                "miss"
            }
        });
        assert_eq!(status, t[7..9]);
        assert_eq!(reason(previous, row), t[9]);
        assert_eq!(engine.keys(0), keys);
        let mut preview = "none";
        // Separate scripted completion step after inspection. No actual algorithms.
        if want == actual {
            history.extend(keys.into_iter().enumerate());
        } else {
            preview = if history.contains(&(0, keys[0])) || previews.contains(&keys[0]) {
                "reuse"
            } else {
                "fit"
            };
            previews.insert(keys[0]);
            assert_eq!(
                preview,
                if t[0] == "bounce-pending" {
                    "fit"
                } else {
                    "reuse"
                }
            );
        }
        println!(
            "{label},{},{},{},{},{want},{actual},{preview}",
            t[0], status[0], status[1], t[9]
        );
        previous = Some(row);
    }
}

fn bench<P: Probe>(label: &str, n: usize) {
    let rows = vec![[20, 1, 1, 1, 7, 7]; n];
    let mut engine = P::new(&rows);
    let sweep = |p: &P| {
        for i in 0..n {
            black_box(p.keys(i));
        }
    };
    sweep(&engine);
    for case in ["build_first", "warm", "one_shot_edit", "equal_geometry"] {
        let mut ns = Vec::new();
        for j in 0..110 {
            let start = Instant::now();
            match case {
                "build_first" => {
                    let fresh = P::new(&rows);
                    sweep(&fresh);
                    drop(fresh);
                }
                "warm" => sweep(&engine),
                _ => {
                    let mut input = rows[0];
                    input[if case == "one_shot_edit" { 1 } else { 0 }] += 1 - j % 2;
                    engine.set(0, input);
                    sweep(&engine);
                }
            }
            if j >= 10 {
                ns.push(start.elapsed().as_nanos());
            }
        }
        ns.sort();
        println!("{label},{n},{case},{},{}", ns[49], ns[94]);
    }
}

fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("check") => {
            println!("engine,edit,flight,event,reason,desired,actual,preview");
            check::<explicit::Explicit>("explicit");
            check::<tracked::Tracked>("salsa");
        }
        Some(mode @ ("explicit" | "salsa")) => {
            for n in [1, 32, 300, 3000] {
                if mode == "explicit" {
                    bench::<explicit::Explicit>(mode, n)
                } else {
                    bench::<tracked::Tracked>(mode, n)
                }
            }
        }
        _ => panic!("choose check, explicit or salsa"),
    }
}
