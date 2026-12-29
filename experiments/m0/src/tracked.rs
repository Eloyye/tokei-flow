// Tracked queries derive descriptors only. No worker calls or cache writes.
use super::*;
use salsa::{Database, DatabaseImpl, Setter};

#[salsa::input]
struct Segment {
    cal: u32,
    shot: u32,
    repeats: u32,
    model: u32,
    actual: u32,
}

#[salsa::tracked]
fn geometry(db: &dyn Database, s: Segment) -> u32 {
    *s.cal(db) / 2
}
#[salsa::tracked]
fn flight(db: &dyn Database, s: Segment) -> Key {
    [*geometry(db, s), *s.shot(db), *s.model(db), *s.actual(db)]
}
#[salsa::tracked]
fn event(db: &dyn Database, s: Segment) -> Key {
    [
        *geometry(db, s),
        *s.repeats(db),
        *s.model(db),
        *s.actual(db),
    ]
}
pub struct Tracked {
    db: DatabaseImpl,
    inputs: Vec<Segment>,
}
impl Probe for Tracked {
    fn new(inputs: &[Inputs]) -> Self {
        let db = DatabaseImpl::default();
        let inputs = inputs
            .iter()
            .map(|&[c, s, r, m, _, p]| Segment::new(&db, c, s, r, m, p))
            .collect();
        Self { db, inputs }
    }
    fn set(&mut self, i: usize, [c, b, r, m, _, p]: Inputs) {
        let s = self.inputs[i];
        let db = &mut self.db;
        if c != *s.cal(db) {
            s.set_cal(db).to(c);
        }
        if b != *s.shot(db) {
            s.set_shot(db).to(b);
        }
        if r != *s.repeats(db) {
            s.set_repeats(db).to(r);
        }
        if m != *s.model(db) {
            s.set_model(db).to(m);
        }
        if p != *s.actual(db) {
            s.set_actual(db).to(p);
        }
    }
    fn keys(&self, i: usize) -> Keys {
        let s = self.inputs[i];
        [*flight(&self.db, s), *event(&self.db, s)]
    }
}
