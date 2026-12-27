/// What the server said about the rows of one staging table, for [`Dialect::staged`]. Every table has
/// its own, so a lane that outlives its table cannot add to the next one of that name.
///
/// [`Dialect::staged`]: super::Dialect::staged
#[derive(Debug, Default)]
pub struct Tally {
    rows: u64,
    /// Lanes that have not finished. One that failed stays here, because its rows may be there.
    open: u32,
}

impl Tally {
    /// A lane begins to write.
    pub fn start(&mut self) {
        self.open += 1;
    }

    /// The server has confirmed all rows of a lane.
    pub fn finish(&mut self, rows: u64) {
        self.rows += rows;
        self.open -= 1;
    }

    /// `None` if nobody can say.
    pub fn rows(&self) -> Option<u64> {
        (self.open == 0).then_some(self.rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lane_that_never_finished_makes_the_number_unknown() {
        let mut tally = Tally::default();
        assert_eq!(tally.rows(), Some(0));
        tally.start();
        tally.start();
        tally.finish(5);
        assert_eq!(tally.rows(), None);
        tally.finish(7);
        assert_eq!(tally.rows(), Some(12));
    }
}
