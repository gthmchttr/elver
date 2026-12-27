//! Commits in databases where changing a table ends the transaction: [`Ddl::Separate`].
//!
//! Tables are created and altered first. Readers may see that: new columns, or a new table without
//! rows. Then there are two ways, and each has one step that makes the load visible.
//!
//! **One transaction** moves the rows and writes the receipts.
//!
//! **One rename**, if every target only gets another table in its place: a replace that can swap, or
//! an append to a table that does not exist yet. It moves no rows, but cannot write receipts, so:
//! 1. the new tables are marked with a token;
//! 2. a transaction writes the receipts to `_etl_pending`, with the token;
//! 3. one statement renames all tables, which is the commit;
//! 4. a transaction moves the receipts to `_etl_commits`.
//!
//! The mark goes with its table. So a target that has the token of its pending receipts was
//! committed, and any other was not. Whoever has the lock next settles this before it does anything
//! else, also for other pipelines.

use super::target::{parse_receipt, random, Inner, Step, Work};
use super::{Ddl, Dialect, Swap, Table, PENDING, RECEIPTS};
use crate::protocol::*;
use std::collections::HashSet;

/// One row of `_etl_pending`. Its owner, the label of a target, says by which table it is settled.
struct Pending {
    token: String,
    pipeline: String,
    target: String,
    receipt: CommitReceipt,
}

impl<D: Dialect> Inner<D> {
    pub(super) fn separate(&self) -> bool {
        self.db.ddl() == Ddl::Separate
    }

    /// Commits the targets from `first` on: one before it was appended to directly, in the
    /// transaction that is open.
    pub(super) fn commit_separately(&mut self, first: usize, spec: &CommitSpec) -> Result<()> {
        // Until then the connection is busy with the rows.
        if first > 0 {
            self.finish_direct(spec)?;
        }
        for i in first..self.places.len() {
            let stage = self.stage_of(i, spec)?;
            self.check_staged(i, &stage, spec).map_err(|e| self.about(i, e))?;
        }
        let mut works = self.plans(first, spec, first == 0)?;
        let by_rename = works.iter().any(|w| w.swap.is_some());
        let owners: Option<Vec<usize>> = (0..works.len()).map(|i| self.owner(&works, i)).collect();
        if by_rename && owners.is_none() {
            works = self.plans(first, spec, false)?;
        }
        let owners = owners.filter(|_| by_rename);

        for (i, work) in works.iter().enumerate() {
            for step in work.steps.iter().filter(|s| s.changes_table()) {
                if first > 0 {
                    // It would commit the rows that are in the target already, without a receipt.
                    let why = "the table was changed while it was loaded; run again";
                    return Err(self.about(i, Error::new(ErrorClass::Transient, why)));
                }
                self.run(step).map_err(|e| self.about(i, e))?;
            }
        }
        let token = format!("{:016x}", random());
        let mut swaps = vec![];
        for (i, work) in works.iter_mut().enumerate() {
            let Some(new) = work.swap.clone() else { continue };
            self.db.mark(&new, &token)?;
            let target = self.places[i].table.clone();
            let old = self.db.exists(&target)?.then(|| self.unused(i));
            work.drops.extend(old.clone());
            swaps.push(Swap { new, target, old });
        }

        if first == 0 {
            self.db.begin()?;
        }
        for (i, work) in works.iter().enumerate() {
            let mut steps = work.steps.iter().filter(|s| !s.changes_table());
            steps.try_for_each(|s| self.run(s)).map_err(|e| self.about(i, e))?;
        }
        for i in 0..self.places.len() {
            self.forget_pending(i)?;
        }
        for (i, receipt) in spec.receipts(&self.run_id).iter().enumerate().skip(first) {
            match &owners {
                Some(owners) => self.write_pending(owners[i], &token, i, receipt)?,
                None => self.write_own_receipt(i, receipt)?,
            }
        }
        self.db.commit()?;
        if owners.is_some() {
            self.publish_swaps(&swaps, &token)?;
        }
        // The load is committed, so this cannot fail any more. The next run drops what is left.
        for table in works.iter().flat_map(|w| &w.drops) {
            let _ = self.db.drop_table(table);
        }
        Ok(())
    }

    /// One for each target. Those before `first` need nothing.
    fn plans(&mut self, first: usize, spec: &CommitSpec, swap: bool) -> Result<Vec<Work>> {
        let mut works = vec![];
        for i in 0..self.places.len() {
            works.push(match i < first {
                true => Work::default(),
                false => {
                    let stage = self.stage_of(i, spec)?;
                    self.plan(i, &stage, spec, swap).map_err(|e| self.about(i, e))?
                }
            });
        }
        Ok(works)
    }

    /// The target whose mark says whether the receipt of target `i` counts, if there is one and it
    /// needs no transaction. One that gets no rows, as most tables for rejected rows, goes with a
    /// target whose receipts are in the same table.
    fn owner(&self, works: &[Work], i: usize) -> Option<usize> {
        if works[i].swap.is_some() {
            return Some(i);
        }
        let namespace = |i: usize| &self.places[i].table.namespace;
        let mut swapped = (0..works.len()).filter(|j| works[*j].swap.is_some());
        let near = swapped.find(|j| namespace(*j) == namespace(i));
        near.filter(|_| works[i].steps.iter().all(Step::changes_table))
    }

    fn publish_swaps(&mut self, swaps: &[Swap], token: &str) -> Result<()> {
        if let Err(e) = self.db.publish(swaps) {
            // Only the next one with the lock can see what became of it.
            self.broken = e.class == ErrorClass::CommitUnknown;
            return Err(e);
        }
        let settled = self.settle().and_then(|committed| match committed.contains(token) {
            true => Ok(()),
            false => Err(Error::fatal("the new tables do not have the mark they were given")),
        });
        settled.map_err(|e| {
            self.broken = true;
            Error::new(ErrorClass::CommitUnknown, e.message)
        })
    }

    /// Finds out about all pending receipts of the locked targets whether they were committed, and
    /// returns the tokens of those that were.
    pub(super) fn settle(&mut self) -> Result<HashSet<String>> {
        let mut found = vec![];
        for i in 0..self.places.len() {
            let rows = self.pending(i)?;
            // A commit first removes all that were there, so they have the same token.
            if let Some(token) = rows.first().map(|p| p.token.clone()) {
                let table = self.places[i].table.clone();
                let committed = self.db.marked(&table)?.as_ref() == Some(&token);
                found.push((i, token, committed, rows));
            }
        }
        let committed: HashSet<_> = found.iter().filter(|f| f.2).map(|f| f.1.clone()).collect();
        if let Some((i, ..)) = found.iter().find(|f| !f.2 && committed.contains(&f.1)) {
            let mine = &found.iter().find(|f| f.0 == *i).expect("found").1;
            let others = found.iter().filter(|f| f.2 && f.1 == *mine);
            let others: Vec<_> = others.map(|f| self.places[f.0].label.as_str()).collect();
            let why = format!(
                "table {} was loaded together with {}, but was changed or dropped before Elver \
                 could record it; drop all of them to load them again",
                self.places[*i].label,
                others.join(", ")
            );
            return Err(Error::fatal(why));
        }
        found.retain(|(_, _, committed, rows)| *committed || !rows.iter().any(|p| self.goes_on(p)));
        if found.is_empty() {
            return Ok(committed);
        }
        self.db.begin()?;
        for (i, _, committed, rows) in &found {
            let receipts = self.places[*i].table.sibling(RECEIPTS);
            for p in rows.iter().filter(|_| *committed) {
                self.write_receipt(&receipts, &p.pipeline, &p.target, &p.receipt)?;
            }
            self.forget_pending(*i)?;
        }
        self.db.commit()?;
        Ok(committed)
    }

    /// Whether this run may still use what a pending receipt says: the last chunk of a replace is
    /// already with the others, although they never became the target. See [`Self::added`].
    fn goes_on(&self, p: &Pending) -> bool {
        p.pipeline == self.pipeline && p.receipt.run_id == self.run_id && p.receipt.chunk > 0
    }

    /// Whether an earlier try has already added this chunk of a replace to those before it. Its rows
    /// may be of an earlier read, but if the receipt is the same they are of the same window.
    pub(super) fn added(&mut self, i: usize, receipt: &CommitReceipt) -> Result<bool> {
        if !self.separate() {
            return Ok(false);
        }
        let label = self.places[i].label.clone();
        let tried = self.pending(i)?.into_iter().find(|p| self.goes_on(p) && p.target == label);
        match tried {
            None => Ok(false),
            Some(p) if p.receipt == *receipt => Ok(true),
            Some(_) => Err(Error::fatal(
                "this replace holds a chunk that has changed since; start it again",
            )),
        }
    }

    fn pending_table(&self, i: usize) -> Table {
        self.places[i].table.sibling(PENDING)
    }

    pub(super) fn create_pending(&mut self, i: usize) -> Result<()> {
        let table = self.pending_table(i);
        if self.db.exists(&table)? {
            return Ok(());
        }
        let texts = ["owner", "target", "pipeline", "run_id", "token", "state"];
        let texts = texts.map(|name| Field::new(name, ColumnType::Text, false));
        let numbers = ["chunk", "rows"].map(|name| Field::new(name, ColumnType::Int64, false));
        let last = [Field::new("last", ColumnType::Bool, false)];
        let fields = texts.into_iter().chain(numbers).chain(last).collect();
        // So that pipelines find their own rows without waiting for those of others.
        let key = ["owner".into(), "target".into()];
        let created = self.db.create_table(&table, &Schema { fields }, &key);
        // Another pipeline, with other targets, may have been faster.
        if created.is_err() && self.db.exists(&table)? {
            return Ok(());
        }
        created
    }

    /// Those that belong to target `i`.
    fn pending(&mut self, i: usize) -> Result<Vec<Pending>> {
        let sql = format!(
            "SELECT \"token\", \"pipeline\", \"target\", {} FROM {} WHERE \"owner\" = $1",
            self.receipt_columns(),
            self.pending_table(i).sql()
        );
        let label = self.places[i].label.clone();
        let read = |mut row: Vec<Option<String>>| {
            let receipt = parse_receipt(row.split_off(3), PENDING)?;
            let mut row = row.into_iter().map(Option::unwrap_or_default);
            let mut next = || row.next().unwrap_or_default();
            Ok(Pending { token: next(), pipeline: next(), target: next(), receipt })
        };
        self.db.query(&sql, &[&label])?.into_iter().map(read).collect()
    }

    fn write_pending(
        &mut self,
        owner: usize,
        token: &str,
        i: usize,
        r: &CommitReceipt,
    ) -> Result<()> {
        if self.receipt(i, &r.run_id, r.chunk)?.is_some() {
            let why = format!("chunk {} of run {} was already committed", r.chunk, r.run_id);
            return Err(Error::new(ErrorClass::BadData, why));
        }
        let last = u8::from(r.last);
        let sql = format!(
            "INSERT INTO {} (\"owner\", \"token\", \"pipeline\", \"target\", \"run_id\", \
             \"state\", \"chunk\", \"last\", \"rows\") \
             VALUES ($1, $2, $3, $4, $5, $6, {}, '{last}', {})",
            self.pending_table(owner).sql(),
            r.chunk,
            r.rows
        );
        let label = |i: usize| self.places[i].label.clone();
        let (owner, target, state) = (label(owner), label(i), r.state.to_string());
        let params = [&owner, token, &self.pipeline.clone(), &target, &r.run_id, &state];
        self.db.execute(&sql, &params)
    }

    fn forget_pending(&mut self, i: usize) -> Result<()> {
        let sql = format!("DELETE FROM {} WHERE \"owner\" = $1", self.pending_table(i).sql());
        let label = self.places[i].label.clone();
        self.db.execute(&sql, &[&label])
    }
}
