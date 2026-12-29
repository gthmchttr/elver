//! Which column each key belongs to, in formats where every row names its values. Most rows name
//! the same keys in the same order, so the expected one is tried first, without a search or a copy.

use std::collections::HashMap;

/// A key as it stands in a row with what follows it, like `"name":`.
pub type Spell = fn(&str) -> Vec<u8>;

/// The keys that are known, and which column each belongs to.
#[derive(Debug, Clone)]
pub struct Keys {
    names: Vec<String>,
    /// Each as nearly every program writes it, with what follows it. Empty if there is no one way.
    usual: Vec<Vec<u8>>,
    spell: Spell,
    at: HashMap<Vec<u8>, usize>,
    /// The column of each key of the last row, as most are written in the same order.
    order: Vec<usize>,
    /// New keys become new columns.
    grow: bool,
}

impl Keys {
    pub fn new(spell: Spell) -> Self {
        let (names, usual, at, order) = Default::default();
        Self { names, usual, spell, at, order, grow: false }
    }

    /// Takes every key it sees.
    pub fn growing(spell: Spell) -> Self {
        Self { grow: true, ..Self::new(spell) }
    }

    pub fn add(&mut self, name: &str) -> usize {
        let next = self.names.len();
        let at = *self.at.entry(name.into()).or_insert(next);
        if at == next {
            self.names.push(name.into());
            self.usual.push((self.spell)(name));
            self.order.push(at);
        }
        at
    }

    pub fn names(&self) -> &[String] {
        &self.names
    }

    /// The column of a key, if it is known. New keys become columns only while growing.
    pub fn at(&mut self, name: &str) -> Option<usize> {
        if self.grow {
            Some(self.add(name))
        } else {
            self.at.get(name.as_bytes()).copied()
        }
    }

    /// Is this the key that was the `n`th in the last row? Returns its column, and the length
    /// of what is usual.
    #[inline]
    pub fn expected(&self, n: usize, input: &[u8]) -> Option<(usize, usize)> {
        let at = *self.order.get(n)?;
        let usual = &self.usual[at];
        (!usual.is_empty() && input.starts_with(usual)).then_some((at, usual.len()))
    }

    /// The column of the `n`th key of a row, written some other way than usual.
    pub fn find(&mut self, n: usize, key: &[u8]) -> Option<usize> {
        let at = match self.at.get(key) {
            Some(at) => *at,
            None if self.grow => self.add(std::str::from_utf8(key).ok()?),
            None => return None,
        };
        if let Some(known) = self.order.get_mut(n) {
            *known = at;
        }
        Some(at)
    }
}
