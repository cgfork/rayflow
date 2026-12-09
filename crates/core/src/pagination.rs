//! Cursor pagination shared by graph stores and their callers.

use serde::{Deserialize, Serialize};

pub use crate::errors::InvalidPage;

/// A validated request for rows preceding an exclusive cursor.
#[derive(Clone, Copy, Debug)]
pub struct PageRequest {
    before: Option<u64>,
    limit: usize,
}

impl Default for PageRequest {
    fn default() -> Self {
        Self {
            before: None,
            limit: 50,
        }
    }
}

impl PageRequest {
    /// Requests up to `limit` rows (1 through 200). Use `None` for the first page.
    pub fn new(before: Option<u64>, limit: usize) -> Result<Self, InvalidPage> {
        if !(1..=200).contains(&limit) {
            return Err(InvalidPage);
        }
        Ok(Self { before, limit })
    }

    /// Returns the exclusive upper bound on row cursors.
    pub fn before(self) -> Option<u64> {
        self.before
    }

    /// Returns the maximum number of rows to include in the page.
    pub fn limit(self) -> usize {
        self.limit
    }

    /// Pages entries already ordered by descending cursor.
    pub fn select<T>(self, entries: impl IntoIterator<Item = (u64, T)>) -> Page<T> {
        let entries = entries
            .into_iter()
            .filter(|(cursor, _)| self.before.is_none_or(|before| *cursor < before))
            .take(self.limit + 1)
            .collect();
        Page::new(entries, self.limit, |(cursor, _)| *cursor).map(|(_, item)| item)
    }
}

/// A page and the exclusive cursor for the next request, if more rows exist.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next_cursor: Option<u64>,
}

impl<T> Page<T> {
    /// Builds a page from rows in descending cursor order. Include one extra
    /// row when available so the last returned row can supply the next cursor.
    pub fn new(mut items: Vec<T>, limit: usize, id: impl Fn(&T) -> u64) -> Self {
        let has_more = items.len() > limit;
        items.truncate(limit);
        let next_cursor = if has_more { items.last().map(id) } else { None };
        Self { items, next_cursor }
    }

    /// Converts the items in order and carries the cursor into the resulting page.
    pub fn map<U>(self, convert: impl FnMut(T) -> U) -> Page<U> {
        Page {
            items: self.items.into_iter().map(convert).collect(),
            next_cursor: self.next_cursor,
        }
    }
}
