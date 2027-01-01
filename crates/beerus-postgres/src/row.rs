use std::rc::Rc;

use crate::error::{Kind, PgError, Result};
use crate::types::FromSql;

/// A result column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    /// Its name.
    pub name: String,
    /// Its type OID.
    pub oid: u32,
}

/// One result row, in text format.
#[derive(Clone, Debug)]
pub struct Row {
    columns: Rc<[Column]>,
    data: Vec<u8>,
    ranges: Vec<Option<(usize, usize)>>,
}

/// A column by position or by name.
pub trait ColumnIndex {
    /// Its position in `columns`.
    fn index(&self, columns: &[Column]) -> Option<usize>;
}

impl ColumnIndex for usize {
    fn index(&self, columns: &[Column]) -> Option<usize> {
        (*self < columns.len()).then_some(*self)
    }
}

impl ColumnIndex for &str {
    fn index(&self, columns: &[Column]) -> Option<usize> {
        columns.iter().position(|c| c.name == *self)
    }
}

impl Row {
    pub(crate) fn new(columns: Rc<[Column]>, data: Vec<u8>, ranges: Vec<Option<(usize, usize)>>) -> Row {
        Row { columns, data, ranges }
    }

    /// The columns.
    #[must_use]
    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    /// How many values.
    #[must_use]
    pub fn len(&self) -> usize {
        self.ranges.len()
    }

    /// Whether the row has no values.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }

    /// The raw text of a value; `None` for `NULL`.
    #[must_use]
    pub fn raw(&self, i: usize) -> Option<&[u8]> {
        self.ranges.get(i).copied().flatten().map(|(a, b)| &self.data[a..b])
    }

    /// Read a value.
    ///
    /// # Errors
    /// [`Kind::Decode`] when the column is missing or the value does not
    /// convert.
    pub fn get<T: FromSql>(&self, col: impl ColumnIndex) -> Result<T> {
        let i = col.index(&self.columns).ok_or_else(|| PgError::new(Kind::Decode, "no such column"))?;
        T::from_sql(self.raw(i)).map_err(|e| PgError::new(Kind::Decode, format!("column {}: {e}", self.columns[i].name)))
    }
}
