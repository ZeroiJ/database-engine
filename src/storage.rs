use crate::btree::{BTree, Row, BTREE_DEGREE};
use crate::buffer::BufferPoolManager;
use crate::catalog::{Catalog, IndexMeta, TableMeta};
use crate::disk::{DiskManager, RecordId};
use crate::disk_btree::{DiskBTree, DiskBTreeNode};
use crate::parser::{ColumnDef, Condition, DataType, Operator, Value, WhereClause};
use crate::table_heap::TableHeap;
use serde::{Deserialize, Serialize};
use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::fs;
use std::hash::{Hash, Hasher};
use std::path::Path;
use std::sync::{Arc, Mutex, RwLock};

pub type RowBTree = BTree<Row>;
pub type IndexBTree = BTree<Vec<i64>>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Index {
    pub name: String,
    pub table: String,
    pub column: String,
    pub tree: IndexBTree,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Table {
    pub name: String,
    pub columns: Vec<ColumnDef>,
    pub rows: BTree,
    pub indexes: HashMap<String, Index>,
    #[serde(skip)]
    pub next_row_id: i64,
}

pub struct TableDisk {
    pub name: String,
    pub columns: Vec<ColumnDef>,
    pub heap: TableHeap,
    pub primary_index: DiskBTree,
    pub indexes: HashMap<String, Index>,
    pub next_row_id: i64,
    #[allow(dead_code)]
    buffer_pool: Arc<Mutex<BufferPoolManager>>,
}

impl TableDisk {
    pub fn new(
        name: String,
        columns: Vec<ColumnDef>,
        buffer_pool: Arc<Mutex<BufferPoolManager>>,
    ) -> Self {
        let heap = TableHeap::new(buffer_pool.clone());
        let root_page_id = {
            let mut pool = buffer_pool.lock().unwrap();
            let page = pool.new_page().unwrap().unwrap();
            let id = page.id;
            pool.unpin_page(id, true);
            id
        };
        let primary_index = DiskBTree::new(buffer_pool.clone(), root_page_id);

        Self {
            name,
            columns,
            heap,
            primary_index,
            indexes: HashMap::new(),
            next_row_id: 1,
            buffer_pool,
        }
    }

    pub fn insert(&mut self, row: Row) -> Result<i64, String> {
        let pk = self.next_row_id;
        self.next_row_id += 1;
        let record_id = self.heap.insert_row(row)?;
        self.primary_index.insert(pk as i64, record_id);
        Ok(pk)
    }

    pub fn select_by_pk(&self, pk: i64) -> Option<Row> {
        let record_id = self.primary_index.search(pk)?;
        self.heap.get_row(record_id)
    }
}

#[derive(Debug, Clone)]
pub struct Database {
    pub tables: Arc<RwLock<HashMap<String, Arc<RwLock<Table>>>>>,
    pub index_names: Arc<RwLock<HashMap<String, String>>>,
    pub next_id: Arc<RwLock<u64>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SerializableDatabase {
    pub tables: HashMap<String, Table>,
    pub index_names: HashMap<String, String>,
    pub next_id: u64,
}

impl From<&Database> for SerializableDatabase {
    fn from(db: &Database) -> Self {
        let tables: HashMap<String, Table> = db
            .tables
            .read()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), v.read().unwrap().clone()))
            .collect();
        SerializableDatabase {
            tables,
            index_names: db.index_names.read().unwrap().clone(),
            next_id: *db.next_id.read().unwrap(),
        }
    }
}

impl Database {
    pub fn new() -> Self {
        Database {
            tables: Arc::new(RwLock::new(HashMap::new())),
            index_names: Arc::new(RwLock::new(HashMap::new())),
            next_id: Arc::new(RwLock::new(1u64)),
        }
    }

    pub fn create_table(&self, name: String, columns: Vec<ColumnDef>) -> Result<(), String> {
        let mut tables = self.tables.write().unwrap();
        if tables.contains_key(&name) {
            return Err(format!("Table '{}' already exists", name));
        }
        let table = Table {
            name: name.clone(),
            columns,
            rows: BTree::new(BTREE_DEGREE),
            indexes: HashMap::new(),
            next_row_id: 1,
        };
        tables.insert(name, Arc::new(RwLock::new(table)));
        Ok(())
    }

    pub fn get_table(&self, name: &str) -> Option<Arc<RwLock<Table>>> {
        let tables = self.tables.read().unwrap();
        tables.get(name).cloned()
    }

    fn value_to_index_key(value: &Value) -> i64 {
        match value {
            Value::Integer(n) => *n,
            Value::Float(f) => {
                // Normalize -0.0 to +0.0 so both share the same ordered key.
                let f = if *f == 0.0 { 0.0 } else { *f };
                // IEEE 754 ordered mapping: preserves f64 ordering as i64
                let bits = f.to_bits();
                let ordered = if (bits as i64) < 0 {
                    !bits // Negative: flip all bits to reverse order within negatives
                } else {
                    bits | (1u64 << 63) // Positive: set sign bit to shift to upper half
                };
                (ordered ^ (1u64 << 63)) as i64 // XOR sign bit to fix cross-range ordering
            }
            Value::Boolean(b) => {
                if *b {
                    1
                } else {
                    0
                }
            }
            Value::Text(s) => {
                // SipHash-2-4 via DefaultHasher: collision-resistant, high quality
                let mut hasher = DefaultHasher::new();
                s.hash(&mut hasher);
                hasher.finish() as i64
            }
        }
    }

    pub fn create_index(
        &self,
        table: String,
        index_name: String,
        column: String,
    ) -> Result<(), String> {
        let table_lock = self
            .get_table(&table)
            .ok_or_else(|| format!("Table not found: {}", table))?;
        let mut table = table_lock.write().unwrap();

        if table.indexes.contains_key(&index_name) {
            return Err(format!("Index '{}' already exists", index_name));
        }

        let col_idx = table
            .columns
            .iter()
            .position(|c| c.name == column)
            .ok_or_else(|| format!("Column '{}' not found in table", column))?;

            let mut index_tree = IndexBTree::new(BTREE_DEGREE);


        for (row_id, row) in table.rows.inorder() {
            let col_value = row.get(col_idx).cloned().ok_or("Column value not found")?;
            let key = Self::value_to_index_key(&col_value);

            if let Some(existing) = index_tree.search(key) {
                let mut row_ids = existing;
                row_ids.push(row_id);
                index_tree.insert(key, row_ids);
            } else {
                index_tree.insert(key, vec![row_id]);
            }
        }

        let table_name = table.name.clone();
        table.indexes.insert(
            index_name.clone(),
            Index {
                name: index_name.clone(),
                table: table_name,
                column,
                tree: index_tree,
            },
        );

        self.index_names
            .write()
            .unwrap()
            .insert(index_name, table.name.clone());

        Ok(())
    }

    pub fn drop_index(&self, index_name: String) -> Result<(), String> {
        let table_name = self
            .index_names
            .write()
            .unwrap()
            .get(&index_name)
            .ok_or_else(|| format!("Index '{}' not found", index_name))?
            .clone();

        let table_lock = self.get_table(&table_name).ok_or("Table not found")?;
        let mut table = table_lock.write().unwrap();

        table.indexes.remove(&index_name);
        self.index_names.write().unwrap().remove(&index_name);

        Ok(())
    }

    pub fn drop_table(&self, table_name: String) -> Result<(), String> {
        let mut tables = self.tables.write().unwrap();
        if !tables.contains_key(&table_name) {
            return Err(format!("Table '{}' not found", table_name));
        }

        let indexes_to_remove: Vec<String> = self
            .index_names
            .read()
            .unwrap()
            .iter()
            .filter(|(_, t)| *t == &table_name)
            .map(|(idx, _)| idx.clone())
            .collect();

        for idx in indexes_to_remove {
            self.index_names.write().unwrap().remove(&idx);
        }

        tables.remove(&table_name);
        Ok(())
    }

    pub fn insert(&self, table: String, values: Vec<Value>) -> Result<i64, String> {
        let table_lock = self
            .get_table(&table)
            .ok_or_else(|| format!("Table not found: {}", table))?;
        let mut table = table_lock.write().unwrap();

        if values.len() != table.columns.len() {
            return Err(format!(
                "Column count mismatch: expected {}, got {}",
                table.columns.len(),
                values.len()
            ));
        }

        for (i, value) in values.iter().enumerate() {
            let col_type = &table.columns[i].data_type;
            match (value, col_type) {
                (Value::Integer(_), DataType::Int) => {}
                (Value::Float(_), DataType::Float) => {}
                (Value::Integer(_), DataType::Float) => {}
                (Value::Boolean(_), DataType::Boolean) => {}
                (Value::Text(_), DataType::Text) => {}
                (Value::Integer(_), DataType::Text) => {
                    return Err(format!(
                        "Cannot assign INT value to TEXT column '{}'",
                        table.columns[i].name
                    ))
                }
                (Value::Float(_), DataType::Text) => {
                    return Err(format!(
                        "Cannot assign FLOAT value to TEXT column '{}'",
                        table.columns[i].name
                    ))
                }
                (Value::Boolean(_), DataType::Text) => {
                    return Err(format!(
                        "Cannot assign BOOLEAN value to TEXT column '{}'",
                        table.columns[i].name
                    ))
                }
                (Value::Text(_), DataType::Int) => {
                    return Err(format!(
                        "Cannot assign TEXT value to INT column '{}'",
                        table.columns[i].name
                    ))
                }
                (Value::Text(_), DataType::Float) => {
                    return Err(format!(
                        "Cannot assign TEXT value to FLOAT column '{}'",
                        table.columns[i].name
                    ))
                }
                (Value::Text(_), DataType::Boolean) => {
                    return Err(format!(
                        "Cannot assign TEXT value to BOOLEAN column '{}'",
                        table.columns[i].name
                    ))
                }
                _ => {}
            }
        }

        let row_id = table.next_row_id;
        table.next_row_id += 1;
        table.rows.insert(row_id, values.clone());

        let columns_snapshot: Vec<ColumnDef> = table.columns.clone();
        let indexes_snapshot: Vec<(String, Index)> = table
            .indexes
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        for (index_name, mut index) in indexes_snapshot {
            let col_idx = columns_snapshot
                .iter()
                .position(|c| c.name == index.column)
                .unwrap();
            if let Some(col_value) = values.get(col_idx) {
                let key = Self::value_to_index_key(col_value);
                if let Some(existing) = index.tree.search(key) {
                    let mut row_ids = existing;
                    row_ids.push(row_id);
                    index.tree.insert(key, row_ids);
                } else {
                    index.tree.insert(key, vec![row_id]);
                }
                table.indexes.insert(index_name, index);
            }
        }

        Ok(row_id)
    }

    pub fn select(
        &self,
        table: String,
        columns: Vec<String>,
        condition: Option<WhereClause>,
        order_by: Option<(String, bool)>,
        limit: Option<usize>,
    ) -> Result<(Vec<Row>, bool), String> {
        let table_lock = self
            .get_table(&table)
            .ok_or_else(|| format!("Table not found: {}", table))?;
        let table = table_lock.read().unwrap();

        let column_indices: Vec<usize> = if columns.contains(&"*".to_string()) {
            (0..table.columns.len()).collect()
        } else {
            columns
                .iter()
                .map(|col_name| {
                    table
                        .columns
                        .iter()
                        .position(|c| &c.name == col_name)
                        .ok_or_else(|| format!("Column not found: {}", col_name))
                })
                .collect::<Result<Vec<_>, _>>()?
        };

        let mut used_index = false;
        let mut results: Vec<Row>;

        if let Some(ref where_clause) = condition {
            if Self::has_indexed_range_condition(where_clause, &table) {
                if let Some(range_cond) = Self::extract_range_index_condition(where_clause) {
                    if let Some(index) = table
                        .indexes
                        .values()
                        .find(|i| i.column == range_cond.column)
                    {
                        let col_type = table
                            .columns
                            .iter()
                            .find(|c| c.name == range_cond.column)
                            .map(|c| &c.data_type);

                        let index_entries = match col_type {
                            Some(DataType::Int) | Some(DataType::Boolean) => {
                                let key = Self::value_to_index_key(&range_cond.value);
                                match range_cond.operator {
                                    Operator::Gt => index.tree.range_gt(key),
                                    Operator::Lt => index.tree.range_to(key),
                                    _ => index.tree.inorder(),
                                }
                            }
                            _ => index.tree.inorder(),
                        };

                        let mut matched_row_ids: Vec<i64> = Vec::new();
                        for (_idx_key, row_ids) in index_entries {
                            let has_match = row_ids.iter().any(|&row_id| {
                                if let Some(row) = table.rows.search(row_id) {
                                    if let Some(col_idx) = table
                                        .columns
                                        .iter()
                                        .position(|c| c.name == range_cond.column)
                                    {
                                        if let Some(col_val) = row.get(col_idx) {
                                            return Self::compare_values(
                                                col_val,
                                                &range_cond.value,
                                            ) == match range_cond.operator {
                                                Operator::Gt => Some(std::cmp::Ordering::Greater),
                                                Operator::Lt => Some(std::cmp::Ordering::Less),
                                                _ => Some(std::cmp::Ordering::Equal),
                                            };
                                        }
                                    }
                                }
                                false
                            });
                            if has_match {
                                matched_row_ids.extend(row_ids);
                            }
                        }
                        matched_row_ids.sort_unstable();
                        matched_row_ids.dedup();
                        results = matched_row_ids
                            .iter()
                            .filter_map(|row_id| table.rows.search(*row_id))
                            .map(|row| column_indices.iter().map(|&i| row[i].clone()).collect())
                            .collect();
                        used_index = true;
                    } else {
                        let all_rows = table.rows.inorder();
                        results = all_rows
                            .iter()
                            .filter(|(_, row)| {
                                Self::evaluate_where_static(row, &table.columns, where_clause)
                            })
                            .map(|(_, row)| {
                                column_indices.iter().map(|&i| row[i].clone()).collect()
                            })
                            .collect();
                    }
                } else {
                    let all_rows = table.rows.inorder();
                    results = all_rows
                        .iter()
                        .filter(|(_, row)| {
                            Self::evaluate_where_static(row, &table.columns, where_clause)
                        })
                        .map(|(_, row)| column_indices.iter().map(|&i| row[i].clone()).collect())
                        .collect();
                }
            } else if let Some(simple_cond) = Self::extract_simple_index_condition(where_clause) {
                if let Some(index) = table
                    .indexes
                    .values()
                    .find(|i| i.column == simple_cond.column)
                {
                    if simple_cond.operator == Operator::Eq {
                        let key = Self::value_to_index_key(&simple_cond.value);
                        if let Some(row_ids) = index.tree.search(key) {
                            results = row_ids
                                .iter()
                                .filter_map(|row_id| table.rows.search(*row_id))
                                .map(|row| column_indices.iter().map(|&i| row[i].clone()).collect())
                                .collect();
                            used_index = true;
                        } else {
                            results = vec![];
                            used_index = true;
                        }
                    } else {
                        let all_rows = table.rows.inorder();
                        results = all_rows
                            .iter()
                            .filter(|(_, row)| {
                                Self::evaluate_where_static(row, &table.columns, where_clause)
                            })
                            .map(|(_, row)| {
                                column_indices.iter().map(|&i| row[i].clone()).collect()
                            })
                            .collect();
                    }
                } else {
                    let all_rows = table.rows.inorder();
                    results = all_rows
                        .iter()
                        .filter(|(_, row)| {
                            Self::evaluate_where_static(row, &table.columns, where_clause)
                        })
                        .map(|(_, row)| column_indices.iter().map(|&i| row[i].clone()).collect())
                        .collect();
                }
            } else {
                let all_rows = table.rows.inorder();
                results = all_rows
                    .iter()
                    .filter(|(_, row)| {
                        Self::evaluate_where_static(row, &table.columns, where_clause)
                    })
                    .map(|(_, row)| column_indices.iter().map(|&i| row[i].clone()).collect())
                    .collect();
            }
        } else {
            let all_rows = table.rows.inorder();
            results = all_rows
                .iter()
                .map(|(_, row)| column_indices.iter().map(|&i| row[i].clone()).collect())
                .collect();
        }

        if let Some((ref order_col, ascending)) = order_by {
            if let Some(col_idx) = table.columns.iter().position(|c| &c.name == order_col) {
                // Map from schema column index to projected result index
                let result_idx = column_indices.iter().position(|&i| i == col_idx).unwrap_or(col_idx);
                results.sort_by(|a, b| {
                    let a_val = a.get(result_idx);
                    let b_val = b.get(result_idx);
                    match (a_val, b_val) {
                        (Some(av), Some(bv)) => {
                            let cmp = Self::compare_values(av, bv);
                            let ord = cmp.unwrap_or(std::cmp::Ordering::Equal);
                            if ascending {
                                ord
                            } else {
                                ord.reverse()
                            }
                        }
                        _ => std::cmp::Ordering::Equal,
                    }
                });
            }
        }

        if let Some(n) = limit {
            results.truncate(n);
        }

        Ok((results, used_index))
    }

    pub fn delete(&self, table: String, condition: Option<WhereClause>) -> Result<usize, String> {
        let table_lock = self
            .get_table(&table)
            .ok_or_else(|| format!("Table not found: {}", table))?;
        let mut table = table_lock.write().unwrap();

        let columns = table.columns.clone();

        let all_rows = table.rows.inorder();

        let keys_to_delete: Vec<i64> = all_rows
            .iter()
            .filter(|(_, row)| {
                if let Some(ref cond) = condition {
                    Self::evaluate_where_static(row, &columns, cond)
                } else {
                    true
                }
            })
            .map(|(key, _)| *key)
            .collect();

        for key in &keys_to_delete {
            table.rows.delete(*key);
        }

        let columns_snapshot: Vec<ColumnDef> = table.columns.clone();
        let indexes_snapshot: Vec<(String, Index)> = table
            .indexes
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        for (index_name, mut index) in indexes_snapshot {
            for key in &keys_to_delete {
                if let Some(row) = table.rows.search(*key) {
                    let col_idx = columns_snapshot
                        .iter()
                        .position(|c| c.name == index.column)
                        .unwrap();
                    if let Some(col_value) = row.get(col_idx) {
                        let idx_key = Self::value_to_index_key(col_value);
                        if let Some(existing) = index.tree.search(idx_key) {
                            let row_ids: Vec<i64> =
                                existing.iter().filter(|&&r| r != *key).cloned().collect();
                            index.tree.delete(idx_key);
                            if !row_ids.is_empty() {
                                index.tree.insert(idx_key, row_ids);
                            }
                        }
                    }
                }
            }
            table.indexes.insert(index_name, index);
        }

        Ok(keys_to_delete.len())
    }

    pub fn update(
        &self,
        table: String,
        column: String,
        value: Value,
        condition: Option<WhereClause>,
    ) -> Result<usize, String> {
        let table_lock = self
            .get_table(&table)
            .ok_or_else(|| format!("Table not found: {}", table))?;
        let mut table = table_lock.write().unwrap();

        let col_idx = table
            .columns
            .iter()
            .position(|c| c.name == column)
            .ok_or_else(|| format!("Column not found: {}", column))?;

        let column_type = &table.columns[col_idx].data_type;
        match (&value, column_type) {
            (Value::Integer(_), DataType::Int) => {}
            (Value::Float(_), DataType::Float) => {}
            (Value::Integer(_), DataType::Float) => {}
            (Value::Boolean(_), DataType::Boolean) => {}
            (Value::Text(_), DataType::Text) => {}
            (Value::Integer(_), DataType::Text) => {
                return Err(format!(
                    "Cannot assign INT value to TEXT column '{}'",
                    column
                ))
            }
            (Value::Float(_), DataType::Text) => {
                return Err(format!(
                    "Cannot assign FLOAT value to TEXT column '{}'",
                    column
                ))
            }
            (Value::Boolean(_), DataType::Text) => {
                return Err(format!(
                    "Cannot assign BOOLEAN value to TEXT column '{}'",
                    column
                ))
            }
            (Value::Text(_), DataType::Int) => {
                return Err(format!(
                    "Cannot assign TEXT value to INT column '{}'",
                    column
                ))
            }
            (Value::Text(_), DataType::Float) => {
                return Err(format!(
                    "Cannot assign TEXT value to FLOAT column '{}'",
                    column
                ))
            }
            (Value::Text(_), DataType::Boolean) => {
                return Err(format!(
                    "Cannot assign TEXT value to BOOLEAN column '{}'",
                    column
                ))
            }
            _ => {}
        }

        let columns = table.columns.clone();

        // ponytail: index lookup avoids full scan for equality WHERE
        let keys_to_update: Vec<i64> = 'search: {
            if let Some(ref cond) = condition {
                if let WhereClause::Single(c) = cond {
                    if c.operator == Operator::Eq {
                        if let Some(index) =
                            table.indexes.values().find(|i| i.column == c.column)
                        {
                            let idx_key = Self::value_to_index_key(&c.value);
                            break 'search index.tree.search(idx_key).unwrap_or_default();
                        }
                    }
                }
            }
            // Fallback: full table scan
            table
                .rows
                .inorder()
                .iter()
                .filter(|(_, row)| {
                    if let Some(ref cond) = condition {
                        Self::evaluate_where_static(row, &columns, cond)
                    } else {
                        true
                    }
                })
                .map(|(key, _)| *key)
                .collect()
        };

        let count = keys_to_update.len();

        for key in keys_to_update {
            if let Some(row) = table.rows.search(key) {
                let old_value = row.get(col_idx).cloned();
                let mut new_row = row.clone();
                new_row[col_idx] = value.clone();
                table.rows.delete(key);
                table.rows.insert(key, new_row.clone());

                for (_, index) in &mut table.indexes {
                    if index.column == column {
                        if let Some(ref old_val) = old_value {
                            let old_key = Self::value_to_index_key(&old_val);
                            if let Some(existing) = index.tree.search(old_key) {
                                let row_ids: Vec<i64> =
                                    existing.iter().filter(|&&r| r != key).cloned().collect();
                                index.tree.delete(old_key);
                                if !row_ids.is_empty() {
                                    index.tree.insert(old_key, row_ids);
                                }
                            }
                        }

                        let new_key = Self::value_to_index_key(&value);
                        if let Some(existing) = index.tree.search(new_key) {
                            let mut row_ids = existing;
                            row_ids.push(key);
                            index.tree.insert(new_key, row_ids);
                        } else {
                            index.tree.insert(new_key, vec![key]);
                        }
                    }
                }
            }
        }

        Ok(count)
    }

    fn evaluate_condition_static(row: &Row, columns: &[ColumnDef], condition: &Condition) -> bool {
        let col_idx = columns.iter().position(|c| c.name == condition.column);
        let col_idx = match col_idx {
            Some(i) => i,
            None => return false,
        };

        let row_value = match row.get(col_idx) {
            Some(v) => v,
            None => return false,
        };

        Self::compare_values(row_value, &condition.value)
            == match condition.operator {
                Operator::Eq => Some(std::cmp::Ordering::Equal),
                Operator::Gt => Some(std::cmp::Ordering::Greater),
                Operator::Lt => Some(std::cmp::Ordering::Less),
            }
    }

    pub fn compare_values(row_val: &Value, cond_val: &Value) -> Option<std::cmp::Ordering> {
        match (row_val, cond_val) {
            (Value::Integer(lhs), Value::Integer(rhs)) => Some(lhs.cmp(rhs)),
            (Value::Float(lhs), Value::Float(rhs)) => {
                Some(lhs.partial_cmp(rhs).unwrap_or(std::cmp::Ordering::Equal))
            }
            (Value::Boolean(lhs), Value::Boolean(rhs)) => Some(lhs.cmp(rhs)),
            (Value::Text(lhs), Value::Text(rhs)) => Some(lhs.cmp(rhs)),
            (Value::Integer(lhs), Value::Float(rhs)) => Some(
                (*lhs as f64)
                    .partial_cmp(rhs)
                    .unwrap_or(std::cmp::Ordering::Equal),
            ),
            (Value::Float(lhs), Value::Integer(rhs)) => Some(
                lhs.partial_cmp(&(*rhs as f64))
                    .unwrap_or(std::cmp::Ordering::Equal),
            ),
            _ => None,
        }
    }

    pub fn evaluate_where_static(row: &Row, columns: &[ColumnDef], where_clause: &WhereClause) -> bool {
        match where_clause {
            WhereClause::Single(cond) => Self::evaluate_condition_static(row, columns, cond),
            WhereClause::And(left, right) => {
                Self::evaluate_where_static(row, columns, left)
                    && Self::evaluate_where_static(row, columns, right)
            }
            WhereClause::Or(left, right) => {
                Self::evaluate_where_static(row, columns, left)
                    || Self::evaluate_where_static(row, columns, right)
            }
        }
    }

    fn extract_simple_index_condition(where_clause: &WhereClause) -> Option<Condition> {
        match where_clause {
            WhereClause::Single(cond) => Some(cond.clone()),
            _ => None,
        }
    }

    fn extract_range_index_condition(where_clause: &WhereClause) -> Option<Condition> {
        match where_clause {
            WhereClause::Single(cond) => {
                if matches!(cond.operator, Operator::Gt | Operator::Lt) {
                    Some(cond.clone())
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    fn has_indexed_range_condition(where_clause: &WhereClause, table: &Table) -> bool {
        if let Some(range_cond) = Self::extract_range_index_condition(where_clause) {
            table
                .indexes
                .values()
                .any(|i| i.column == range_cond.column)
        } else {
            false
        }
    }

    pub fn table_count(&self) -> usize {
        self.tables.read().unwrap().len()
    }

    pub fn table_names(&self) -> Vec<String> {
        self.tables.read().unwrap().keys().cloned().collect()
    }

    pub fn save(&self, path: &str) -> Result<(), String> {
        let serializable = SerializableDatabase::from(self);
        let json = serde_json::to_string_pretty(&serializable)
            .map_err(|e| format!("Serialization error: {}", e))?;
        fs::write(path, json).map_err(|e| format!("Write error: {}", e))?;
        Ok(())
    }

    pub fn load(path: &str) -> Result<Database, String> {
        if !Path::new(path).exists() {
            return Ok(Database::new());
        }
        let content = fs::read_to_string(path).map_err(|e| format!("Read error: {}", e))?;
        let serializable: SerializableDatabase =
            serde_json::from_str(&content).map_err(|e| format!("Deserialization error: {}", e))?;

        let tables: HashMap<String, Arc<RwLock<Table>>> = serializable
            .tables
            .into_iter()
            .map(|(k, v)| (k, Arc::new(RwLock::new(v))))
            .collect();

        let db = Database {
            tables: Arc::new(RwLock::new(tables)),
            index_names: Arc::new(RwLock::new(serializable.index_names)),
            next_id: Arc::new(RwLock::new(serializable.next_id)),
        };
        Ok(db)
    }
}

impl Default for Database {
    fn default() -> Self {
        Self::new()
    }
}

// =============================================================================
// DiskDatabase — Disk-backed storage engine
// =============================================================================


const DEFAULT_BUFFER_POOL_SIZE: usize = 1024;

/// A disk-backed database engine. Data is stored in a binary `.db` file using
/// page-based storage (4 KB pages). A `BufferPoolManager` manages page caching,
/// a `Catalog` (page 0) tracks table metadata, and each table has a `TableHeap`
/// (row storage) and `DiskBTree` (primary key index).
pub struct DiskDatabase {
    buffer_pool: Arc<Mutex<BufferPoolManager>>,
    catalog: Catalog,
    db_path: String,
    secondary_indexes: HashMap<String, Index>,
}

impl DiskDatabase {
    /// Create a new database at the given path.
    pub fn new(path: &str) -> Result<Self, String> {
        let dm = DiskManager::new(path)
            .map_err(|e| format!("Failed to create database file: {}", e))?;
        let bpm = Arc::new(Mutex::new(BufferPoolManager::new(DEFAULT_BUFFER_POOL_SIZE, dm)));
        let catalog = Catalog::create(bpm.clone());

        Ok(DiskDatabase {
            buffer_pool: bpm,
            catalog,
            db_path: path.to_string(),
            secondary_indexes: HashMap::new(),
        })
    }

    /// Open an existing database, or create a new one if the file doesn't exist.
    pub fn open(path: &str) -> Result<Self, String> {
        if !Path::new(path).exists() || std::fs::metadata(path).map(|m| m.len()).unwrap_or(0) == 0 {
            return Self::new(path);
        }

        let dm = DiskManager::new(path)
            .map_err(|e| format!("Failed to open database file: {}", e))?;
        let bpm = Arc::new(Mutex::new(BufferPoolManager::new(DEFAULT_BUFFER_POOL_SIZE, dm)));
        let catalog = Catalog::load(bpm.clone())?;

        let mut db = DiskDatabase {
            buffer_pool: bpm,
            catalog,
            db_path: path.to_string(),
            secondary_indexes: HashMap::new(),
        };
        db.load_persisted_indexes()?;
        Ok(db)
    }

    fn load_persisted_indexes(&mut self) -> Result<(), String> {
        let index_metas = self.catalog.indexes().to_vec();
        for idx_meta in index_metas {
            let index =
                self.build_secondary_index(&idx_meta.table, &idx_meta.name, &idx_meta.column)?;
            self.secondary_indexes.insert(idx_meta.name, index);
        }
        Ok(())
    }

    fn column_index_key(value: &Value, col_type: &DataType) -> Option<i64> {
        match (value, col_type) {
            (Value::Integer(n), DataType::Int) => Some(*n),
            (Value::Float(f), DataType::Float) if !f.is_nan() => {
                Some(Database::value_to_index_key(&Value::Float(*f)))
            }
            (Value::Integer(n), DataType::Float) => {
                Some(Database::value_to_index_key(&Value::Float(*n as f64)))
            }
            (Value::Boolean(b), DataType::Boolean) => Some(if *b { 1 } else { 0 }),
            (Value::Text(s), DataType::Text) => {
                Some(Database::value_to_index_key(&Value::Text(s.clone())))
            }
            _ => None,
        }
    }

    fn build_secondary_index(
        &self,
        table: &str,
        index_name: &str,
        column: &str,
    ) -> Result<Index, String> {
        let meta = self
            .catalog
            .get_table(table)
            .ok_or_else(|| format!("Table not found: {}", table))?;

        let col_idx = meta
            .columns
            .iter()
            .position(|c| c.name == column)
            .ok_or_else(|| format!("Column '{}' not found in table '{}'", column, table))?;
        let col_type = meta.columns[col_idx].data_type.clone();

        let heap = TableHeap::open(
            self.buffer_pool.clone(),
            meta.heap_first_page_id,
            meta.heap_last_page_id,
        );
        let all_rows = heap.scan()?;
        let row_by_rid: HashMap<RecordId, &Row> =
            all_rows.iter().map(|(rid, row)| (*rid, row)).collect();

        let primary_index = DiskBTree::new(self.buffer_pool.clone(), meta.index_root_page_id);
        let entries = primary_index.inorder();

        let mut index_tree = IndexBTree::new(BTREE_DEGREE);

        for (row_id, record_id) in &entries {
            if let Some(row) = row_by_rid.get(record_id) {
                if let Some(col_val) = row.get(col_idx) {
                    let key = Self::column_index_key(col_val, &col_type)
                        .unwrap_or_else(|| Database::value_to_index_key(col_val));
                    if let Some(existing) = index_tree.search(key) {
                        let mut row_ids = existing;
                        row_ids.push(*row_id);
                        index_tree.insert(key, row_ids);
                    } else {
                        index_tree.insert(key, vec![*row_id]);
                    }
                }
            }
        }

        Ok(Index {
            name: index_name.to_string(),
            table: table.to_string(),
            column: column.to_string(),
            tree: index_tree,
        })
    }

    /// Flush all dirty pages to disk.
    pub fn flush(&self) -> Result<(), String> {
        let mut pool = self.buffer_pool.lock().unwrap();
        pool.flush_all_pages()
            .map_err(|e| format!("Failed to flush pages: {}", e))
    }

    /// Create a new table with the given name and columns.
    pub fn create_table(&mut self, name: String, columns: Vec<ColumnDef>) -> Result<(), String> {
        if self.catalog.get_table(&name).is_some() {
            return Err(format!("Table '{}' already exists", name));
        }

        // Allocate heap for the table (creates first page)
        let heap = TableHeap::new(self.buffer_pool.clone());
        let heap_first = heap.first_page_id;
        let heap_last = heap.last_page_id;

        // Allocate a root page for the primary key B-Tree index
        let index_root_page_id = {
            let mut pool = self.buffer_pool.lock().unwrap();
            let page = pool.new_page()
                .map_err(|e| format!("Failed to allocate index page: {}", e))?
                .ok_or("Buffer pool full")?;
            let page_id = page.id;
            let node = DiskBTreeNode::new(page_id, true);
            page.data = node.encode();
            pool.unpin_page(page_id, true);
            page_id
        };

        let meta = TableMeta {
            name: name.clone(),
            columns,
            heap_first_page_id: heap_first,
            heap_last_page_id: heap_last,
            index_root_page_id,
            next_row_id: 1,
        };

        self.catalog.add_table(meta)?;
        self.flush()?;
        Ok(())
    }

    /// Drop a table.
    pub fn drop_table(&mut self, name: String) -> Result<(), String> {
        self.catalog.remove_table(&name)?;
        self.secondary_indexes.retain(|_, idx| idx.table != name);
        self.catalog.remove_indexes_for_table(&name)?;
        self.flush()?;
        // Note: pages are not reclaimed (no free-list yet). This is acceptable
        // for now; a future improvement would add page reclamation.
        Ok(())
    }

    /// Insert a row into a table.
    pub fn insert(&mut self, table: String, values: Vec<Value>) -> Result<i64, String> {
        let meta = self.catalog.get_table(&table)
            .ok_or_else(|| format!("Table not found: {}", table))?;

        // Validate column count
        if values.len() != meta.columns.len() {
            return Err(format!(
                "Column count mismatch: expected {}, got {}",
                meta.columns.len(),
                values.len()
            ));
        }

        // Validate types
        for (i, value) in values.iter().enumerate() {
            Self::validate_type(value, &meta.columns[i])?;
        }

        let row_id = meta.next_row_id;
        let heap_first = meta.heap_first_page_id;
        let heap_last = meta.heap_last_page_id;
        let index_root = meta.index_root_page_id;

        let mut idx_keys: Vec<(String, i64)> = Vec::new();
        for idx in self.secondary_indexes.values() {
            if idx.table != table {
                continue;
            }
            if let Some(col_idx) = meta.columns.iter().position(|c| c.name == idx.column) {
                if let Some(col_val) = values.get(col_idx) {
                    let key = Self::column_index_key(col_val, &meta.columns[col_idx].data_type)
                        .unwrap_or_else(|| Database::value_to_index_key(col_val));
                    idx_keys.push((idx.name.clone(), key));
                }
            }
        }

        let mut heap = TableHeap::open(self.buffer_pool.clone(), heap_first, heap_last);
        let record_id = heap.insert_row(values)?;

        let mut index = DiskBTree::new(self.buffer_pool.clone(), index_root);
        index.insert(row_id, record_id);

        for (idx_name, key) in &idx_keys {
            if let Some(idx) = self.secondary_indexes.get_mut(idx_name) {
                if let Some(existing) = idx.tree.search(*key) {
                    let mut row_ids = existing;
                    if !row_ids.contains(&row_id) {
                        row_ids.push(row_id);
                    }
                    idx.tree.insert(*key, row_ids);
                } else {
                    idx.tree.insert(*key, vec![row_id]);
                }
            }
        }

        // Update catalog metadata in buffer pool (persisted on flush)
        let meta = self.catalog.get_table_mut(&table).unwrap();
        meta.next_row_id = row_id + 1;
        meta.heap_last_page_id = heap.last_page_id;
        meta.index_root_page_id = index.root_page_id;
        self.catalog.save_in_pool()?;

        Ok(row_id)
    }

    fn index_lookup_key(value: &Value, col_type: &DataType, op: &Operator) -> Option<i64> {
        match op {
            Operator::Eq => Self::column_index_key(value, col_type),
            Operator::Gt | Operator::Lt => match col_type {
                DataType::Int | DataType::Float | DataType::Boolean => {
                    Self::column_index_key(value, col_type)
                }
                // Text secondary indexes use a non-order-preserving hash.
                DataType::Text => None,
            },
        }
    }

    /// Select rows from a table.
    pub fn select(
        &self,
        table: String,
        columns: Vec<String>,
        condition: Option<WhereClause>,
        order_by: Option<(String, bool)>,
        limit: Option<usize>,
    ) -> Result<(Vec<Row>, bool), String> {
        let meta = self.catalog.get_table(&table)
            .ok_or_else(|| format!("Table not found: {}", table))?;

        let table_columns = meta.columns.clone();

        // Resolve column indices
        let column_indices: Vec<usize> = if columns.contains(&"*".to_string()) {
            (0..table_columns.len()).collect()
        } else {
            columns
                .iter()
                .map(|col_name| {
                    table_columns
                        .iter()
                        .position(|c| &c.name == col_name)
                        .ok_or_else(|| format!("Column not found: {}", col_name))
                })
                .collect::<Result<Vec<_>, _>>()?
        };

        let mut used_index = false;
        let mut indexed_rows: Option<Vec<Row>> = None;

        if let Some(WhereClause::Single(ref cond)) = condition {
            if let Some(col_def) = table_columns.iter().find(|c| c.name == cond.column) {
                if let Some(key) =
                    Self::index_lookup_key(&cond.value, &col_def.data_type, &cond.operator)
                {
                    if let Some(idx) = self
                        .secondary_indexes
                        .values()
                        .find(|i| i.table == table && i.column == cond.column)
                    {
                        let mut matched_row_ids: Vec<i64> = match cond.operator {
                            Operator::Eq => idx.tree.search(key).unwrap_or_default(),
                            Operator::Gt => idx
                                .tree
                                .range_gt(key)
                                .into_iter()
                                .flat_map(|(_, ids)| ids)
                                .collect(),
                            Operator::Lt => idx
                                .tree
                                .range_to(key)
                                .into_iter()
                                .flat_map(|(_, ids)| ids)
                                .collect(),
                        };
                        matched_row_ids.sort_unstable();
                        matched_row_ids.dedup();

                        let primary_index =
                            DiskBTree::new(self.buffer_pool.clone(), meta.index_root_page_id);
                        let heap = TableHeap::open(
                            self.buffer_pool.clone(),
                            meta.heap_first_page_id,
                            meta.heap_last_page_id,
                        );

                        let mut rows = Vec::with_capacity(matched_row_ids.len());
                        for row_id in matched_row_ids {
                            if let Some(record_id) = primary_index.search(row_id) {
                                if let Some(row) = heap.get_row(record_id) {
                                    // Verify predicate to guard against hash collisions on TEXT columns.
                                    if Database::evaluate_where_static(
                                        &row,
                                        &table_columns,
                                        condition.as_ref().unwrap(),
                                    ) {
                                        rows.push(
                                            column_indices.iter().map(|&i| row[i].clone()).collect(),
                                        );
                                    }
                                }
                            }
                        }
                        indexed_rows = Some(rows);
                        used_index = true;
                    }
                }
            }
        }

        let mut results: Vec<Row> = if let Some(rows) = indexed_rows {
            rows
        } else {
            // Full table scan via heap
            let heap = TableHeap::open(
                self.buffer_pool.clone(),
                meta.heap_first_page_id,
                meta.heap_last_page_id,
            );
            let all_rows = heap.scan()?;

            all_rows
                .iter()
                .filter(|(_, row)| {
                    if let Some(ref cond) = condition {
                        Database::evaluate_where_static(row, &table_columns, cond)
                    } else {
                        true
                    }
                })
                .map(|(_, row)| column_indices.iter().map(|&i| row[i].clone()).collect())
                .collect()
        };

        // ORDER BY
        if let Some((ref order_col, ascending)) = order_by {
            if let Some(col_idx) = table_columns.iter().position(|c| &c.name == order_col) {
                // Map from schema column index to projected result index
                let result_idx = column_indices.iter().position(|&i| i == col_idx).unwrap_or(col_idx);
                results.sort_by(|a, b| {
                    let a_val = a.get(result_idx);
                    let b_val = b.get(result_idx);
                    match (a_val, b_val) {
                        (Some(av), Some(bv)) => {
                            let cmp = Database::compare_values(av, bv);
                            let ord = cmp.unwrap_or(std::cmp::Ordering::Equal);
                            if ascending { ord } else { ord.reverse() }
                        }
                        _ => std::cmp::Ordering::Equal,
                    }
                });
            }
        }

        // LIMIT
        if let Some(n) = limit {
            results.truncate(n);
        }

        Ok((results, used_index))
    }

    /// Delete rows matching a condition.
    pub fn delete(&mut self, table: String, condition: Option<WhereClause>) -> Result<usize, String> {
        let meta = self.catalog.get_table(&table)
            .ok_or_else(|| format!("Table not found: {}", table))?;

        let table_columns = meta.columns.clone();
        let heap_first = meta.heap_first_page_id;
        let heap_last = meta.heap_last_page_id;
        let index_root = meta.index_root_page_id;

        // Scan to find matching rows
        let heap = TableHeap::open(self.buffer_pool.clone(), heap_first, heap_last);
        let all_rows = heap.scan()?;
        let row_by_rid: HashMap<RecordId, &Row> =
            all_rows.iter().map(|(rid, row)| (*rid, row)).collect();

        // Get the primary index to find row_id -> record_id mappings
        let mut index = DiskBTree::new(self.buffer_pool.clone(), index_root);
        let index_entries = index.inorder();

        // Match rows against condition
        let mut keys_to_delete: Vec<(i64, RecordId)> = Vec::new();
        for (row_id, record_id) in &index_entries {
            if let Some(row) = row_by_rid.get(record_id) {
                let should_delete = if let Some(ref cond) = condition {
                    Database::evaluate_where_static(row, &table_columns, cond)
                } else {
                    true
                };
                if should_delete {
                    keys_to_delete.push((*row_id, *record_id));
                }
            }
        }

        // Delete from heap and index
        let count = keys_to_delete.len();
        for (row_id, record_id) in &keys_to_delete {
            heap.delete_row(*record_id)?;
            index.delete(*row_id);

            for idx in self.secondary_indexes.values_mut() {
                if idx.table != table {
                    continue;
                }
                let col_idx = table_columns.iter().position(|c| c.name == idx.column);
                if let Some(col_idx) = col_idx {
                    if let Some(row) = row_by_rid.get(record_id) {
                        if let Some(col_val) = row.get(col_idx) {
                            let idx_key =
                                Self::column_index_key(col_val, &table_columns[col_idx].data_type)
                                    .unwrap_or_else(|| Database::value_to_index_key(col_val));
                            if let Some(existing) = idx.tree.search(idx_key) {
                                let row_ids: Vec<i64> =
                                    existing.iter().filter(|&&r| r != *row_id).cloned().collect();
                                idx.tree.delete(idx_key);
                                if !row_ids.is_empty() {
                                    idx.tree.insert(idx_key, row_ids);
                                }
                            }
                        }
                    }
                }
            }
        }

        // Update catalog with potentially changed index root (persisted on flush)
        let meta = self.catalog.get_table_mut(&table).unwrap();
        meta.index_root_page_id = index.root_page_id;
        self.catalog.save_in_pool()?;

        Ok(count)
    }

    /// Update rows matching a condition.
    pub fn update(
        &mut self,
        table: String,
        column: String,
        value: Value,
        condition: Option<WhereClause>,
    ) -> Result<usize, String> {
        let meta = self.catalog.get_table(&table)
            .ok_or_else(|| format!("Table not found: {}", table))?;

        let table_columns = meta.columns.clone();
        let col_idx = table_columns
            .iter()
            .position(|c| c.name == column)
            .ok_or_else(|| format!("Column not found: {}", column))?;

        // Validate type
        Self::validate_type(&value, &table_columns[col_idx])?;

        let heap_first = meta.heap_first_page_id;
        let heap_last = meta.heap_last_page_id;
        let index_root = meta.index_root_page_id;

        // Scan to find matching rows
        let heap = TableHeap::open(self.buffer_pool.clone(), heap_first, heap_last);
        let all_rows = heap.scan()?;
        let row_by_rid: HashMap<RecordId, &Row> =
            all_rows.iter().map(|(rid, row)| (*rid, row)).collect();

        let mut index = DiskBTree::new(self.buffer_pool.clone(), index_root);
        let index_entries = index.inorder();

        // Find rows to update
        let mut rows_to_update: Vec<(i64, RecordId, Row)> = Vec::new();
        for (row_id, record_id) in &index_entries {
            if let Some(row) = row_by_rid.get(record_id) {
                let should_update = if let Some(ref cond) = condition {
                    Database::evaluate_where_static(row, &table_columns, cond)
                } else {
                    true
                };
                if should_update {
                    let mut new_row = (*row).clone();
                    new_row[col_idx] = value.clone();
                    rows_to_update.push((*row_id, *record_id, new_row));
                }
            }
        }

        let count = rows_to_update.len();
        let col_type = table_columns[col_idx].data_type.clone();
        let new_key = Self::column_index_key(&value, &col_type)
            .unwrap_or_else(|| Database::value_to_index_key(&value));

        let mut heap = TableHeap::open(self.buffer_pool.clone(), heap_first, heap_last);
        for (row_id, old_record_id, new_row) in &rows_to_update {
            let new_record_id = heap.update_row(*old_record_id, new_row.clone())?;
            index.delete(*row_id);
            index.insert(*row_id, new_record_id);

            for idx in self.secondary_indexes.values_mut() {
                if idx.table == table && idx.column == column {
                    if let Some(orig_row) = row_by_rid.get(old_record_id) {
                        if let Some(old_col_val) = orig_row.get(col_idx) {
                            let old_key = Self::column_index_key(old_col_val, &col_type)
                                .unwrap_or_else(|| Database::value_to_index_key(old_col_val));
                            if let Some(existing) = idx.tree.search(old_key) {
                                let row_ids: Vec<i64> =
                                    existing.iter().filter(|&&r| r != *row_id).cloned().collect();
                                idx.tree.delete(old_key);
                                if !row_ids.is_empty() {
                                    idx.tree.insert(old_key, row_ids);
                                }
                            }
                        }
                    }
                    if let Some(existing) = idx.tree.search(new_key) {
                        let mut row_ids = existing;
                        if !row_ids.contains(row_id) {
                            row_ids.push(*row_id);
                        }
                        idx.tree.insert(new_key, row_ids);
                    } else {
                        idx.tree.insert(new_key, vec![*row_id]);
                    }
                }
            }
        }

        // Update catalog in buffer pool (persisted on flush)
        let meta = self.catalog.get_table_mut(&table).unwrap();
        meta.heap_last_page_id = heap.last_page_id;
        meta.index_root_page_id = index.root_page_id;
        self.catalog.save_in_pool()?;

        Ok(count)
    }

    pub fn table_count(&self) -> usize {
        self.catalog.table_count()
    }

    pub fn table_names(&self) -> Vec<String> {
        self.catalog.table_names()
    }

    pub fn get_columns(&self, table: &str) -> Option<Vec<ColumnDef>> {
        self.catalog.get_table(table).map(|m| m.columns.clone())
    }

    pub fn get_table_row_count(&self, table: &str) -> usize {
        if let Some(meta) = self.catalog.get_table(table) {
            let heap = TableHeap::open(
                self.buffer_pool.clone(),
                meta.heap_first_page_id,
                meta.heap_last_page_id,
            );
            heap.scan().map(|rows| rows.len()).unwrap_or(0)
        } else {
            0
        }
    }

    pub fn db_file_size(&self) -> u64 {
        std::fs::metadata(&self.db_path).map(|m| m.len()).unwrap_or(0)
    }

    fn validate_type(value: &Value, col: &ColumnDef) -> Result<(), String> {
        match (value, &col.data_type) {
            (Value::Integer(_), DataType::Int) => Ok(()),
            (Value::Float(_), DataType::Float) => Ok(()),
            (Value::Integer(_), DataType::Float) => Ok(()), // int -> float implicit
            (Value::Boolean(_), DataType::Boolean) => Ok(()),
            (Value::Text(_), DataType::Text) => Ok(()),
            _ => Err(format!(
                "Cannot assign {:?} value to {} column '{}'",
                std::mem::discriminant(value),
                match col.data_type {
                    DataType::Int => "INT",
                    DataType::Float => "FLOAT",
                    DataType::Boolean => "BOOLEAN",
                    DataType::Text => "TEXT",
                },
                col.name
            )),
        }
    }

    pub fn create_index(
        &mut self,
        table: String,
        index_name: String,
        column: String,
    ) -> Result<(), String> {
        if self.secondary_indexes.contains_key(&index_name)
            || self.catalog.get_index(&index_name).is_some()
        {
            return Err(format!("Index '{}' already exists", index_name));
        }

        let index = self.build_secondary_index(&table, &index_name, &column)?;

        self.catalog.add_index(IndexMeta {
            name: index_name.clone(),
            table,
            column,
        })?;
        self.secondary_indexes.insert(index_name, index);
        self.flush()?;

        Ok(())
    }

    pub fn drop_index(&mut self, index_name: String) -> Result<(), String> {
        if !self.secondary_indexes.contains_key(&index_name) {
            return Err(format!("Index '{}' not found", index_name));
        }
        self.catalog.remove_index(&index_name)?;
        self.secondary_indexes.remove(&index_name);
        self.flush()?;
        Ok(())
    }

    pub fn list_indexes(&self) -> Vec<IndexMeta> {
        self.catalog.indexes().to_vec()
    }

    pub fn get_index_for_column(&self, table: &str, column: &str) -> Option<(&str, &str)> {
        for idx in self.secondary_indexes.values() {
            if idx.table == table && idx.column == column {
                return Some((&idx.name, &idx.column));
            }
        }
        None
    }

    /// Return `(index_name, column_name)` only when `DiskDatabase::select` will
    /// actually use a secondary index for the given single predicate.
    pub fn get_usable_index_for_condition(
        &self,
        table: &str,
        cond: &Condition,
    ) -> Option<(&str, &str)> {
        let meta = self.catalog.get_table(table)?;
        let col_def = meta.columns.iter().find(|c| c.name == cond.column)?;
        Self::index_lookup_key(&cond.value, &col_def.data_type, &cond.operator)?;
        self.get_index_for_column(table, &cond.column)
    }

    pub fn max_btree_depth(&self) -> usize {
        self.table_names()
            .iter()
            .filter_map(|t| self.catalog.get_table(t))
            .map(|meta| DiskBTree::new(self.buffer_pool.clone(), meta.index_root_page_id).depth())
            .max()
            .unwrap_or(0)
    }

    /// Generate SQL statements (`CREATE TABLE`, `INSERT`, `CREATE INDEX`) that recreate
    /// all tables (or a specific table if `table_filter` is `Some`).
    pub fn dump_sql(&self, table_filter: Option<&str>) -> Result<String, String> {
        let tables: Vec<String> = match table_filter {
            Some(name) => {
                if self.catalog.get_table(name).is_none() {
                    return Err(format!("Table not found: {}", name));
                }
                vec![name.to_string()]
            }
            None => self.table_names(),
        };

        let mut out = String::new();
        for (idx, table_name) in tables.iter().enumerate() {
            if idx > 0 {
                out.push('\n');
            }
            let meta = self
                .catalog
                .get_table(table_name)
                .ok_or_else(|| format!("Table not found: {}", table_name))?;

            let cols_sql: Vec<String> = meta
                .columns
                .iter()
                .map(|c| {
                    let dt = match c.data_type {
                        DataType::Int => "INT",
                        DataType::Text => "TEXT",
                        DataType::Float => "FLOAT",
                        DataType::Boolean => "BOOLEAN",
                    };
                    format!("{} {}", c.name, dt)
                })
                .collect();
            out.push_str(&format!(
                "CREATE TABLE {} ({});\n",
                table_name,
                cols_sql.join(", ")
            ));

            let primary_index = DiskBTree::new(self.buffer_pool.clone(), meta.index_root_page_id);
            let heap = TableHeap::open(
                self.buffer_pool.clone(),
                meta.heap_first_page_id,
                meta.heap_last_page_id,
            );
            for (_row_id, record_id) in primary_index.inorder() {
                if let Some(row) = heap.get_row(record_id) {
                    let vals_sql: Vec<String> = row.iter().map(Self::format_sql_value).collect();
                    out.push_str(&format!(
                        "INSERT INTO {} VALUES ({});\n",
                        table_name,
                        vals_sql.join(", ")
                    ));
                }
            }

            for idx_meta in self.catalog.indexes() {
                if idx_meta.table == *table_name {
                    out.push_str(&format!(
                        "CREATE INDEX {} ON {} ({});\n",
                        idx_meta.name, idx_meta.table, idx_meta.column
                    ));
                }
            }
        }
        Ok(out)
    }

    fn format_sql_value(v: &Value) -> String {
        match v {
            Value::Integer(n) => n.to_string(),
            Value::Float(f) => {
                if f.fract() == 0.0 {
                    format!("{:.1}", f)
                } else {
                    f.to_string()
                }
            }
            Value::Boolean(b) => b.to_string(),
            Value::Text(s) => format!("'{}'", s.replace('\'', "''")),
        }
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::NamedTempFile;

    #[test]
    fn test_create_table() {
        let mut db = Database::new();
        let columns = vec![
            ColumnDef {
                name: "id".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "name".to_string(),
                data_type: DataType::Text,
            },
        ];

        let result = db.create_table("users".to_string(), columns.clone());
        assert!(result.is_ok());

        let result_dup = db.create_table("users".to_string(), columns);
        assert!(result_dup.is_err());
    }

    #[test]
    fn test_insert() {
        let mut db = Database::new();
        let columns = vec![
            ColumnDef {
                name: "id".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "name".to_string(),
                data_type: DataType::Text,
            },
        ];

        db.create_table("users".to_string(), columns).unwrap();

        let result = db.insert(
            "users".to_string(),
            vec![Value::Integer(1), Value::Text("sujal".to_string())],
        );
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), 1);

        let result_bad_count = db.insert("users".to_string(), vec![Value::Integer(1)]);
        assert!(result_bad_count.is_err());

        let result_bad_table = db.insert("nonexistent".to_string(), vec![Value::Integer(1)]);
        assert!(result_bad_table.is_err());
    }

    #[test]
    fn test_select() {
        let mut db = Database::new();
        let columns = vec![
            ColumnDef {
                name: "id".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "name".to_string(),
                data_type: DataType::Text,
            },
        ];

        db.create_table("users".to_string(), columns).unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(1), Value::Text("sujal".to_string())],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(2), Value::Text("alex".to_string())],
        )
        .unwrap();

        let (result, _) = db
            .select("users".to_string(), vec!["*".to_string()], None, None, None)
            .unwrap();
        assert_eq!(result.len(), 2);

        let (result_with_cond, _) = db
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                Some(WhereClause::Single(Condition {
                    column: "id".to_string(),
                    operator: Operator::Gt,
                    value: Value::Integer(1),
                })),
                None,
                None,
            )
            .unwrap();
        assert_eq!(result_with_cond.len(), 1);
    }

    #[test]
    fn test_select_and_or_where_clauses() {
        let mut db = Database::new();
        let columns = vec![
            ColumnDef {
                name: "id".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "age".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "active".to_string(),
                data_type: DataType::Boolean,
            },
        ];

        db.create_table("users".to_string(), columns).unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(1), Value::Integer(20), Value::Boolean(true)],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(2), Value::Integer(16), Value::Boolean(true)],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(3), Value::Integer(25), Value::Boolean(false)],
        )
        .unwrap();

        // SELECT * FROM users WHERE age > 18 AND active = true
        let (res_and, _) = db
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                Some(WhereClause::And(
                    Box::new(WhereClause::Single(Condition {
                        column: "age".to_string(),
                        operator: Operator::Gt,
                        value: Value::Integer(18),
                    })),
                    Box::new(WhereClause::Single(Condition {
                        column: "active".to_string(),
                        operator: Operator::Eq,
                        value: Value::Boolean(true),
                    })),
                )),
                None,
                None,
            )
            .unwrap();
        assert_eq!(res_and.len(), 1);

        // SELECT * FROM users WHERE id = 1 OR id = 3
        let (res_or, _) = db
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                Some(WhereClause::Or(
                    Box::new(WhereClause::Single(Condition {
                        column: "id".to_string(),
                        operator: Operator::Eq,
                        value: Value::Integer(1),
                    })),
                    Box::new(WhereClause::Single(Condition {
                        column: "id".to_string(),
                        operator: Operator::Eq,
                        value: Value::Integer(3),
                    })),
                )),
                None,
                None,
            )
            .unwrap();
        assert_eq!(res_or.len(), 2);
    }

    #[test]
    fn test_delete() {
        let mut db = Database::new();
        let columns = vec![
            ColumnDef {
                name: "id".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "name".to_string(),
                data_type: DataType::Text,
            },
        ];

        db.create_table("users".to_string(), columns).unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(1), Value::Text("sujal".to_string())],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(2), Value::Text("alex".to_string())],
        )
        .unwrap();

        let deleted = db
            .delete(
                "users".to_string(),
                Some(WhereClause::Single(Condition {
                    column: "id".to_string(),
                    operator: Operator::Eq,
                    value: Value::Integer(1),
                })),
            )
            .unwrap();
        assert_eq!(deleted, 1);

        let (remaining, _) = db
            .select("users".to_string(), vec!["*".to_string()], None, None, None)
            .unwrap();
        assert_eq!(remaining.len(), 1);
    }

    #[test]
    fn test_delete_and_or_where() {
        let mut db = Database::new();
        let columns = vec![
            ColumnDef {
                name: "id".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "age".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "active".to_string(),
                data_type: DataType::Boolean,
            },
        ];

        db.create_table("users".to_string(), columns).unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(1), Value::Integer(17), Value::Boolean(true)],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(2), Value::Integer(25), Value::Boolean(false)],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(3), Value::Integer(30), Value::Boolean(true)],
        )
        .unwrap();

        // DELETE FROM users WHERE age < 18 OR active = false
        let deleted = db
            .delete(
                "users".to_string(),
                Some(WhereClause::Or(
                    Box::new(WhereClause::Single(Condition {
                        column: "age".to_string(),
                        operator: Operator::Lt,
                        value: Value::Integer(18),
                    })),
                    Box::new(WhereClause::Single(Condition {
                        column: "active".to_string(),
                        operator: Operator::Eq,
                        value: Value::Boolean(false),
                    })),
                )),
            )
            .unwrap();
        assert_eq!(deleted, 2);

        let (remaining, _) = db
            .select("users".to_string(), vec!["*".to_string()], None, None, None)
            .unwrap();
        assert_eq!(remaining.len(), 1);
    }

    #[test]
    fn test_save_load_roundtrip() {
        let mut db = Database::new();
        let columns = vec![
            ColumnDef {
                name: "id".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "name".to_string(),
                data_type: DataType::Text,
            },
        ];

        db.create_table("users".to_string(), columns).unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(1), Value::Text("sujal".to_string())],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(2), Value::Text("alex".to_string())],
        )
        .unwrap();

        let temp_file = NamedTempFile::new().unwrap();
        let path = temp_file.path().to_str().unwrap();

        db.save(path).unwrap();

        let loaded_db = Database::load(path).unwrap();

        let (result, _) = loaded_db
            .select("users".to_string(), vec!["*".to_string()], None, None, None)
            .unwrap();
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn test_update_without_condition() {
        let mut db = Database::new();
        let columns = vec![
            ColumnDef {
                name: "id".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "name".to_string(),
                data_type: DataType::Text,
            },
        ];

        db.create_table("users".to_string(), columns).unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(1), Value::Text("sujal".to_string())],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(2), Value::Text("alex".to_string())],
        )
        .unwrap();

        let updated = db
            .update(
                "users".to_string(),
                "name".to_string(),
                Value::Text("changed".to_string()),
                None,
            )
            .unwrap();
        assert_eq!(updated, 2);

        let (result, _) = db
            .select("users".to_string(), vec!["*".to_string()], None, None, None)
            .unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0][1], Value::Text("changed".to_string()));
        assert_eq!(result[1][1], Value::Text("changed".to_string()));
    }

    #[test]
    fn test_update_with_condition() {
        let mut db = Database::new();
        let columns = vec![
            ColumnDef {
                name: "id".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "name".to_string(),
                data_type: DataType::Text,
            },
        ];

        db.create_table("users".to_string(), columns).unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(1), Value::Text("sujal".to_string())],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(2), Value::Text("alex".to_string())],
        )
        .unwrap();

        let updated = db
            .update(
                "users".to_string(),
                "name".to_string(),
                Value::Text("updated".to_string()),
                Some(WhereClause::Single(Condition {
                    column: "id".to_string(),
                    operator: Operator::Eq,
                    value: Value::Integer(1),
                })),
            )
            .unwrap();
        assert_eq!(updated, 1);

        let (result, _) = db
            .select("users".to_string(), vec!["*".to_string()], None, None, None)
            .unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0][1], Value::Text("updated".to_string()));
        assert_eq!(result[1][1], Value::Text("alex".to_string()));
    }

    #[test]
    fn test_update_and_where_clause() {
        let mut db = Database::new();
        let columns = vec![
            ColumnDef {
                name: "id".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "age".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "name".to_string(),
                data_type: DataType::Text,
            },
            ColumnDef {
                name: "active".to_string(),
                data_type: DataType::Boolean,
            },
        ];

        db.create_table("users".to_string(), columns).unwrap();
        db.insert(
            "users".to_string(),
            vec![
                Value::Integer(1),
                Value::Integer(25),
                Value::Text("sujal".to_string()),
                Value::Boolean(true),
            ],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![
                Value::Integer(2),
                Value::Integer(30),
                Value::Text("alex".to_string()),
                Value::Boolean(true),
            ],
        )
        .unwrap();

        // UPDATE users SET active = false WHERE age > 18 AND name = 'sujal'
        let updated = db
            .update(
                "users".to_string(),
                "active".to_string(),
                Value::Boolean(false),
                Some(WhereClause::And(
                    Box::new(WhereClause::Single(Condition {
                        column: "age".to_string(),
                        operator: Operator::Gt,
                        value: Value::Integer(18),
                    })),
                    Box::new(WhereClause::Single(Condition {
                        column: "name".to_string(),
                        operator: Operator::Eq,
                        value: Value::Text("sujal".to_string()),
                    })),
                )),
            )
            .unwrap();
        assert_eq!(updated, 1);

        let (result, _) = db
            .select("users".to_string(), vec!["*".to_string()], None, None, None)
            .unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0][3], Value::Boolean(false));
        assert_eq!(result[1][3], Value::Boolean(true));
    }

    #[test]
    fn test_update_nonexistent_table() {
        let mut db = Database::new();
        let result = db.update(
            "users".to_string(),
            "name".to_string(),
            Value::Text("test".to_string()),
            None,
        );
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Table not found"));
    }

    #[test]
    fn test_update_nonexistent_column() {
        let mut db = Database::new();
        let columns = vec![ColumnDef {
            name: "id".to_string(),
            data_type: DataType::Int,
        }];

        db.create_table("users".to_string(), columns).unwrap();
        db.insert("users".to_string(), vec![Value::Integer(1)])
            .unwrap();

        let result = db.update(
            "users".to_string(),
            "nonexistent".to_string(),
            Value::Integer(100),
            None,
        );
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Column not found"));
    }

    #[test]
    fn test_range_scan_gt() {
        let mut db = Database::new();
        let columns = vec![
            ColumnDef {
                name: "id".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "age".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "name".to_string(),
                data_type: DataType::Text,
            },
        ];

        db.create_table("users".to_string(), columns).unwrap();

        for i in 0..10 {
            db.insert(
                "users".to_string(),
                vec![
                    Value::Integer(i),
                    Value::Integer(18 + i),
                    Value::Text(format!("user{}", i)),
                ],
            )
            .unwrap();
        }

        db.create_index(
            "users".to_string(),
            "idx_age".to_string(),
            "age".to_string(),
        )
        .unwrap();

        let (result, index_used) = db
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                Some(WhereClause::Single(Condition {
                    column: "age".to_string(),
                    operator: Operator::Gt,
                    value: Value::Integer(25),
                })),
                None,
                None,
            )
            .unwrap();

        assert!(index_used);
        assert_eq!(result.len(), 2);
        for row in &result {
            if let Value::Integer(age) = row[1] {
                assert!(age > 25);
            }
        }
    }

    #[test]
    fn test_range_scan_lt() {
        let mut db = Database::new();
        let columns = vec![
            ColumnDef {
                name: "id".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "age".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "name".to_string(),
                data_type: DataType::Text,
            },
        ];

        db.create_table("users".to_string(), columns).unwrap();

        for i in 0..10 {
            db.insert(
                "users".to_string(),
                vec![
                    Value::Integer(i),
                    Value::Integer(18 + i),
                    Value::Text(format!("user{}", i)),
                ],
            )
            .unwrap();
        }

        db.create_index(
            "users".to_string(),
            "idx_age".to_string(),
            "age".to_string(),
        )
        .unwrap();

        let (result, index_used) = db
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                Some(WhereClause::Single(Condition {
                    column: "age".to_string(),
                    operator: Operator::Lt,
                    value: Value::Integer(22),
                })),
                None,
                None,
            )
            .unwrap();

        assert!(index_used);
        assert_eq!(result.len(), 4);
        for row in &result {
            if let Value::Integer(age) = row[1] {
                assert!(age < 22);
            }
        }
    }

    #[test]
    fn test_select_order_by_asc() {
        let mut db = Database::new();
        db.create_table(
            "users".to_string(),
            vec![
                ColumnDef {
                    name: "id".to_string(),
                    data_type: DataType::Int,
                },
                ColumnDef {
                    name: "age".to_string(),
                    data_type: DataType::Int,
                },
            ],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(1), Value::Integer(30)],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(2), Value::Integer(20)],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(3), Value::Integer(25)],
        )
        .unwrap();

        let (result, _) = db
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                None,
                Some(("age".to_string(), true)),
                None,
            )
            .unwrap();

        assert_eq!(result.len(), 3);
        if let Value::Integer(age) = result[0][1] {
            assert_eq!(age, 20);
        }
        if let Value::Integer(age) = result[1][1] {
            assert_eq!(age, 25);
        }
        if let Value::Integer(age) = result[2][1] {
            assert_eq!(age, 30);
        }
    }

    #[test]
    fn test_select_order_by_desc() {
        let mut db = Database::new();
        db.create_table(
            "users".to_string(),
            vec![
                ColumnDef {
                    name: "id".to_string(),
                    data_type: DataType::Int,
                },
                ColumnDef {
                    name: "age".to_string(),
                    data_type: DataType::Int,
                },
            ],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(1), Value::Integer(30)],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(2), Value::Integer(20)],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(3), Value::Integer(25)],
        )
        .unwrap();

        let (result, _) = db
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                None,
                Some(("age".to_string(), false)),
                None,
            )
            .unwrap();

        assert_eq!(result.len(), 3);
        if let Value::Integer(age) = result[0][1] {
            assert_eq!(age, 30);
        }
        if let Value::Integer(age) = result[1][1] {
            assert_eq!(age, 25);
        }
        if let Value::Integer(age) = result[2][1] {
            assert_eq!(age, 20);
        }
    }

    #[test]
    fn test_select_limit() {
        let mut db = Database::new();
        db.create_table(
            "users".to_string(),
            vec![ColumnDef {
                name: "id".to_string(),
                data_type: DataType::Int,
            }],
        )
        .unwrap();
        db.insert("users".to_string(), vec![Value::Integer(1)])
            .unwrap();
        db.insert("users".to_string(), vec![Value::Integer(2)])
            .unwrap();
        db.insert("users".to_string(), vec![Value::Integer(3)])
            .unwrap();

        let (result, _) = db
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                None,
                None,
                Some(2),
            )
            .unwrap();

        assert_eq!(result.len(), 2);
    }

    #[test]
    fn test_select_order_by_limit() {
        let mut db = Database::new();
        db.create_table(
            "users".to_string(),
            vec![ColumnDef {
                name: "age".to_string(),
                data_type: DataType::Int,
            }],
        )
        .unwrap();
        db.insert("users".to_string(), vec![Value::Integer(30)])
            .unwrap();
        db.insert("users".to_string(), vec![Value::Integer(20)])
            .unwrap();
        db.insert("users".to_string(), vec![Value::Integer(25)])
            .unwrap();
        db.insert("users".to_string(), vec![Value::Integer(15)])
            .unwrap();

        let (result, _) = db
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                None,
                Some(("age".to_string(), false)),
                Some(2),
            )
            .unwrap();

        assert_eq!(result.len(), 2);
        if let Value::Integer(age) = result[0][0] {
            assert_eq!(age, 30);
        }
        if let Value::Integer(age) = result[1][0] {
            assert_eq!(age, 25);
        }
    }

    #[test]
    fn test_select_where_order_by_limit() {
        let mut db = Database::new();
        db.create_table(
            "users".to_string(),
            vec![
                ColumnDef {
                    name: "id".to_string(),
                    data_type: DataType::Int,
                },
                ColumnDef {
                    name: "active".to_string(),
                    data_type: DataType::Boolean,
                },
                ColumnDef {
                    name: "age".to_string(),
                    data_type: DataType::Int,
                },
            ],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(1), Value::Boolean(true), Value::Integer(25)],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(2), Value::Boolean(false), Value::Integer(30)],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(3), Value::Boolean(true), Value::Integer(20)],
        )
        .unwrap();

        let (result, _) = db
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                Some(WhereClause::Single(Condition {
                    column: "active".to_string(),
                    operator: Operator::Eq,
                    value: Value::Boolean(true),
                })),
                Some(("age".to_string(), true)),
                Some(1),
            )
            .unwrap();

        assert_eq!(result.len(), 1);
        if let Value::Integer(age) = result[0][2] {
            assert_eq!(age, 20);
        }
    }

    #[test]
    fn test_value_to_index_key_hash_no_collision() {
        let keys: Vec<i64> = vec!["alice", "bob", "charlie", "dave", "eve"]
            .into_iter()
            .map(|s| Database::value_to_index_key(&Value::Text(s.to_string())))
            .collect();
        let unique: std::collections::HashSet<i64> = keys.iter().copied().collect();
        assert_eq!(unique.len(), 5);
    }

    #[test]
    fn test_value_to_index_key_float_ordering() {
        let neg = Database::value_to_index_key(&Value::Float(-10.0));
        let zero = Database::value_to_index_key(&Value::Float(0.0));
        let pos1 = Database::value_to_index_key(&Value::Float(1.0));
        let pos2 = Database::value_to_index_key(&Value::Float(2.0));
        assert!(neg < zero, "negative < zero");
        assert!(zero < pos1, "zero < positive");
        assert!(pos1 < pos2, "positive ordering preserved");
    }

    #[test]
    fn test_index_range_scan_gt() {
        let mut db = Database::new();
        db.create_table(
            "t".to_string(),
            vec![
                ColumnDef { name: "id".to_string(), data_type: DataType::Int },
                ColumnDef { name: "val".to_string(), data_type: DataType::Int },
            ],
        )
        .unwrap();
        db.create_index("t".to_string(), "idx_val".to_string(), "val".to_string()).unwrap();

        for i in 0..100 {
            db.insert("t".to_string(), vec![Value::Integer(i), Value::Integer(i * 10)]).unwrap();
        }

        let (result, _) = db.select(
            "t".to_string(),
            vec!["*".to_string()],
            Some(WhereClause::Single(Condition {
                column: "val".to_string(),
                operator: Operator::Gt,
                value: Value::Integer(500),
            })),
            None,
            None,
        )
        .unwrap();

        assert!(!result.is_empty());
        for row in &result {
            if let Value::Integer(v) = &row[1] {
                assert!(*v > 500);
            }
        }
    }

    #[test]
    fn test_index_range_scan_lt() {
        let mut db = Database::new();
        db.create_table(
            "t".to_string(),
            vec![
                ColumnDef { name: "id".to_string(), data_type: DataType::Int },
                ColumnDef { name: "val".to_string(), data_type: DataType::Int },
            ],
        )
        .unwrap();
        db.create_index("t".to_string(), "idx_val".to_string(), "val".to_string()).unwrap();

        for i in 0..100 {
            db.insert("t".to_string(), vec![Value::Integer(i), Value::Integer(i * 10)]).unwrap();
        }

        let (result, _) = db.select(
            "t".to_string(),
            vec!["*".to_string()],
            Some(WhereClause::Single(Condition {
                column: "val".to_string(),
                operator: Operator::Lt,
                value: Value::Integer(300),
            })),
            None,
            None,
        )
        .unwrap();

        assert!(!result.is_empty());
        for row in &result {
            if let Value::Integer(v) = &row[1] {
                assert!(*v < 300);
            }
        }
    }

    #[test]
    fn test_index_insert_maintenance() {
        let mut db = Database::new();
        db.create_table(
            "t".to_string(),
            vec![
                ColumnDef { name: "id".to_string(), data_type: DataType::Int },
                ColumnDef { name: "val".to_string(), data_type: DataType::Int },
            ],
        )
        .unwrap();
        db.create_index("t".to_string(), "idx_val".to_string(), "val".to_string()).unwrap();

        db.insert("t".to_string(), vec![Value::Integer(1), Value::Integer(42)]).unwrap();
        db.insert("t".to_string(), vec![Value::Integer(2), Value::Integer(42)]).unwrap();

        let (result, _) = db.select(
            "t".to_string(),
            vec!["*".to_string()],
            Some(WhereClause::Single(Condition {
                column: "val".to_string(),
                operator: Operator::Eq,
                value: Value::Integer(42),
            })),
            None,
            None,
        )
        .unwrap();
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn test_index_delete_maintenance() {
        let mut db = Database::new();
        db.create_table(
            "t".to_string(),
            vec![
                ColumnDef { name: "id".to_string(), data_type: DataType::Int },
                ColumnDef { name: "val".to_string(), data_type: DataType::Int },
            ],
        )
        .unwrap();
        db.create_index("t".to_string(), "idx_val".to_string(), "val".to_string()).unwrap();

        db.insert("t".to_string(), vec![Value::Integer(1), Value::Integer(42)]).unwrap();
        db.insert("t".to_string(), vec![Value::Integer(2), Value::Integer(42)]).unwrap();

        db.delete("t".to_string(), Some(WhereClause::Single(Condition {
            column: "id".to_string(),
            operator: Operator::Eq,
            value: Value::Integer(1),
        }))).unwrap();

        let (result, _) = db.select(
            "t".to_string(),
            vec!["*".to_string()],
            Some(WhereClause::Single(Condition {
                column: "val".to_string(),
                operator: Operator::Eq,
                value: Value::Integer(42),
            })),
            None,
            None,
        )
        .unwrap();
        assert_eq!(result.len(), 1);
    }
}

#[cfg(test)]
mod disk_db_tests {
    use super::*;
    use crate::parser::{ColumnDef, Condition, DataType, Operator, Value, WhereClause};
    use tempfile::NamedTempFile;

    /// Helper: create a DiskDatabase with a users table.
    fn setup_users_db() -> (DiskDatabase, NamedTempFile) {
        let temp_file = NamedTempFile::new().unwrap();
        let path = temp_file.path().to_str().unwrap();
        let mut db = DiskDatabase::new(path).unwrap();
        let columns = vec![
            ColumnDef {
                name: "id".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "name".to_string(),
                data_type: DataType::Text,
            },
            ColumnDef {
                name: "age".to_string(),
                data_type: DataType::Int,
            },
        ];
        db.create_table("users".to_string(), columns).unwrap();
        (db, temp_file)
    }

    #[test]
    fn test_diskdb_create_table() {
        let (db, _tmp) = setup_users_db();
        assert_eq!(db.table_count(), 1);
        assert_eq!(db.table_names(), vec!["users"]);
        let cols = db.get_columns("users").unwrap();
        assert_eq!(cols.len(), 3);
    }

    #[test]
    fn test_diskdb_create_duplicate_table() {
        let (mut db, _tmp) = setup_users_db();
        let columns = vec![ColumnDef {
            name: "x".to_string(),
            data_type: DataType::Int,
        }];
        let result = db.create_table("users".to_string(), columns);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("already exists"));
    }

    #[test]
    fn test_diskdb_insert_and_select_all() {
        let (mut db, _tmp) = setup_users_db();

        let id1 = db
            .insert(
                "users".to_string(),
                vec![
                    Value::Integer(1),
                    Value::Text("alice".to_string()),
                    Value::Integer(30),
                ],
            )
            .unwrap();
        assert_eq!(id1, 1);

        let id2 = db
            .insert(
                "users".to_string(),
                vec![
                    Value::Integer(2),
                    Value::Text("bob".to_string()),
                    Value::Integer(25),
                ],
            )
            .unwrap();
        assert_eq!(id2, 2);

        let (rows, _) = db
            .select("users".to_string(), vec!["*".to_string()], None, None, None)
            .unwrap();
        assert_eq!(rows.len(), 2);
    }

    #[test]
    fn test_diskdb_select_with_where() {
        let (mut db, _tmp) = setup_users_db();
        db.insert(
            "users".to_string(),
            vec![
                Value::Integer(1),
                Value::Text("alice".to_string()),
                Value::Integer(30),
            ],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![
                Value::Integer(2),
                Value::Text("bob".to_string()),
                Value::Integer(25),
            ],
        )
        .unwrap();

        let (rows, _) = db
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                Some(WhereClause::Single(Condition {
                    column: "age".to_string(),
                    operator: Operator::Gt,
                    value: Value::Integer(25),
                })),
                None,
                None,
            )
            .unwrap();
        assert_eq!(rows.len(), 1);
        if let Value::Text(name) = &rows[0][1] {
            assert_eq!(name, "alice");
        } else {
            panic!("Expected Text value");
        }
    }

    #[test]
    fn test_diskdb_select_column_subset() {
        let (mut db, _tmp) = setup_users_db();
        db.insert(
            "users".to_string(),
            vec![
                Value::Integer(1),
                Value::Text("alice".to_string()),
                Value::Integer(30),
            ],
        )
        .unwrap();

        let (rows, _) = db
            .select(
                "users".to_string(),
                vec!["name".to_string()],
                None,
                None,
                None,
            )
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].len(), 1);
    }

    #[test]
    fn test_diskdb_delete() {
        let (mut db, _tmp) = setup_users_db();
        db.insert(
            "users".to_string(),
            vec![
                Value::Integer(1),
                Value::Text("alice".to_string()),
                Value::Integer(30),
            ],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![
                Value::Integer(2),
                Value::Text("bob".to_string()),
                Value::Integer(25),
            ],
        )
        .unwrap();

        let deleted = db
            .delete(
                "users".to_string(),
                Some(WhereClause::Single(Condition {
                    column: "id".to_string(),
                    operator: Operator::Eq,
                    value: Value::Integer(1),
                })),
            )
            .unwrap();
        assert_eq!(deleted, 1);

        let (remaining, _) = db
            .select("users".to_string(), vec!["*".to_string()], None, None, None)
            .unwrap();
        assert_eq!(remaining.len(), 1);
    }

    #[test]
    fn test_diskdb_update() {
        let (mut db, _tmp) = setup_users_db();
        db.insert(
            "users".to_string(),
            vec![
                Value::Integer(1),
                Value::Text("alice".to_string()),
                Value::Integer(30),
            ],
        )
        .unwrap();

        let updated = db
            .update(
                "users".to_string(),
                "age".to_string(),
                Value::Integer(35),
                Some(WhereClause::Single(Condition {
                    column: "name".to_string(),
                    operator: Operator::Eq,
                    value: Value::Text("alice".to_string()),
                })),
            )
            .unwrap();
        assert_eq!(updated, 1);

        let (rows, _) = db
            .select("users".to_string(), vec!["*".to_string()], None, None, None)
            .unwrap();
        assert_eq!(rows.len(), 1);
        if let Value::Integer(age) = rows[0][2] {
            assert_eq!(age, 35);
        } else {
            panic!("Expected Integer");
        }
    }

    #[test]
    fn test_diskdb_persistence() {
        // Write to a temp file, close, reopen, verify data survives
        let temp_file = NamedTempFile::new().unwrap();
        let path = temp_file.path().to_str().unwrap().to_string();
        let columns = vec![
            ColumnDef {
                name: "id".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "val".to_string(),
                data_type: DataType::Text,
            },
        ];

        {
            let mut db = DiskDatabase::new(&path).unwrap();
            db.create_table("demo".to_string(), columns.clone()).unwrap();
            db.insert(
                "demo".to_string(),
                vec![Value::Integer(42), Value::Text("hello".to_string())],
            )
            .unwrap();
            db.flush().unwrap();
        }

        // Reopen and verify
        {
            let db = DiskDatabase::open(&path).unwrap();
            assert_eq!(db.table_count(), 1);
            assert_eq!(db.table_names(), vec!["demo"]);
            let (rows, _) = db
                .select("demo".to_string(), vec!["*".to_string()], None, None, None)
                .unwrap();
            assert_eq!(rows.len(), 1);
            if let Value::Text(val) = &rows[0][1] {
                assert_eq!(val, "hello");
            } else {
                panic!("Expected Text");
            }
        }
    }

    #[test]
    fn test_diskdb_order_by() {
        let (mut db, _tmp) = setup_users_db();
        db.insert(
            "users".to_string(),
            vec![
                Value::Integer(1),
                Value::Text("c".to_string()),
                Value::Integer(30),
            ],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![
                Value::Integer(2),
                Value::Text("a".to_string()),
                Value::Integer(20),
            ],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![
                Value::Integer(3),
                Value::Text("b".to_string()),
                Value::Integer(25),
            ],
        )
        .unwrap();

        let (rows, _) = db
            .select(
                "users".to_string(),
                vec!["name".to_string()],
                None,
                Some(("name".to_string(), true)),
                None,
            )
            .unwrap();
        assert_eq!(rows.len(), 3);
        if let Value::Text(n) = &rows[0][0] {
            assert_eq!(n, "a");
        } else {
            panic!("Expected Text");
        }
        if let Value::Text(n) = &rows[2][0] {
            assert_eq!(n, "c");
        } else {
            panic!("Expected Text");
        }
    }

    #[test]
    fn test_diskdb_limit() {
        let (mut db, _tmp) = setup_users_db();
        for i in 0..10 {
            db.insert(
                "users".to_string(),
                vec![
                    Value::Integer(i),
                    Value::Text(format!("user{}", i)),
                    Value::Integer(20 + i),
                ],
            )
            .unwrap();
        }

        let (rows, _) = db
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                None,
                None,
                Some(3),
            )
            .unwrap();
        assert_eq!(rows.len(), 3);
    }

    #[test]
    fn test_diskdb_column_count_mismatch() {
        let (mut db, _tmp) = setup_users_db();
        let result = db.insert(
            "users".to_string(),
            vec![Value::Integer(1)],
        );
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Column count mismatch"));
    }

    #[test]
    fn test_diskdb_type_validation() {
        let (mut db, _tmp) = setup_users_db();
        let result = db.insert(
            "users".to_string(),
            vec![
                Value::Integer(1),
                Value::Integer(99),
                Value::Integer(30),
            ],
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_diskdb_drop_table() {
        let (mut db, _tmp) = setup_users_db();
        assert_eq!(db.table_count(), 1);
        db.drop_table("users".to_string()).unwrap();
        assert_eq!(db.table_count(), 0);
    }

    #[test]
    fn test_diskdb_create_index_and_select() {
        let (mut db, _tmp) = setup_users_db();
        for i in 0..20 {
            db.insert(
                "users".to_string(),
                vec![
                    Value::Integer(i),
                    Value::Text(format!("user{}", i)),
                    Value::Integer(20 + i),
                ],
            )
            .unwrap();
        }

        db.create_index("users".to_string(), "idx_age".to_string(), "age".to_string())
            .unwrap();

        let (rows, _) = db
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                Some(WhereClause::Single(Condition {
                    column: "age".to_string(),
                    operator: Operator::Eq,
                    value: Value::Integer(25),
                })),
                None,
                None,
            )
            .unwrap();
        assert_eq!(rows.len(), 1);
    }

    #[test]
    fn test_diskdb_drop_index() {
        let (mut db, _tmp) = setup_users_db();
        db.create_index("users".to_string(), "idx_age".to_string(), "age".to_string())
            .unwrap();
        db.drop_index("idx_age".to_string()).unwrap();
        let result = db.drop_index("idx_age".to_string());
        assert!(result.is_err());
    }

    #[test]
    fn test_diskdb_create_index_duplicate() {
        let (mut db, _tmp) = setup_users_db();
        db.create_index("users".to_string(), "idx_age".to_string(), "age".to_string())
            .unwrap();
        let result =
            db.create_index("users".to_string(), "idx_age".to_string(), "age".to_string());
        assert!(result.is_err());
    }

    #[test]
    fn test_diskdb_index_maintenance_on_insert() {
        let (mut db, _tmp) = setup_users_db();
        db.create_index("users".to_string(), "idx_age".to_string(), "age".to_string())
            .unwrap();

        db.insert(
            "users".to_string(),
            vec![
                Value::Integer(1),
                Value::Text("alice".to_string()),
                Value::Integer(30),
            ],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![
                Value::Integer(2),
                Value::Text("bob".to_string()),
                Value::Integer(30),
            ],
        )
        .unwrap();

        let (rows, _) = db
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                Some(WhereClause::Single(Condition {
                    column: "age".to_string(),
                    operator: Operator::Eq,
                    value: Value::Integer(30),
                })),
                None,
                None,
            )
            .unwrap();
        assert_eq!(rows.len(), 2);
    }

    #[test]
    fn test_diskdb_index_maintenance_on_delete() {
        let (mut db, _tmp) = setup_users_db();
        db.create_index("users".to_string(), "idx_age".to_string(), "age".to_string())
            .unwrap();

        db.insert(
            "users".to_string(),
            vec![
                Value::Integer(1),
                Value::Text("alice".to_string()),
                Value::Integer(30),
            ],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![
                Value::Integer(2),
                Value::Text("bob".to_string()),
                Value::Integer(30),
            ],
        )
        .unwrap();

        db.delete(
            "users".to_string(),
            Some(WhereClause::Single(Condition {
                column: "id".to_string(),
                operator: Operator::Eq,
                value: Value::Integer(1),
            })),
        )
        .unwrap();

        let (rows, used_index) = db
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                Some(WhereClause::Single(Condition {
                    column: "age".to_string(),
                    operator: Operator::Eq,
                    value: Value::Integer(30),
                })),
                None,
                None,
            )
            .unwrap();
        assert!(used_index);
        assert_eq!(rows.len(), 1);
    }

    #[test]
    fn test_diskdb_secondary_index_persists_across_restart() {
        let temp_file = NamedTempFile::new().unwrap();
        let path = temp_file.path().to_str().unwrap().to_string();

        {
            let mut db = DiskDatabase::new(&path).unwrap();
            db.create_table(
                "users".to_string(),
                vec![
                    ColumnDef {
                        name: "id".to_string(),
                        data_type: DataType::Int,
                    },
                    ColumnDef {
                        name: "name".to_string(),
                        data_type: DataType::Text,
                    },
                    ColumnDef {
                        name: "age".to_string(),
                        data_type: DataType::Int,
                    },
                ],
            )
            .unwrap();
            db.insert(
                "users".to_string(),
                vec![
                    Value::Integer(1),
                    Value::Text("alice".to_string()),
                    Value::Integer(30),
                ],
            )
            .unwrap();
            db.insert(
                "users".to_string(),
                vec![
                    Value::Integer(2),
                    Value::Text("bob".to_string()),
                    Value::Integer(25),
                ],
            )
            .unwrap();
            db.create_index("users".to_string(), "idx_age".to_string(), "age".to_string())
                .unwrap();
            db.create_index(
                "users".to_string(),
                "idx_name".to_string(),
                "name".to_string(),
            )
            .unwrap();
            db.flush().unwrap();
        }

        // Reopen and verify indexes exist and serve queries, then mutate and reopen again.
        {
            let mut db = DiskDatabase::open(&path).unwrap();
            assert_eq!(db.list_indexes().len(), 2);
            assert_eq!(
                db.get_index_for_column("users", "age"),
                Some(("idx_age", "age"))
            );
            assert_eq!(
                db.get_index_for_column("users", "name"),
                Some(("idx_name", "name"))
            );

            let (rows, used_index) = db
                .select(
                    "users".to_string(),
                    vec!["*".to_string()],
                    Some(WhereClause::Single(Condition {
                        column: "age".to_string(),
                        operator: Operator::Eq,
                        value: Value::Integer(30),
                    })),
                    None,
                    None,
                )
                .unwrap();
            assert!(used_index);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][1], Value::Text("alice".to_string()));

            // Insert, update, delete after reopen while indexes are loaded
            db.insert(
                "users".to_string(),
                vec![
                    Value::Integer(3),
                    Value::Text("carol".to_string()),
                    Value::Integer(30),
                ],
            )
            .unwrap();
            db.update(
                "users".to_string(),
                "age".to_string(),
                Value::Integer(31),
                Some(WhereClause::Single(Condition {
                    column: "name".to_string(),
                    operator: Operator::Eq,
                    value: Value::Text("alice".to_string()),
                })),
            )
            .unwrap();
            db.delete(
                "users".to_string(),
                Some(WhereClause::Single(Condition {
                    column: "name".to_string(),
                    operator: Operator::Eq,
                    value: Value::Text("bob".to_string()),
                })),
            )
            .unwrap();
            db.flush().unwrap();
        }

        // Reopen a third time and verify index consistency after insert/update/delete
        {
            let mut db = DiskDatabase::open(&path).unwrap();
            let (rows_30, used_idx) = db
                .select(
                    "users".to_string(),
                    vec!["name".to_string()],
                    Some(WhereClause::Single(Condition {
                        column: "age".to_string(),
                        operator: Operator::Eq,
                        value: Value::Integer(30),
                    })),
                    None,
                    None,
                )
                .unwrap();
            assert!(used_idx);
            assert_eq!(rows_30, vec![vec![Value::Text("carol".to_string())]]);

            let (rows_31, used_idx) = db
                .select(
                    "users".to_string(),
                    vec!["name".to_string()],
                    Some(WhereClause::Single(Condition {
                        column: "age".to_string(),
                        operator: Operator::Eq,
                        value: Value::Integer(31),
                    })),
                    None,
                    None,
                )
                .unwrap();
            assert!(used_idx);
            assert_eq!(rows_31, vec![vec![Value::Text("alice".to_string())]]);

            let (rows_bob, used_idx) = db
                .select(
                    "users".to_string(),
                    vec!["*".to_string()],
                    Some(WhereClause::Single(Condition {
                        column: "name".to_string(),
                        operator: Operator::Eq,
                        value: Value::Text("bob".to_string()),
                    })),
                    None,
                    None,
                )
                .unwrap();
            assert!(used_idx);
            assert!(rows_bob.is_empty());

            // Drop one index and verify it stays dropped across restart
            db.drop_index("idx_age".to_string()).unwrap();
            db.flush().unwrap();
        }

        {
            let db = DiskDatabase::open(&path).unwrap();
            assert_eq!(db.list_indexes().len(), 1);
            assert!(db.get_index_for_column("users", "age").is_none());
            let (rows, used_idx) = db
                .select(
                    "users".to_string(),
                    vec!["*".to_string()],
                    Some(WhereClause::Single(Condition {
                        column: "age".to_string(),
                        operator: Operator::Gt,
                        value: Value::Integer(20),
                    })),
                    None,
                    None,
                )
                .unwrap();
            assert!(!used_idx);
            assert_eq!(rows.len(), 2);
        }
    }

    #[test]
    fn test_diskdb_secondary_index_isolated_across_tables_and_drop_table() {
        let temp_file = NamedTempFile::new().unwrap();
        let path = temp_file.path().to_str().unwrap().to_string();

        {
            let mut db = DiskDatabase::new(&path).unwrap();
            let cols = vec![
                ColumnDef {
                    name: "id".to_string(),
                    data_type: DataType::Int,
                },
                ColumnDef {
                    name: "age".to_string(),
                    data_type: DataType::Int,
                },
            ];
            db.create_table("t1".to_string(), cols.clone()).unwrap();
            db.create_table("t2".to_string(), cols).unwrap();

            db.create_index("t1".to_string(), "idx_t1_age".to_string(), "age".to_string())
                .unwrap();

            db.insert("t1".to_string(), vec![Value::Integer(1), Value::Integer(40)])
                .unwrap();
            // Same column name in t2 must not pollute t1's secondary index
            db.insert("t2".to_string(), vec![Value::Integer(1), Value::Integer(40)])
                .unwrap();
            db.update(
                "t2".to_string(),
                "age".to_string(),
                Value::Integer(99),
                None,
            )
            .unwrap();
            db.delete("t2".to_string(), None).unwrap();

            let (rows, used_idx) = db
                .select(
                    "t1".to_string(),
                    vec!["*".to_string()],
                    Some(WhereClause::Single(Condition {
                        column: "age".to_string(),
                        operator: Operator::Eq,
                        value: Value::Integer(40),
                    })),
                    None,
                    None,
                )
                .unwrap();
            assert!(used_idx);
            assert_eq!(rows.len(), 1);

            db.drop_table("t1".to_string()).unwrap();
            assert!(db.list_indexes().is_empty());
            db.flush().unwrap();
        }

        let db = DiskDatabase::open(&path).unwrap();
        assert!(db.list_indexes().is_empty());
        assert_eq!(db.table_names(), vec!["t2".to_string()]);
    }

    #[test]
    fn test_diskdb_index_range_scan_int_and_float() {
        let temp_file = NamedTempFile::new().unwrap();
        let path = temp_file.path().to_str().unwrap();
        let mut db = DiskDatabase::new(path).unwrap();

        db.create_table(
            "metrics".to_string(),
            vec![
                ColumnDef {
                    name: "id".to_string(),
                    data_type: DataType::Int,
                },
                ColumnDef {
                    name: "score".to_string(),
                    data_type: DataType::Float,
                },
            ],
        )
        .unwrap();
        db.create_index(
            "metrics".to_string(),
            "idx_score".to_string(),
            "score".to_string(),
        )
        .unwrap();

        db.insert(
            "metrics".to_string(),
            vec![Value::Integer(1), Value::Float(-2.5)],
        )
        .unwrap();
        db.insert(
            "metrics".to_string(),
            vec![Value::Integer(2), Value::Float(-0.0)],
        )
        .unwrap();
        db.insert(
            "metrics".to_string(),
            vec![Value::Integer(3), Value::Integer(5)],
        )
        .unwrap();

        let (gt_rows, used_gt) = db
            .select(
                "metrics".to_string(),
                vec!["id".to_string()],
                Some(WhereClause::Single(Condition {
                    column: "score".to_string(),
                    operator: Operator::Gt,
                    value: Value::Float(0.0),
                })),
                None,
                None,
            )
            .unwrap();
        assert!(used_gt);
        assert_eq!(gt_rows, vec![vec![Value::Integer(3)]]);

        let (eq_zero, used_eq) = db
            .select(
                "metrics".to_string(),
                vec!["id".to_string()],
                Some(WhereClause::Single(Condition {
                    column: "score".to_string(),
                    operator: Operator::Eq,
                    value: Value::Float(0.0),
                })),
                None,
                None,
            )
            .unwrap();
        assert!(used_eq);
        assert_eq!(eq_zero, vec![vec![Value::Integer(2)]]);

        let (eq_five, used_five) = db
            .select(
                "metrics".to_string(),
                vec!["id".to_string()],
                Some(WhereClause::Single(Condition {
                    column: "score".to_string(),
                    operator: Operator::Eq,
                    value: Value::Float(5.0),
                })),
                None,
                None,
            )
            .unwrap();
        assert!(used_five);
        assert_eq!(eq_five, vec![vec![Value::Integer(3)]]);
    }

    #[test]
    fn test_diskdb_dump_sql_roundtrip() {
        let dir = tempfile::TempDir::new().unwrap();
        let path1 = dir.path().join("src.db");
        let path2 = dir.path().join("dst.db");

        let dump = {
            let mut db = DiskDatabase::new(path1.to_str().unwrap()).unwrap();
            db.create_table(
                "users".to_string(),
                vec![
                    ColumnDef {
                        name: "id".to_string(),
                        data_type: DataType::Int,
                    },
                    ColumnDef {
                        name: "name".to_string(),
                        data_type: DataType::Text,
                    },
                    ColumnDef {
                        name: "score".to_string(),
                        data_type: DataType::Float,
                    },
                    ColumnDef {
                        name: "active".to_string(),
                        data_type: DataType::Boolean,
                    },
                ],
            )
            .unwrap();
            db.insert(
                "users".to_string(),
                vec![
                    Value::Integer(1),
                    Value::Text("O'Brien".to_string()),
                    Value::Float(95.0),
                    Value::Boolean(true),
                ],
            )
            .unwrap();
            db.create_index("users".to_string(), "idx_name".to_string(), "name".to_string())
                .unwrap();
            db.dump_sql(None).unwrap()
        };

        assert!(dump.contains("CREATE TABLE users"));
        assert!(dump.contains("O''Brien"));
        assert!(dump.contains("95.0"));
        assert!(dump.contains("CREATE INDEX idx_name ON users (name);"));

        let mut db2 = DiskDatabase::new(path2.to_str().unwrap()).unwrap();
        for line in dump.lines() {
            let tokens = crate::lexer::tokenize(line);
            match crate::parser::parse(tokens).unwrap() {
                crate::parser::Statement::CreateTable { table, columns } => {
                    db2.create_table(table, columns).unwrap();
                }
                crate::parser::Statement::Insert { table, values } => {
                    db2.insert(table, values).unwrap();
                }
                crate::parser::Statement::CreateIndex {
                    index_name,
                    table,
                    column,
                } => {
                    db2.create_index(table, index_name, column).unwrap();
                }
                other => panic!("Unexpected statement in dump: {:?}", other),
            }
        }
        db2.flush().unwrap();

        let (rows, used_idx) = db2
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                Some(WhereClause::Single(Condition {
                    column: "name".to_string(),
                    operator: Operator::Eq,
                    value: Value::Text("O'Brien".to_string()),
                })),
                None,
                None,
            )
            .unwrap();
        assert!(used_idx);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][1], Value::Text("O'Brien".to_string()));
    }
}
