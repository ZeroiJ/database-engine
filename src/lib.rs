pub mod btree;
pub mod buffer;
pub mod catalog;
pub mod disk;
pub mod disk_btree;
pub mod lexer;
pub mod parser;
pub mod planner;
pub mod server;
pub mod storage;
pub mod table_heap;
pub mod table_page;
pub mod wal;
pub mod ycsb_core;

pub use buffer::BufferPoolManager;
pub use disk::{Page, PageId, RecordId, PAGE_SIZE};
pub use disk_btree::DiskBTree;
pub use parser::{ColumnDef, Condition, DataType, Operator, Statement, Value, WhereClause};
pub use storage::{Database, DiskDatabase};
pub use wal::WalEntry;

pub fn wal_path(db_path: &str) -> String {
    if db_path.ends_with(".db") {
        format!("{}.wal", &db_path[..db_path.len() - 3])
    } else if db_path.ends_with(".json") {
        format!("{}.wal", &db_path[..db_path.len() - 5])
    } else {
        format!("{}.wal", db_path)
    }
}

pub fn replay_wal(db: &mut DiskDatabase, wal_path: &str) -> Result<usize, String> {
    let all_entries = wal::read(wal_path)?;

    // Entries up to and including the last Checkpoint were already flushed to the .db file.
    let start_idx = all_entries
        .iter()
        .rposition(|e| matches!(e, WalEntry::Checkpoint))
        .map(|pos| pos + 1)
        .unwrap_or(0);

    let mut count = 0;
    for entry in &all_entries[start_idx..] {
        match entry {
            WalEntry::Checkpoint => {}
            WalEntry::CreateTable { table, columns } => {
                if db.get_columns(table).is_some() {
                    continue;
                }
                match db.create_table(table.clone(), columns.clone()) {
                    Ok(()) => count += 1,
                    Err(e) => eprintln!("WAL replay warning (CREATE TABLE '{}'): {}", table, e),
                }
            }
            WalEntry::Insert { table, values } => {
                match db.insert(table.clone(), values.clone()) {
                    Ok(_) => count += 1,
                    Err(e) => eprintln!("WAL replay warning (INSERT into '{}'): {}", table, e),
                }
            }
            WalEntry::Delete { table, condition } => {
                match db.delete(table.clone(), condition.clone()) {
                    Ok(_) => count += 1,
                    Err(e) => eprintln!("WAL replay warning (DELETE from '{}'): {}", table, e),
                }
            }
            WalEntry::Update {
                table,
                column,
                value,
                condition,
            } => {
                match db.update(
                    table.clone(),
                    column.clone(),
                    value.clone(),
                    condition.clone(),
                ) {
                    Ok(_) => count += 1,
                    Err(e) => eprintln!("WAL replay warning (UPDATE '{}'): {}", table, e),
                }
            }
            WalEntry::CreateIndex {
                index_name,
                table,
                column,
            } => {
                if db.list_indexes().iter().any(|i| i.name == *index_name) {
                    continue;
                }
                match db.create_index(table.clone(), index_name.clone(), column.clone()) {
                    Ok(()) => count += 1,
                    Err(e) => eprintln!(
                        "WAL replay warning (CREATE INDEX '{}' on '{}'): {}",
                        index_name, table, e
                    ),
                }
            }
            WalEntry::DropIndex { index_name } => {
                if !db.list_indexes().iter().any(|i| i.name == *index_name) {
                    continue;
                }
                match db.drop_index(index_name.clone()) {
                    Ok(()) => count += 1,
                    Err(e) => eprintln!("WAL replay warning (DROP INDEX '{}'): {}", index_name, e),
                }
            }
        }
    }

    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn sample_columns() -> Vec<ColumnDef> {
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
        ]
    }

    #[test]
    fn test_wal_replay_preexisting_table_insert_update_delete() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("test.db");
        let db_str = db_path.to_str().unwrap();
        let wal = wal_path(db_str);

        // Session 1: create table, insert initial row, flush, and clear WAL (checkpointed)
        {
            let mut db = DiskDatabase::new(db_str).unwrap();
            db.create_table("users".to_string(), sample_columns())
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
            db.flush().unwrap();
        }

        // Session 2: modify in-memory without flush(), log to WAL without Checkpoint (simulate crash)
        {
            let mut db = DiskDatabase::open(db_str).unwrap();
            let ops = vec![
                WalEntry::Insert {
                    table: "users".to_string(),
                    values: vec![
                        Value::Integer(3),
                        Value::Text("carol".to_string()),
                        Value::Integer(28),
                    ],
                },
                WalEntry::Update {
                    table: "users".to_string(),
                    column: "age".to_string(),
                    value: Value::Integer(31),
                    condition: Some(WhereClause::Single(Condition {
                        column: "name".to_string(),
                        operator: Operator::Eq,
                        value: Value::Text("alice".to_string()),
                    })),
                },
                WalEntry::Delete {
                    table: "users".to_string(),
                    condition: Some(WhereClause::Single(Condition {
                        column: "id".to_string(),
                        operator: Operator::Eq,
                        value: Value::Integer(2),
                    })),
                },
            ];

            for entry in &ops {
                wal::append(&wal, entry).unwrap();
            }

            // Also mutate in-memory DB without calling db.flush() to simulate crash before flush
            db.insert(
                "users".to_string(),
                vec![
                    Value::Integer(3),
                    Value::Text("carol".to_string()),
                    Value::Integer(28),
                ],
            )
            .unwrap();
            drop(db);
        }

        // Session 3: reopen and replay WAL
        {
            let mut db = DiskDatabase::open(db_str).unwrap();
            let replayed = replay_wal(&mut db, &wal).unwrap();
            assert_eq!(replayed, 3);
            db.flush().unwrap();
            wal::clear(&wal).unwrap();
        }

        // Session 4: verify recovered state persisted cleanly
        {
            let db = DiskDatabase::open(db_str).unwrap();
            let (rows, _) = db
                .select(
                    "users".to_string(),
                    vec!["*".to_string()],
                    None,
                    Some(("id".to_string(), true)),
                    None,
                )
                .unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0][0], Value::Integer(1));
            assert_eq!(rows[0][2], Value::Integer(31)); // alice updated
            assert_eq!(rows[1][0], Value::Integer(3)); // carol inserted; bob (2) deleted
        }
    }

    #[test]
    fn test_wal_replay_respects_checkpoint_and_avoids_duplicate_replay() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("ckpt.db");
        let db_str = db_path.to_str().unwrap();
        let wal = wal_path(db_str);

        // Session 1: Create table + insert row 1 -> flush + Checkpoint
        {
            let mut db = DiskDatabase::new(db_str).unwrap();
            let create = WalEntry::CreateTable {
                table: "users".to_string(),
                columns: sample_columns(),
            };
            wal::append(&wal, &create).unwrap();
            db.create_table("users".to_string(), sample_columns())
                .unwrap();

            let ins1 = WalEntry::Insert {
                table: "users".to_string(),
                values: vec![
                    Value::Integer(1),
                    Value::Text("alice".to_string()),
                    Value::Integer(30),
                ],
            };
            wal::append(&wal, &ins1).unwrap();
            db.insert(
                "users".to_string(),
                vec![
                    Value::Integer(1),
                    Value::Text("alice".to_string()),
                    Value::Integer(30),
                ],
            )
            .unwrap();

            db.flush().unwrap();
            wal::append(&wal, &WalEntry::Checkpoint).unwrap();
        }

        // Simulate uncheckpointed insert after Checkpoint (crash before flush)
        wal::append(
            &wal,
            &WalEntry::Insert {
                table: "users".to_string(),
                values: vec![
                    Value::Integer(2),
                    Value::Text("bob".to_string()),
                    Value::Integer(25),
                ],
            },
        )
        .unwrap();

        // Reopen and replay WAL: only row 2 should replay (row 1 must NOT be duplicated)
        let mut db = DiskDatabase::open(db_str).unwrap();
        let replayed = replay_wal(&mut db, &wal).unwrap();
        assert_eq!(replayed, 1);
        db.flush().unwrap();
        wal::clear(&wal).unwrap();

        let (rows, _) = db
            .select("users".to_string(), vec!["*".to_string()], None, None, None)
            .unwrap();
        assert_eq!(rows.len(), 2);

        // If WAL only has Checkpoint, replay returns 0
        wal::append(&wal, &WalEntry::Checkpoint).unwrap();
        assert_eq!(replay_wal(&mut db, &wal).unwrap(), 0);
    }

    #[test]
    fn test_wal_replay_uncheckpointed_create_table_and_index() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("fresh.db");
        let db_str = db_path.to_str().unwrap();
        let wal = wal_path(db_str);

        // Create empty db, write CreateTable + Insert + CreateIndex to WAL without flushing DB
        {
            let _db = DiskDatabase::new(db_str).unwrap();
            wal::append(
                &wal,
                &WalEntry::CreateTable {
                    table: "users".to_string(),
                    columns: sample_columns(),
                },
            )
            .unwrap();
            wal::append(
                &wal,
                &WalEntry::Insert {
                    table: "users".to_string(),
                    values: vec![
                        Value::Integer(1),
                        Value::Text("alice".to_string()),
                        Value::Integer(30),
                    ],
                },
            )
            .unwrap();
            wal::append(
                &wal,
                &WalEntry::CreateIndex {
                    index_name: "idx_age".to_string(),
                    table: "users".to_string(),
                    column: "age".to_string(),
                },
            )
            .unwrap();
        }

        let mut db = DiskDatabase::open(db_str).unwrap();
        let replayed = replay_wal(&mut db, &wal).unwrap();
        assert_eq!(replayed, 3);
        db.flush().unwrap();

        let (rows, used_idx) = db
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
        assert!(used_idx);
        assert_eq!(rows.len(), 1);
    }
}
