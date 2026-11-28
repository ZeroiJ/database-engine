use crate::parser::{Operator, Statement, WhereClause};
use crate::storage::DiskDatabase as Database;

#[derive(Debug, Clone)]
pub enum ScanType {
    FullScan,
    IndexScan { index_name: String, column: String },
    IndexRangeScan { index_name: String, column: String },
}

#[derive(Debug, Clone)]
pub struct QueryPlan {
    pub scan_type: ScanType,
    pub table: String,
    pub estimated_rows: usize,
    pub total_rows: usize,
    pub condition: Option<String>,
    pub order_by: Option<String>,
    pub limit: Option<usize>,
}

pub fn plan(db: &Database, stmt: &Statement) -> Option<QueryPlan> {
    let (table, condition, order_by, limit) = match stmt {
        Statement::Select {
            table,
            columns: _,
            condition,
            order_by,
            limit,
        } => (table.clone(), condition.clone(), order_by.clone(), *limit),
        _ => return None,
    };

    let total_rows = db.get_table_row_count(&table);

    let (scan_type, estimated_rows, condition_str) = match &condition {
        Some(WhereClause::Single(cond)) => {
            let op_str = match cond.operator {
                Operator::Eq => "=",
                Operator::Gt => ">",
                Operator::Lt => "<",
            };
            let cond_str = format!("{} {} {}", cond.column, op_str, value_str(&cond.value));

            // Check for a usable matching index (must match DiskDatabase::select eligibility)
            if let Some((idx_name, _)) = db.get_usable_index_for_condition(&table, cond) {
                // Estimate: range scans return ~50% of rows (pessimistic), equality returns ~1 row
                let est = match cond.operator {
                    Operator::Gt | Operator::Lt => total_rows / 2,
                    _ => 1.min(total_rows),
                };
                let scan = match cond.operator {
                    Operator::Gt | Operator::Lt => ScanType::IndexRangeScan {
                        index_name: idx_name.to_string(),
                        column: cond.column.clone(),
                    },
                    _ => ScanType::IndexScan {
                        index_name: idx_name.to_string(),
                        column: cond.column.clone(),
                    },
                };
                (scan, est, Some(cond_str))
            } else {
                (ScanType::FullScan, total_rows, Some(cond_str))
            }
        }
        Some(WhereClause::And(left, right)) => {
            let left_str = where_clause_to_string(left);
            let right_str = where_clause_to_string(right);
            let cond_str = format!("({} AND {})", left_str, right_str);
            (ScanType::FullScan, total_rows, Some(cond_str))
        }
        Some(WhereClause::Or(left, right)) => {
            let left_str = where_clause_to_string(left);
            let right_str = where_clause_to_string(right);
            let cond_str = format!("({} OR {})", left_str, right_str);
            (ScanType::FullScan, total_rows, Some(cond_str))
        }
        None => (ScanType::FullScan, total_rows, None),
    };

    Some(QueryPlan {
        scan_type,
        table,
        estimated_rows,
        total_rows,
        condition: condition_str,
        order_by: order_by
            .map(|(col, asc)| format!("{} {}", col, if asc { "ASC" } else { "DESC" })),
        limit,
    })
}

fn condition_to_string(cond: &crate::parser::Condition) -> String {
    let op_str = match cond.operator {
        Operator::Eq => "=",
        Operator::Gt => ">",
        Operator::Lt => "<",
    };
    format!("{} {} {}", cond.column, op_str, value_str(&cond.value))
}

fn where_clause_to_string(wc: &crate::parser::WhereClause) -> String {
    match wc {
        crate::parser::WhereClause::Single(cond) => condition_to_string(cond),
        crate::parser::WhereClause::And(left, right) => {
            format!(
                "({} AND {})",
                where_clause_to_string(left),
                where_clause_to_string(right)
            )
        }
        crate::parser::WhereClause::Or(left, right) => {
            format!(
                "({} OR {})",
                where_clause_to_string(left),
                where_clause_to_string(right)
            )
        }
    }
}


fn value_str(v: &crate::parser::Value) -> String {
    match v {
        crate::parser::Value::Integer(n) => n.to_string(),
        crate::parser::Value::Float(f) => format!("{:.4}", f)
            .trim_end_matches('0')
            .trim_end_matches('.')
            .to_string(),
        crate::parser::Value::Boolean(b) => b.to_string(),
        crate::parser::Value::Text(s) => format!("'{}'", s),
    }
}

pub fn format_plan(plan: &QueryPlan) -> String {
    let operation = match &plan.scan_type {
        ScanType::FullScan => "FULL_SCAN".to_string(),
        ScanType::IndexScan {
            index_name,
            column: _,
        } => {
            format!("INDEX_SCAN ({})", index_name)
        }
        ScanType::IndexRangeScan {
            index_name,
            column: _,
        } => {
            format!("INDEX_RANGE_SCAN ({})", index_name)
        }
    };

    let mut lines = vec![
        format!("Operation  : {}", operation),
        format!("Table      : {}", plan.table),
    ];
    if let Some(condition) = &plan.condition {
        lines.push(format!("Condition  : {}", condition));
    }
    if let Some(order_by) = &plan.order_by {
        lines.push(format!("Order By   : {}", order_by));
    }
    if let Some(limit) = &plan.limit {
        lines.push(format!("Limit      : {}", limit));
    }
    lines.push(format!(
        "Est. rows  : ~{} of {}",
        plan.estimated_rows, plan.total_rows
    ));

    let width = lines.iter().map(|l| l.len()).max().unwrap_or(20).max(36);
    let border = "─".repeat(width + 4);

    let mut output = String::new();
    output.push_str(&format!("┌{}┐\n", border));
    output.push_str(&format!("│  {:<width$}  │\n", "Query Plan", width = width));
    output.push_str(&format!("├{}┤\n", border));
    for line in &lines {
        output.push_str(&format!("│  {:<width$}  │\n", line, width = width));
    }
    output.push_str(&format!("└{}┘\n", border));

    output
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::{ColumnDef, Condition, DataType, Value};
    use tempfile::NamedTempFile;

    #[test]
    fn test_plan_full_scan() {
        let temp_file = NamedTempFile::new().unwrap();
        let db = Database::new(temp_file.path().to_str().unwrap()).unwrap();
        let stmt = Statement::Select {
            table: "users".to_string(),
            columns: vec!["*".to_string()],
            condition: None,
            order_by: None,
            limit: None,
        };
        let result = plan(&db, &stmt);
        assert!(result.is_some());
    }

    #[test]
    fn test_plan_non_select() {
        let temp_file = NamedTempFile::new().unwrap();
        let db = Database::new(temp_file.path().to_str().unwrap()).unwrap();
        let stmt = Statement::Insert {
            table: "users".to_string(),
            values: vec![],
        };
        let result = plan(&db, &stmt);
        assert!(result.is_none());
    }

    #[test]
    fn test_explain_matches_executor_scan_strategy() {
        let temp_file = NamedTempFile::new().unwrap();
        let path = temp_file.path().to_str().unwrap();
        let mut db = Database::new(path).unwrap();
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
            ],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(1), Value::Text("alice".to_string())],
        )
        .unwrap();
        db.insert(
            "users".to_string(),
            vec![Value::Integer(2), Value::Text("bob".to_string())],
        )
        .unwrap();
        db.create_index("users".to_string(), "idx_id".to_string(), "id".to_string())
            .unwrap();
        db.create_index(
            "users".to_string(),
            "idx_name".to_string(),
            "name".to_string(),
        )
        .unwrap();

        // 1. Int equality -> IndexScan + executor uses index
        let eq_cond = WhereClause::Single(Condition {
            column: "id".to_string(),
            operator: Operator::Eq,
            value: Value::Integer(1),
        });
        let stmt_eq = Statement::Select {
            table: "users".to_string(),
            columns: vec!["*".to_string()],
            condition: Some(eq_cond.clone()),
            order_by: None,
            limit: None,
        };
        let qp_eq = plan(&db, &stmt_eq).unwrap();
        assert!(matches!(qp_eq.scan_type, ScanType::IndexScan { .. }));
        let (rows, used_index) = db
            .select("users".to_string(), vec!["*".to_string()], Some(eq_cond), None, None)
            .unwrap();
        assert!(used_index);
        assert_eq!(rows.len(), 1);

        // 2. Int range -> IndexRangeScan + executor uses index
        let range_cond = WhereClause::Single(Condition {
            column: "id".to_string(),
            operator: Operator::Gt,
            value: Value::Integer(1),
        });
        let stmt_range = Statement::Select {
            table: "users".to_string(),
            columns: vec!["*".to_string()],
            condition: Some(range_cond.clone()),
            order_by: None,
            limit: None,
        };
        let qp_range = plan(&db, &stmt_range).unwrap();
        assert!(matches!(
            qp_range.scan_type,
            ScanType::IndexRangeScan { .. }
        ));
        let (rows, used_index) = db
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                Some(range_cond),
                None,
                None,
            )
            .unwrap();
        assert!(used_index);
        assert_eq!(rows.len(), 1);

        // 3. Text equality -> IndexScan + executor uses index
        let text_eq_cond = WhereClause::Single(Condition {
            column: "name".to_string(),
            operator: Operator::Eq,
            value: Value::Text("alice".to_string()),
        });
        let stmt_text_eq = Statement::Select {
            table: "users".to_string(),
            columns: vec!["*".to_string()],
            condition: Some(text_eq_cond.clone()),
            order_by: None,
            limit: None,
        };
        let qp_text_eq = plan(&db, &stmt_text_eq).unwrap();
        assert!(matches!(qp_text_eq.scan_type, ScanType::IndexScan { .. }));
        let (rows, used_index) = db
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                Some(text_eq_cond),
                None,
                None,
            )
            .unwrap();
        assert!(used_index);
        assert_eq!(rows.len(), 1);

        // 4. Text range -> FullScan (hash index cannot serve range) + executor uses full scan
        let text_range_cond = WhereClause::Single(Condition {
            column: "name".to_string(),
            operator: Operator::Gt,
            value: Value::Text("a".to_string()),
        });
        let stmt_text_range = Statement::Select {
            table: "users".to_string(),
            columns: vec!["*".to_string()],
            condition: Some(text_range_cond.clone()),
            order_by: None,
            limit: None,
        };
        let qp_text_range = plan(&db, &stmt_text_range).unwrap();
        assert!(matches!(qp_text_range.scan_type, ScanType::FullScan));
        let (rows, used_index) = db
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                Some(text_range_cond),
                None,
                None,
            )
            .unwrap();
        assert!(!used_index);
        assert_eq!(rows.len(), 2);

        // 5. Compound AND -> FullScan + executor uses full scan
        let and_cond = WhereClause::And(
            Box::new(WhereClause::Single(Condition {
                column: "id".to_string(),
                operator: Operator::Eq,
                value: Value::Integer(1),
            })),
            Box::new(WhereClause::Single(Condition {
                column: "name".to_string(),
                operator: Operator::Eq,
                value: Value::Text("alice".to_string()),
            })),
        );
        let stmt_and = Statement::Select {
            table: "users".to_string(),
            columns: vec!["*".to_string()],
            condition: Some(and_cond.clone()),
            order_by: None,
            limit: None,
        };
        let qp_and = plan(&db, &stmt_and).unwrap();
        assert!(matches!(qp_and.scan_type, ScanType::FullScan));
        let (rows, used_index) = db
            .select(
                "users".to_string(),
                vec!["*".to_string()],
                Some(and_cond),
                None,
                None,
            )
            .unwrap();
        assert!(!used_index);
        assert_eq!(rows.len(), 1);
    }
}
