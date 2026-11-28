use crate::lexer::Token;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    Select {
        table: String,
        columns: Vec<String>,
        condition: Option<WhereClause>,
        order_by: Option<(String, bool)>,
        limit: Option<usize>,
    },
    Insert {
        table: String,
        values: Vec<Value>,
    },
    CreateTable {
        table: String,
        columns: Vec<ColumnDef>,
    },
    Delete {
        table: String,
        condition: Option<WhereClause>,
    },
    Update {
        table: String,
        column: String,
        value: Value,
        condition: Option<WhereClause>,
    },
    CreateIndex {
        index_name: String,
        table: String,
        column: String,
    },
    DropIndex {
        index_name: String,
    },
    Explain {
        inner: Box<Statement>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Condition {
    pub column: String,
    pub operator: Operator,
    pub value: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Operator {
    Eq,
    Gt,
    Lt,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Value {
    Integer(i64),
    Float(f64),
    Boolean(bool),
    Text(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnDef {
    pub name: String,
    pub data_type: DataType,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum DataType {
    Int,
    Float,
    Boolean,
    Text,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum WhereClause {
    Single(Condition),
    And(Box<WhereClause>, Box<WhereClause>),
    Or(Box<WhereClause>, Box<WhereClause>),
}

fn describe_token(tok: &Token) -> String {
    match tok {
        Token::Select => "SELECT".to_string(),
        Token::Insert => "INSERT".to_string(),
        Token::Into => "INTO".to_string(),
        Token::Create => "CREATE".to_string(),
        Token::Table => "TABLE".to_string(),
        Token::Delete => "DELETE".to_string(),
        Token::Update => "UPDATE".to_string(),
        Token::Set => "SET".to_string(),
        Token::From => "FROM".to_string(),
        Token::Where => "WHERE".to_string(),
        Token::And => "AND".to_string(),
        Token::Or => "OR".to_string(),
        Token::Values => "VALUES".to_string(),
        Token::Index => "INDEX".to_string(),
        Token::Drop => "DROP".to_string(),
        Token::On => "ON".to_string(),
        Token::Explain => "EXPLAIN".to_string(),
        Token::Order => "ORDER".to_string(),
        Token::By => "BY".to_string(),
        Token::Limit => "LIMIT".to_string(),
        Token::Asc => "ASC".to_string(),
        Token::Desc => "DESC".to_string(),
        Token::Star => "'*'".to_string(),
        Token::Comma => "','".to_string(),
        Token::LParen => "'('".to_string(),
        Token::RParen => "')'".to_string(),
        Token::Equals => "'='".to_string(),
        Token::GreaterThan => "'>'".to_string(),
        Token::LessThan => "'<'".to_string(),
        Token::Ident(s) => format!("identifier '{}'", s),
        Token::Number(n) => format!("integer {}", n),
        Token::Float(f) => format!("float {}", f),
        Token::Boolean(b) => format!("boolean {}", b),
        Token::String(s) => format!("string '{}'", s),
        Token::UnsupportedOp(op) => format!("unsupported operator '{}'", op),
        Token::Unknown(s) => {
            if s == "\"" {
                "double quote '\"' (use single quotes '...' for TEXT values)".to_string()
            } else {
                s.clone()
            }
        }
        Token::Eof => "end of input".to_string(),
    }
}

pub fn parse(tokens: Vec<Token>) -> Result<Statement, String> {
    let mut tokens = tokens.into_iter().peekable();

    match tokens.next() {
        Some(Token::Explain) => {
            let inner_tokens: Vec<Token> = tokens.collect();
            let inner = parse(inner_tokens)?;
            Ok(Statement::Explain {
                inner: Box::new(inner),
            })
        }
        Some(Token::Select) => parse_select(&mut tokens),
        Some(Token::Insert) => parse_insert(&mut tokens),
        Some(Token::Create) => {
            let next = tokens.peek();
            match next {
                Some(&Token::Table) => parse_create_table(&mut tokens),
                Some(&Token::Index) => parse_create_index(&mut tokens),
                Some(tok) => Err(format!(
                    "Expected TABLE or INDEX after CREATE, got {}",
                    describe_token(tok)
                )),
                None => Err("Expected TABLE or INDEX after CREATE".to_string()),
            }
        }
        Some(Token::Delete) => parse_delete(&mut tokens),
        Some(Token::Update) => parse_update(&mut tokens),
        Some(Token::Drop) => parse_drop_index(&mut tokens),
        Some(Token::Eof) | None => Err("Empty input".to_string()),
        Some(tok) => Err(format!(
            "Unrecognized SQL statement starting with {}. Supported: SELECT, INSERT, UPDATE, DELETE, CREATE TABLE, CREATE INDEX, DROP INDEX, EXPLAIN",
            describe_token(&tok)
        )),
    }
}

fn parse_select(
    tokens: &mut std::iter::Peekable<std::vec::IntoIter<Token>>,
) -> Result<Statement, String> {
    let columns = match tokens.next() {
        Some(Token::Star) => vec!["*".to_string()],
        Some(Token::Ident(name)) => {
            let mut cols = vec![name];
            while let Some(&Token::Comma) = tokens.peek() {
                tokens.next();
                match tokens.next() {
                    Some(Token::Ident(n)) => cols.push(n),
                    Some(tok) => return Err(format!("Expected column name after comma, got: {:?}", tok)),
                    None => return Err("Unexpected end of input after comma".to_string()),
                }
            }
            cols
        }
        Some(tok) => return Err(format!("Expected column or *, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    };

    match tokens.next() {
        Some(Token::From) => {}
        Some(tok) => return Err(format!("Expected FROM, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    }

    let table = match tokens.next() {
        Some(Token::Ident(name)) => name,
        Some(tok) => return Err(format!("Expected table name, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    };

    let condition = if let Some(&Token::Where) = tokens.peek() {
        tokens.next();
        Some(parse_where_clause(tokens)?)
    } else {
        None
    };

    let order_by = if let Some(&Token::Order) = tokens.peek() {
        tokens.next();
        match tokens.next() {
            Some(Token::By) => {}
            Some(tok) => return Err(format!("Expected BY after ORDER, got: {:?}", tok)),
            None => return Err("Unexpected end of input".to_string()),
        }
        let column = match tokens.next() {
            Some(Token::Ident(name)) => name,
            Some(tok) => return Err(format!("Expected column name, got: {:?}", tok)),
            None => return Err("Unexpected end of input".to_string()),
        };
        let ascending = match tokens.peek() {
            Some(&Token::Asc) => {
                tokens.next();
                true
            }
            Some(&Token::Desc) => {
                tokens.next();
                false
            }
            _ => true,
        };
        Some((column, ascending))
    } else {
        None
    };

    let limit = if let Some(&Token::Limit) = tokens.peek() {
        tokens.next();
        let n = match tokens.next() {
            Some(Token::Number(n)) if n >= 0 => n as usize,
            Some(Token::Number(n)) => {
                return Err(format!("LIMIT must be non-negative, got {}", n))
            }
            Some(tok) => {
                return Err(format!(
                    "Expected non-negative integer after LIMIT, got {}",
                    describe_token(&tok)
                ))
            }
            None => return Err("Unexpected end of input after LIMIT".to_string()),
        };
        Some(n)
    } else {
        None
    };

    match tokens.next() {
        Some(Token::Eof) | None => {}
        Some(tok) => {
            return Err(format!(
                "Unexpected token after SELECT statement: {}",
                describe_token(&tok)
            ))
        }
    }

    Ok(Statement::Select {
        table,
        columns,
        condition,
        order_by,
        limit,
    })
}

fn parse_insert(
    tokens: &mut std::iter::Peekable<std::vec::IntoIter<Token>>,
) -> Result<Statement, String> {
    match tokens.next() {
        Some(Token::Into) => {}
        Some(tok) => return Err(format!("Expected INTO, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    }

    let table = match tokens.next() {
        Some(Token::Ident(name)) => name,
        Some(tok) => return Err(format!("Expected table name, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    };

    match tokens.next() {
        Some(Token::Values) => {}
        Some(tok) => return Err(format!("Expected VALUES, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    }

    match tokens.next() {
        Some(Token::LParen) => {}
        Some(tok) => return Err(format!("Expected (, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    }

    let mut values = Vec::new();
    loop {
        match tokens.next() {
            Some(Token::Number(n)) => values.push(Value::Integer(n)),
            Some(Token::Float(f)) => values.push(Value::Float(f)),
            Some(Token::Boolean(b)) => values.push(Value::Boolean(b)),
            Some(Token::String(s)) => values.push(Value::Text(s)),
            Some(Token::RParen) => break,
            Some(tok) => {
                return Err(format!(
                    "Expected literal value or ')' in VALUES list, got {}",
                    describe_token(&tok)
                ))
            }
            None => return Err("Unexpected end of input in VALUES list".to_string()),
        }

        match tokens.next() {
            Some(Token::Comma) => {}
            Some(Token::RParen) => break,
            Some(tok) => {
                return Err(format!(
                    "Expected ',' or ')' in VALUES list, got {}",
                    describe_token(&tok)
                ))
            }
            None => return Err("Unexpected end of input (missing closing ')')".to_string()),
        }
    }

    match tokens.next() {
        Some(Token::Eof) | None => {}
        Some(tok) => return Err(format!("Unexpected token after statement: {:?}", tok)),
    }

    Ok(Statement::Insert { table, values })
}

fn parse_create_table(
    tokens: &mut std::iter::Peekable<std::vec::IntoIter<Token>>,
) -> Result<Statement, String> {
    match tokens.next() {
        Some(Token::Table) => {}
        Some(tok) => return Err(format!("Expected TABLE, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    }

    let table = match tokens.next() {
        Some(Token::Ident(name)) => name,
        Some(tok) => return Err(format!("Expected table name, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    };

    match tokens.next() {
        Some(Token::LParen) => {}
        Some(tok) => return Err(format!("Expected (, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    }

    let mut columns = Vec::new();
    loop {
        let name = match tokens.next() {
            Some(Token::Ident(n)) => n,
            Some(Token::RParen) => break,
            Some(tok) => {
                return Err(format!(
                    "Expected column name or ')', got {}",
                    describe_token(&tok)
                ))
            }
            None => return Err("Unexpected end of input inside column list".to_string()),
        };

        if name == ")" {
            break;
        }

        let data_type = match tokens.next() {
            Some(Token::Ident(dt)) => match dt.to_lowercase().as_str() {
                "int" => DataType::Int,
                "float" => DataType::Float,
                "boolean" => DataType::Boolean,
                "text" => DataType::Text,
                _ => {
                    return Err(format!(
                        "Unknown data type '{}' for column '{}' (supported: INT, TEXT, FLOAT, BOOLEAN)",
                        dt, name
                    ))
                }
            },
            Some(tok) => {
                return Err(format!(
                    "Expected data type for column '{}' (INT, TEXT, FLOAT, BOOLEAN), got {}",
                    name,
                    describe_token(&tok)
                ))
            }
            None => {
                return Err(format!(
                    "Expected data type for column '{}' (INT, TEXT, FLOAT, BOOLEAN)",
                    name
                ))
            }
        };

        columns.push(ColumnDef { name, data_type });

        match tokens.next() {
            Some(Token::Comma) => continue,
            Some(Token::RParen) => break,
            Some(tok) => {
                return Err(format!(
                    "Expected ',' or ')' after column definition, got {}",
                    describe_token(&tok)
                ))
            }
            None => return Err("Unexpected end of input (missing closing ')')".to_string()),
        }
    }

    if columns.is_empty() {
        return Err(format!(
            "Table '{}' must have at least one column (e.g. CREATE TABLE {} (id INT, name TEXT))",
            table, table
        ));
    }

    match tokens.next() {
        Some(Token::Eof) | None => {}
        Some(tok) => return Err(format!("Unexpected token after statement: {:?}", tok)),
    }

    Ok(Statement::CreateTable { table, columns })
}

fn parse_delete(
    tokens: &mut std::iter::Peekable<std::vec::IntoIter<Token>>,
) -> Result<Statement, String> {
    match tokens.next() {
        Some(Token::From) => {}
        Some(tok) => return Err(format!("Expected FROM, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    }

    let table = match tokens.next() {
        Some(Token::Ident(name)) => name,
        Some(tok) => return Err(format!("Expected table name, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    };

    let condition = if let Some(&Token::Where) = tokens.peek() {
        tokens.next();
        Some(parse_where_clause(tokens)?)
    } else {
        None
    };

    match tokens.next() {
        Some(Token::Eof) | None => {}
        Some(tok) => return Err(format!("Unexpected token after statement: {:?}", tok)),
    }

    Ok(Statement::Delete { table, condition })
}

fn parse_update(
    tokens: &mut std::iter::Peekable<std::vec::IntoIter<Token>>,
) -> Result<Statement, String> {
    let table = match tokens.next() {
        Some(Token::Ident(name)) => name,
        Some(tok) => return Err(format!("Expected table name, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    };

    match tokens.next() {
        Some(Token::Set) => {}
        Some(tok) => return Err(format!("Expected SET, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    }

    let column = match tokens.next() {
        Some(Token::Ident(name)) => name,
        Some(tok) => return Err(format!("Expected column name, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    };

    match tokens.next() {
        Some(Token::Equals) => {}
        Some(tok) => return Err(format!("Expected =, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    }

    let value = match tokens.next() {
        Some(Token::Number(n)) => Value::Integer(n),
        Some(Token::Float(f)) => Value::Float(f),
        Some(Token::Boolean(b)) => Value::Boolean(b),
        Some(Token::String(s)) => Value::Text(s),
        Some(tok) => {
            return Err(format!(
                "Expected literal value in SET clause, got {}",
                describe_token(&tok)
            ))
        }
        None => return Err("Unexpected end of input (expected value in SET clause)".to_string()),
    };

    let condition = if let Some(&Token::Where) = tokens.peek() {
        tokens.next();
        Some(parse_where_clause(tokens)?)
    } else {
        None
    };

    match tokens.next() {
        Some(Token::Eof) | None => {}
        Some(tok) => return Err(format!("Unexpected token after statement: {:?}", tok)),
    }

    Ok(Statement::Update {
        table,
        column,
        value,
        condition,
    })
}

fn parse_condition(
    tokens: &mut std::iter::Peekable<std::vec::IntoIter<Token>>,
) -> Result<Condition, String> {
    let column = match tokens.next() {
        Some(Token::Ident(name)) => name,
        Some(tok) => {
            return Err(format!(
                "Expected column name in WHERE clause, got {}",
                describe_token(&tok)
            ))
        }
        None => return Err("Unexpected end of input in WHERE clause".to_string()),
    };

    let operator = match tokens.next() {
        Some(Token::Equals) => Operator::Eq,
        Some(Token::GreaterThan) => Operator::Gt,
        Some(Token::LessThan) => Operator::Lt,
        Some(Token::UnsupportedOp(op)) => {
            return Err(format!(
                "Operator '{}' is not supported in WHERE clause (supported operators: =, >, <)",
                op
            ))
        }
        Some(tok) => {
            return Err(format!(
                "Expected comparison operator (=, >, <) after '{}', got {}",
                column,
                describe_token(&tok)
            ))
        }
        None => {
            return Err(format!(
                "Expected comparison operator (=, >, <) after '{}'",
                column
            ))
        }
    };

    let value = match tokens.next() {
        Some(Token::Number(n)) => Value::Integer(n),
        Some(Token::Float(f)) => Value::Float(f),
        Some(Token::Boolean(b)) => Value::Boolean(b),
        Some(Token::String(s)) => Value::Text(s),
        Some(tok) => {
            return Err(format!(
                "Expected literal value after '{}' in WHERE clause, got {}",
                column,
                describe_token(&tok)
            ))
        }
        None => return Err("Unexpected end of input (expected value in WHERE clause)".to_string()),
    };

    Ok(Condition {
        column,
        operator,
        value,
    })
}

// WHERE clause with precedence: AND higher than OR
fn parse_where_clause(
    tokens: &mut std::iter::Peekable<std::vec::IntoIter<Token>>,
) -> Result<WhereClause, String> {
    parse_or_expression(tokens)
}

fn parse_or_expression(
    tokens: &mut std::iter::Peekable<std::vec::IntoIter<Token>>,
) -> Result<WhereClause, String> {
    let mut left = parse_and_expression(tokens)?;

    while let Some(token) = tokens.peek() {
        match token {
            Token::Or => {
                tokens.next();
                let right = parse_and_expression(tokens)?;
                left = WhereClause::Or(Box::new(left), Box::new(right));
            }
            _ => break,
        }
    }

    Ok(left)
}

fn parse_and_expression(
    tokens: &mut std::iter::Peekable<std::vec::IntoIter<Token>>,
) -> Result<WhereClause, String> {
    let mut left = WhereClause::Single(parse_condition(tokens)?);

    while let Some(token) = tokens.peek() {
        match token {
            Token::And => {
                tokens.next();
                let right = WhereClause::Single(parse_condition(tokens)?);
                left = WhereClause::And(Box::new(left), Box::new(right));
            }
            _ => break,
        }
    }

    Ok(left)
}

fn parse_create_index(
    tokens: &mut std::iter::Peekable<std::vec::IntoIter<Token>>,
) -> Result<Statement, String> {
    tokens.next();

    let index_name = match tokens.next() {
        Some(Token::Ident(name)) => name,
        Some(tok) => return Err(format!("Expected index name, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    };

    match tokens.next() {
        Some(Token::On) => {}
        Some(tok) => return Err(format!("Expected ON, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    }

    let table = match tokens.next() {
        Some(Token::Ident(name)) => name,
        Some(tok) => return Err(format!("Expected table name, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    };

    match tokens.next() {
        Some(Token::LParen) => {}
        Some(tok) => return Err(format!("Expected (, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    }

    let column = match tokens.next() {
        Some(Token::Ident(name)) => name,
        Some(tok) => return Err(format!("Expected column name, got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    };

    match tokens.next() {
        Some(Token::RParen) => {}
        Some(tok) => return Err(format!("Expected ), got: {:?}", tok)),
        None => return Err("Unexpected end of input".to_string()),
    }

    match tokens.next() {
        Some(Token::Eof) | None => {}
        Some(tok) => return Err(format!("Unexpected token after statement: {:?}", tok)),
    }

    Ok(Statement::CreateIndex {
        index_name,
        table,
        column,
    })
}

fn parse_drop_index(
    tokens: &mut std::iter::Peekable<std::vec::IntoIter<Token>>,
) -> Result<Statement, String> {
    match tokens.next() {
        Some(Token::Index) => {}
        Some(Token::Table) => {
            return Err("DROP TABLE is not supported in SQL yet (supported: DROP INDEX <name>)"
                .to_string())
        }
        Some(tok) => {
            return Err(format!(
                "Expected INDEX after DROP, got {}",
                describe_token(&tok)
            ))
        }
        None => return Err("Expected INDEX after DROP (syntax: DROP INDEX <name>)".to_string()),
    }

    let index_name = match tokens.next() {
        Some(Token::Ident(name)) => name,
        Some(tok) => {
            return Err(format!(
                "Expected index name after DROP INDEX, got {}",
                describe_token(&tok)
            ))
        }
        None => return Err("Expected index name after DROP INDEX".to_string()),
    };

    match tokens.next() {
        Some(Token::Eof) | None => {}
        Some(tok) => {
            return Err(format!(
                "Unexpected token after DROP INDEX: {}",
                describe_token(&tok)
            ))
        }
    }

    Ok(Statement::DropIndex { index_name })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lexer::tokenize;

    #[test]
    fn test_select_star_from() {
        let tokens = tokenize("SELECT * FROM users");
        let result = parse(tokens);
        assert!(result.is_ok());
        assert_eq!(
            result.unwrap(),
            Statement::Select {
                table: "users".to_string(),
                columns: vec!["*".to_string()],
                condition: None,
                order_by: None,
                limit: None,
            }
        );
    }

    #[test]
    fn test_insert_into_values() {
        let tokens = tokenize("INSERT INTO users VALUES (1, 'sujal')");
        let result = parse(tokens);
        assert!(result.is_ok());
        assert_eq!(
            result.unwrap(),
            Statement::Insert {
                table: "users".to_string(),
                values: vec![Value::Integer(1), Value::Text("sujal".to_string())],
            }
        );
    }

    #[test]
    fn test_create_table() {
        let tokens = tokenize("CREATE TABLE users (id INT, name TEXT)");
        let result = parse(tokens);
        assert!(result.is_ok());
        assert_eq!(
            result.unwrap(),
            Statement::CreateTable {
                table: "users".to_string(),
                columns: vec![
                    ColumnDef {
                        name: "id".to_string(),
                        data_type: DataType::Int
                    },
                    ColumnDef {
                        name: "name".to_string(),
                        data_type: DataType::Text
                    },
                ],
            }
        );
    }

    #[test]
    fn test_select_where() {
        let tokens = tokenize("SELECT * FROM users WHERE age > 18");
        let result = parse(tokens);
        assert!(result.is_ok());
        assert_eq!(
            result.unwrap(),
            Statement::Select {
                table: "users".to_string(),
                columns: vec!["*".to_string()],
                condition: Some(WhereClause::Single(Condition {
                    column: "age".to_string(),
                    operator: Operator::Gt,
                    value: Value::Integer(18),
                })),
                order_by: None,
                limit: None,
            }
        );
    }

    #[test]
    fn test_update_basic() {
        let tokens = tokenize("UPDATE users SET name = 'alex'");
        let result = parse(tokens);
        assert!(result.is_ok());
        assert_eq!(
            result.unwrap(),
            Statement::Update {
                table: "users".to_string(),
                column: "name".to_string(),
                value: Value::Text("alex".to_string()),
                condition: None,
            }
        );
    }

    #[test]
    fn test_update_with_where() {
        let tokens = tokenize("UPDATE users SET name = 'alex' WHERE id = 1");
        let result = parse(tokens);
        assert!(result.is_ok());
        assert_eq!(
            result.unwrap(),
            Statement::Update {
                table: "users".to_string(),
                column: "name".to_string(),
                value: Value::Text("alex".to_string()),
                condition: Some(WhereClause::Single(Condition {
                    column: "id".to_string(),
                    operator: Operator::Eq,
                    value: Value::Integer(1),
                })),
            }
        );
    }

    #[test]
    fn test_where_and_precedence() {
        let tokens = tokenize("SELECT * FROM users WHERE age > 18 AND active = true OR id = 1");
        let result = parse(tokens);
        assert!(result.is_ok());
        // We don't fully pattern-match the tree here, but we ensure it parses without error.
    }

    #[test]
    fn test_where_or_chain() {
        let tokens = tokenize("SELECT * FROM users WHERE a = 1 OR b = 2 OR c = 3");
        let result = parse(tokens);
        assert!(result.is_ok());
    }

    #[test]
    fn test_select_order_by_asc() {
        let tokens = tokenize("SELECT * FROM users ORDER BY age ASC");
        let result = parse(tokens);
        assert!(result.is_ok());
        let stmt = result.unwrap();
        if let Statement::Select {
            order_by, limit, ..
        } = stmt
        {
            assert_eq!(order_by, Some(("age".to_string(), true)));
            assert_eq!(limit, None);
        } else {
            panic!("Expected Select statement");
        }
    }

    #[test]
    fn test_select_order_by_desc() {
        let tokens = tokenize("SELECT * FROM users ORDER BY age DESC");
        let result = parse(tokens);
        assert!(result.is_ok());
        let stmt = result.unwrap();
        if let Statement::Select {
            order_by, limit, ..
        } = stmt
        {
            assert_eq!(order_by, Some(("age".to_string(), false)));
            assert_eq!(limit, None);
        } else {
            panic!("Expected Select statement");
        }
    }

    #[test]
    fn test_select_limit() {
        let tokens = tokenize("SELECT * FROM users LIMIT 10");
        let result = parse(tokens);
        assert!(result.is_ok());
        let stmt = result.unwrap();
        if let Statement::Select {
            order_by, limit, ..
        } = stmt
        {
            assert_eq!(order_by, None);
            assert_eq!(limit, Some(10));
        } else {
            panic!("Expected Select statement");
        }
    }

    #[test]
    fn test_select_order_by_limit() {
        let tokens = tokenize("SELECT * FROM users ORDER BY age DESC LIMIT 5");
        let result = parse(tokens);
        assert!(result.is_ok());
        let stmt = result.unwrap();
        if let Statement::Select {
            order_by, limit, ..
        } = stmt
        {
            assert_eq!(order_by, Some(("age".to_string(), false)));
            assert_eq!(limit, Some(5));
        } else {
            panic!("Expected Select statement");
        }
    }

    #[test]
    fn test_select_where_order_by_limit() {
        let tokens = tokenize("SELECT * FROM users WHERE active = true ORDER BY age ASC LIMIT 1");
        let result = parse(tokens);
        assert!(result.is_ok());
        let stmt = result.unwrap();
        if let Statement::Select {
            order_by,
            limit,
            condition,
            ..
        } = stmt
        {
            assert_eq!(order_by, Some(("age".to_string(), true)));
            assert_eq!(limit, Some(1));
            assert!(condition.is_some());
        } else {
            panic!("Expected Select statement");
        }
    }

    #[test]
    fn test_human_friendly_parse_errors() {
        let drop_tbl = parse(tokenize("DROP TABLE users")).unwrap_err();
        assert!(drop_tbl.contains("DROP TABLE is not supported"));

        let bad_op = parse(tokenize("SELECT * FROM users WHERE age != 10")).unwrap_err();
        assert!(bad_op.contains("!="));
        assert!(bad_op.contains("supported operators"));

        let neg_limit = parse(tokenize("SELECT * FROM users LIMIT -1")).unwrap_err();
        assert!(neg_limit.contains("non-negative"));

        let empty_tbl = parse(tokenize("CREATE TABLE users ()")).unwrap_err();
        assert!(empty_tbl.contains("at least one column"));

        let dbl_quote = parse(tokenize("INSERT INTO users VALUES (\"alice\")")).unwrap_err();
        assert!(dbl_quote.contains("single quotes"));

        let neg_val = parse(tokenize("SELECT * FROM t WHERE x = -5")).unwrap();
        assert_eq!(
            neg_val,
            Statement::Select {
                table: "t".to_string(),
                columns: vec!["*".to_string()],
                condition: Some(WhereClause::Single(Condition {
                    column: "x".to_string(),
                    operator: Operator::Eq,
                    value: Value::Integer(-5),
                })),
                order_by: None,
                limit: None,
            }
        );
    }
}
