use crate::ParseError;
use crate::ast::*;
use crate::parse_cql;
use crate::parser::testing::*;

use pretty_assertions::assert_eq;

#[test]
fn test_unterminated_statement_parse_error() {
    let cql = "truncate table1 table2";
    match parse_cql(cql.into()) {
        Err(ParseError::UnterminatedStatement {
            statement,
            remainder,
        }) => {
            assert_eq!(
                statement,
                Box::new(CqlStatement::Truncate(TruncateStatement {
                    keyspace_name: None,
                    table_name: find_token(cql, "table1"),
                }))
            );
            assert_eq!(remainder, "table2".to_string());
        }
        _ => panic!(),
    }
}

#[test]
fn test_unterminated_statement_parse_error_remainder_ends_at_semicolon() {
    let cql = "truncate table1 table2; select * from table3";
    match parse_cql(cql.into()) {
        Err(ParseError::UnterminatedStatement {
            statement,
            remainder,
        }) => {
            assert_eq!(
                statement,
                Box::new(CqlStatement::Truncate(TruncateStatement {
                    keyspace_name: None,
                    table_name: find_token(cql, "table1"),
                }))
            );
            assert_eq!(remainder, "table2".to_string());
        }
        _ => panic!(),
    }
}
