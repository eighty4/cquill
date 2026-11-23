use crate::ast::*;
use crate::parse_cql;
use crate::parser::testing::*;
use crate::test_cql::*;

use pretty_assertions::assert_eq;

#[test]
fn test_parsing_truncate_with_default_keyspace() {
    for cql in [TRUNCATE, TRUNCATE_TABLE] {
        assert_eq!(
            parse_cql(cql.to_string()).unwrap(),
            vec!(CqlStatement::Truncate(TruncateStatement {
                table_name: find_token(cql, "big_data_table"),
                keyspace_name: None,
            }))
        );
    }
}

#[test]
fn test_parsing_truncate_table_with_explicit_keyspace() {
    for cql in [TRUNCATE_EXPLICIT_KEYSPACE, TRUNCATE_TABLE_EXPLICIT_KEYSPACE] {
        assert_eq!(
            parse_cql(cql.to_string()).unwrap(),
            vec!(CqlStatement::Truncate(TruncateStatement {
                table_name: find_token(cql, "big_data_table"),
                keyspace_name: Some(find_token(cql, "big_data_keyspace")),
            }))
        );
    }
}
