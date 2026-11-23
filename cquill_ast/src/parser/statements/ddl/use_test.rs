use crate::ast::*;
use crate::parse_cql;
use crate::parser::testing::*;
use crate::test_cql::*;

use pretty_assertions::assert_eq;

#[test]
fn test_parsing_truncate_with_default_keyspace() {
    assert_eq!(
        parse_cql(USE_KEYSPACE.to_string()).unwrap(),
        vec!(CqlStatement::Use(UseStatement {
            keyspace_name: find_token(USE_KEYSPACE, "big_data_keyspace"),
        }))
    );
}
