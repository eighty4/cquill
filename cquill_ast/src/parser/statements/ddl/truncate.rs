use crate::ast::*;
use crate::lex::Token;
use crate::lex::TokenName::*;
use crate::parser::ParseResult;
use crate::parser::iter::*;

use std::{iter::Peekable, slice::Iter, sync::Arc};

/// https://cassandra.apache.org/doc/5.0.9/cassandra/developing/cql/ddl.html#truncate-statement
pub fn parse_truncate_statement(
    cql: &Arc<String>,
    iter: &mut Peekable<Iter<Token>>,
) -> ParseResult<TruncateStatement> {
    // todo is this a pattern to be simplified with a pop api?
    pop_next_if(iter, TableKeyword);
    let (keyspace_name, table_name) = pop_keyspace_object_name(cql, iter)?;
    Ok(TruncateStatement {
        keyspace_name,
        table_name,
    })
}
