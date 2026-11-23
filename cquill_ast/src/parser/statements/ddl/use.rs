use crate::ast::*;
use crate::lex::Token;
use crate::parser::ParseResult;
use crate::parser::iter::*;

use std::{iter::Peekable, slice::Iter, sync::Arc};

/// https://cassandra.apache.org/doc/5.0.9/cassandra/developing/cql/ddl.html#use-statement
pub fn parse_use_statement(
    cql: &Arc<String>,
    iter: &mut Peekable<Iter<Token>>,
) -> ParseResult<UseStatement> {
    Ok(UseStatement {
        keyspace_name: pop_identifier(cql, iter)?,
    })
}
