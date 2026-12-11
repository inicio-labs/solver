//! PostgreSQL tests for wallet orders and our private remainders: where
//! they join the queue.

use anyhow::Result;
use diesel::prelude::*;

use super::postgres_db::{insert_orders_batch_tx, persist_door_order_tx};
use super::postgres_models::NewOrderRow;
use super::postgres_schema::orders;
use super::postgres_test::{self, id, order, status, Side, TestSchema};
use super::DbError;

#[test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
fn a_remainder_posted_before_our_confirmation_keeps_its_parents_slot() -> Result<()> {
    let mut schema = TestSchema::migrated()?;
    let conn = &mut schema.conn;
    let parent = order(6, Side::Sell, 100, 50);
    conn.transaction::<_, DbError, _>(|conn| {
        insert_orders_batch_tx(conn, &[NewOrderRow::parsed(&parent, 1)?], 1)
    })?;
    let (input, _, remainder) = postgres_test::fill(9, &parent, 20);
    let remainder = remainder.expect("a partial fill");
    postgres_test::prepare(conn, 9, &[input])?;
    let parent_slot: i64 = orders::table
        .find(id(&parent))
        .select(orders::priority_seq)
        .first(conn)?;

    // The wallet posts the remainder before our executor confirms.
    let update =
        conn.transaction::<_, DbError, _>(|conn| persist_door_order_tx(conn, &remainder))?;
    assert_eq!(update.active.len(), 1);
    assert_eq!(update.active[0].priority_seq, u64::try_from(parent_slot)?);
    // Posted again: nothing new.
    let again =
        conn.transaction::<_, DbError, _>(|conn| persist_door_order_tx(conn, &remainder))?;
    assert!(again.active.is_empty());
    Ok(())
}

#[test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
fn a_door_order_joins_the_queue_without_moving_the_sync_cursor() -> Result<()> {
    use super::postgres_schema::sync_state;
    let mut schema = TestSchema::migrated()?;
    let conn = &mut schema.conn;
    let cursor = |conn: &mut diesel::PgConnection| -> Result<i64> {
        Ok(sync_state::table
            .find(1_i16)
            .select(sync_state::last_fetched_block)
            .first(conn)?)
    };
    // Away from the default, so a door that wrote any value shows.
    diesel::update(sync_state::table.find(1_i16))
        .set(sync_state::last_fetched_block.eq(41_i64))
        .execute(conn)?;
    let before = cursor(conn)?;
    assert_eq!(before, 41);
    let note = order(7, Side::Sell, 100, 50);
    let update = conn.transaction::<_, DbError, _>(|conn| persist_door_order_tx(conn, &note))?;
    assert_eq!(update.active.len(), 1);
    assert_eq!(status(conn, &note)?.as_deref(), Some("active"));
    assert_eq!(cursor(conn)?, before);
    Ok(())
}
