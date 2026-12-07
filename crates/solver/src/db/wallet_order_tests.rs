//! PostgreSQL tests for retiring our private remainders that someone else
//! spent, as the executor's own store sees them.

use anyhow::Result;
use diesel::prelude::*;
use miden_protocol::note::NoteType;

use super::postgres_db::{
    insert_orders_batch_tx, open_private_user_notes_tx, persist_door_order_tx,
    retire_spent_private_orders_tx,
};
use super::postgres_models::NewOrderRow;
use super::postgres_schema::orders;
use super::postgres_test::{
    self, id, maker, order, order_of, reserve, set_status, status, submit, Side, TestSchema,
};
use super::DbError;

#[test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
fn only_private_non_maker_orders_are_retired() -> Result<()> {
    let mut schema = TestSchema::migrated()?;
    let conn = &mut schema.conn;
    let private_user = order(1, Side::Sell, 100, 50);
    let public_user = order_of(2, Side::Sell, 100, 50, NoteType::Public);
    let maker_order = order(3, Side::Buy, 50, 100);
    conn.transaction::<_, DbError, _>(|conn| {
        insert_orders_batch_tx(
            conn,
            &[
                NewOrderRow::parsed(&private_user, 1)?,
                NewOrderRow::parsed(&public_user, 1)?,
            ],
            1,
        )
    })?;
    // Live at accept: the maker's claimed order has a row at once.
    let alpha = maker(conn, "alpha")?;
    submit(conn, alpha, 1, &maker_order, true)?;
    assert_eq!(status(conn, &maker_order)?.as_deref(), Some("active"));
    let unknown = order(4, Side::Sell, 10, 5);

    let ids = [
        id(&private_user),
        id(&public_user),
        id(&maker_order),
        id(&unknown),
    ];
    let (update, seen) =
        conn.transaction::<_, DbError, _>(|conn| retire_spent_private_orders_tx(conn, &ids))?;

    assert_eq!(update.removed, vec![private_user.id()]);
    assert!(update.active.is_empty());
    assert_eq!(
        status(conn, &private_user)?.as_deref(),
        Some("onchain_nullified")
    );
    assert_eq!(status(conn, &public_user)?.as_deref(), Some("active"));
    assert_eq!(status(conn, &maker_order)?.as_deref(), Some("active"));
    // Every ID with a row counts as matched, retired or not; the unknown one
    // is left for the caller to retry.
    assert!(seen.contains(&id(&private_user)));
    assert!(seen.contains(&id(&public_user)));
    assert!(seen.contains(&id(&maker_order)));
    assert!(!seen.contains(&id(&unknown)));
    Ok(())
}

#[test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
fn a_settling_private_order_is_retired_too() -> Result<()> {
    let mut schema = TestSchema::migrated()?;
    let conn = &mut schema.conn;
    let note = order(5, Side::Sell, 100, 50);
    conn.transaction::<_, DbError, _>(|conn| {
        insert_orders_batch_tx(conn, &[NewOrderRow::parsed(&note, 1)?], 1)
    })?;
    reserve(conn, 7, &[&note], 10)?;
    assert_eq!(status(conn, &note)?.as_deref(), Some("settling"));

    let (update, _) = conn
        .transaction::<_, DbError, _>(|conn| retire_spent_private_orders_tx(conn, &[id(&note)]))?;

    // Spent is spent: a settlement still holding it cannot commit, and one
    // of ours that did is marked executed by its confirmation.
    assert_eq!(update.removed, vec![note.id()]);
    assert_eq!(status(conn, &note)?.as_deref(), Some("onchain_nullified"));
    Ok(())
}

#[test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
fn retiring_nothing_writes_nothing() -> Result<()> {
    let mut schema = TestSchema::migrated()?;
    let conn = &mut schema.conn;
    let (update, seen) =
        conn.transaction::<_, DbError, _>(|conn| retire_spent_private_orders_tx(conn, &[]))?;
    assert!(update.is_empty());
    assert!(seen.is_empty());
    Ok(())
}

#[test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
fn a_row_that_does_not_decode_never_holds_up_the_others() -> Result<()> {
    let mut schema = TestSchema::migrated()?;
    let conn = &mut schema.conn;
    let broken = order(20, Side::Sell, 100, 50);
    let good = order(21, Side::Sell, 100, 50);
    conn.transaction::<_, DbError, _>(|conn| {
        insert_orders_batch_tx(
            conn,
            &[
                NewOrderRow::parsed(&broken, 1)?,
                NewOrderRow::parsed(&good, 1)?,
            ],
            1,
        )
    })?;
    diesel::update(orders::table.find(id(&broken)))
        .set(orders::raw_data.eq(vec![0xFF_u8; 8]))
        .execute(conn)?;

    let (update, seen) = conn.transaction::<_, DbError, _>(|conn| {
        retire_spent_private_orders_tx(conn, &[id(&broken), id(&good)])
    })?;

    assert_eq!(update.removed, vec![good.id()]);
    assert_eq!(status(conn, &good)?.as_deref(), Some("onchain_nullified"));
    assert_eq!(status(conn, &broken)?.as_deref(), Some("active"));
    assert!(
        seen.contains(&id(&broken)),
        "it has a row, so it is not retried"
    );
    Ok(())
}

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

#[test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
fn startup_reimport_lists_open_private_user_orders_only() -> Result<()> {
    let mut schema = TestSchema::migrated()?;
    let conn = &mut schema.conn;
    let open = order(8, Side::Sell, 100, 50);
    let settling = order(9, Side::Sell, 100, 50);
    let filled = order(10, Side::Sell, 100, 50);
    let public = order_of(11, Side::Sell, 100, 50, NoteType::Public);
    let maker_order = order(12, Side::Buy, 50, 100);
    conn.transaction::<_, DbError, _>(|conn| {
        insert_orders_batch_tx(
            conn,
            &[
                NewOrderRow::parsed(&open, 1)?,
                NewOrderRow::parsed(&settling, 1)?,
                NewOrderRow::parsed(&filled, 1)?,
                NewOrderRow::parsed(&public, 1)?,
            ],
            1,
        )
    })?;
    set_status(conn, &settling, "settling")?;
    set_status(conn, &filled, "executed")?;
    let alpha = maker(conn, "alpha")?;
    submit(conn, alpha, 1, &maker_order, true)?;

    let mut listed: Vec<_> = conn
        .transaction::<_, DbError, _>(open_private_user_notes_tx)?
        .iter()
        .map(|note| note.id())
        .collect();
    listed.sort();
    let mut expected = vec![open.id(), settling.id()];
    expected.sort();
    assert_eq!(listed, expected);
    Ok(())
}
