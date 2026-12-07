//! PostgreSQL tests for retiring our private remainders that someone else
//! spent, as the executor's own store sees them.

use anyhow::Result;
use diesel::prelude::*;
use miden_protocol::note::NoteType;

use super::postgres_db::{insert_orders_batch_tx, retire_spent_private_orders_tx};
use super::postgres_models::NewOrderRow;
use super::postgres_test::{id, maker, order, order_of, reserve, status, submit, Side, TestSchema};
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
    use super::postgres_schema::orders;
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
