//! PostgreSQL tests for the spend watch (`crate::spend_watch`): its write,
//! the boot read of every open order, and the door every book write passes.

use std::sync::Arc;

use anyhow::Result;
use diesel::prelude::*;
use miden_protocol::note::Note;

use super::postgres_db::{open_order_notes_tx, retire_watched_spends_tx};
use super::postgres_test::{id, maker, reserve, set_status, status, statuses, TestDb, TestSchema};
use super::DbError;
use crate::gateway::intake::tests::pswap_note as note;
use crate::gateway::proto;
use crate::maker::{CommandHeader, MakerCommand, MakerId};
use crate::types::{BookOrder, BookUpdate};

/// Submit `note` for `maker_id` live at accept, so its order row is active.
fn live(conn: &mut PgConnection, maker_id: MakerId, seq: u64, note: &Note) -> Result<()> {
    use super::maker_db::{self, AcceptMode};
    use miden_protocol::block::BlockNumber;
    let header = CommandHeader::new(maker_id, format!("r{seq}"), seq).unwrap();
    let command = MakerCommand::submit(note.clone())?;
    conn.transaction::<_, DbError, _>(|conn| {
        maker_db::execute_command_tx(
            conn,
            &header,
            &command,
            AcceptMode::Fresh(BlockNumber::from(7)),
        )
    })?;
    assert_eq!(status(conn, note)?.as_deref(), Some("active"));
    Ok(())
}

fn unavailable(conn: &mut PgConnection, maker_id: MakerId) -> Result<Vec<Vec<u8>>> {
    Ok(statuses(conn, maker_id)?
        .into_iter()
        .filter(|(_, state, _)| *state == proto::OrderState::Unavailable)
        .map(|(note_id, _, _)| note_id)
        .collect())
}

#[test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
fn the_watcher_closes_open_orders_and_leaves_settlements_to_the_executor() -> Result<()> {
    let mut fixture = TestSchema::migrated()?;
    let conn = &mut fixture.conn;
    let alpha = maker(conn, "alpha")?;
    let [active, stopped, waiting, settling, executed] = [1, 2, 3, 4, 5].map(note);
    for (seq, order) in [&active, &stopped, &waiting, &settling, &executed]
        .into_iter()
        .enumerate()
    {
        live(conn, alpha, seq as u64 + 1, order)?;
    }
    set_status(conn, &stopped, "stopped")?;
    set_status(conn, &waiting, "waiting")?;
    reserve(conn, 9, &[&settling], 40)?;
    set_status(conn, &executed, "executed")?;
    let before = unavailable(conn, alpha)?.len();

    let all: Vec<_> = [&active, &stopped, &waiting, &settling, &executed]
        .map(id)
        .to_vec();
    let mut changed =
        conn.transaction::<_, DbError, _>(|conn| retire_watched_spends_tx(conn, &all))?;
    changed.sort();
    let mut expected = vec![id(&active), id(&stopped), id(&waiting)];
    expected.sort();
    assert_eq!(changed, expected, "only open orders outside a settlement");
    for order in [&active, &stopped, &waiting] {
        assert_eq!(status(conn, order)?.as_deref(), Some("onchain_nullified"));
    }
    assert_eq!(status(conn, &settling)?.as_deref(), Some("settling"));
    assert_eq!(status(conn, &executed)?.as_deref(), Some("executed"));

    // The maker hears UNAVAILABLE for the orders it saw live, once each.
    let reported = unavailable(conn, alpha)?;
    assert_eq!(
        reported.len() - before,
        2,
        "active and waiting: {reported:?}"
    );
    assert!(reported.contains(&id(&active)));
    assert!(reported.contains(&id(&waiting)));

    // Seen again (another path, or a watch sent twice): nothing changes.
    let again = conn.transaction::<_, DbError, _>(|conn| retire_watched_spends_tx(conn, &all))?;
    assert!(again.is_empty());
    assert_eq!(unavailable(conn, alpha)?.len(), reported.len());
    Ok(())
}

#[test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
fn boot_watches_every_open_order_except_roots_that_never_landed() -> Result<()> {
    use super::postgres_schema::{maker_lineages, orders as orders_table};
    let mut fixture = TestSchema::migrated()?;
    let conn = &mut fixture.conn;
    let alpha = maker(conn, "alpha")?;
    let orders = [1, 2, 3, 4, 5, 6, 7].map(note);
    for (seq, order) in orders.iter().enumerate() {
        live(conn, alpha, seq as u64 + 1, order)?;
    }
    set_status(conn, &orders[1], "stopped")?;
    set_status(conn, &orders[2], "waiting")?;
    reserve(conn, 9, &[&orders[3]], 40)?;
    set_status(conn, &orders[4], "executed")?;
    set_status(conn, &orders[5], "onchain_nullified")?;
    // Went live at accept, then the cap closed it: its note never landed.
    set_status(conn, &orders[6], "stopped")?;
    let lineage: Option<Vec<u8>> = orders_table::table
        .find(id(&orders[6]))
        .select(orders_table::lineage_id)
        .first(conn)?;
    diesel::update(maker_lineages::table.find(lineage.expect("a maker order")))
        .set(maker_lineages::state.eq("rejected"))
        .execute(conn)?;

    let mut watched: Vec<_> = open_order_notes_tx(conn)?.iter().map(id).collect();
    watched.sort();
    let mut expected = orders[..4].iter().map(id).collect::<Vec<_>>();
    expected.sort();
    assert_eq!(watched, expected);
    Ok(())
}

#[tokio::test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
async fn a_book_write_sends_every_order_to_the_watcher_and_only_live_ones_to_the_matcher(
) -> Result<()> {
    let db = TestDb::new().await?;
    let mut inbox = db.pool.spend_door().open().expect("opens once");
    let (live_order, stopped_order) = (note(1), note(2));
    {
        let (a, b) = (live_order.clone(), stopped_order.clone());
        db.pool
            .write(move |conn| {
                let alpha = maker(conn, "alpha").map_err(|_| DbError::MatcherStopped)?;
                live(conn, alpha, 1, &a).map_err(|_| DbError::MatcherStopped)?;
                live(conn, alpha, 2, &b).map_err(|_| DbError::MatcherStopped)?;
                set_status(conn, &b, "stopped").map_err(|_| DbError::MatcherStopped)?;
                Ok(())
            })
            .await?;
    }
    let (book_tx, mut book_rx) = tokio::sync::mpsc::channel(4);
    let orders: Vec<BookOrder> = [&live_order, &stopped_order]
        .into_iter()
        .map(|note| BookOrder {
            priority_seq: 0,
            arrival_unix: 0,
            note: Arc::new(note.clone()),
            maker: None,
        })
        .collect();
    db.pool
        .write_book(&book_tx, move |_| {
            Ok(BookUpdate {
                removed: Vec::new(),
                active: orders,
                maker_updates: Vec::new(),
            })
        })
        .await?;

    let published = book_rx.try_recv()?;
    let published: Vec<_> = published.active.iter().map(BookOrder::id).collect();
    assert_eq!(published, vec![live_order.id()]);
    // Each with its own note's nullifier, in one message.
    assert_eq!(
        inbox.try_recv()?,
        vec![
            (live_order.id(), live_order.nullifier()),
            (stopped_order.id(), stopped_order.nullifier()),
        ]
    );
    assert!(inbox.try_recv().is_err(), "one message per write");
    Ok(())
}
