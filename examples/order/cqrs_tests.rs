use super::*;
use mongodb::bson::oid::ObjectId;

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI and TEST_REDIS_URL"]
async fn cqrs_replays_abandoned_commands_and_failed_projections() -> StoreResult<()> {
    let client = Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let db = client.database(&format!("test_cqrs_{}", ObjectId::new()));
    let url = std::env::var("TEST_REDIS_URL")?;
    let commands = commands(&db, &url).await?;
    let notices = notices(&db, &url).await?;
    let view = order_projection(&db).await?;
    let id = "retry";
    let journal = Journal::mongo(&db, "order/retry")?;
    commands.publish(&id.to_owned()).await?;
    assert_eq!(journal.0.events.head().await?, 0);
    let abandoned = commands.receive("shipping", "first", IDLE).await?.unwrap();
    ship_order(Entity::open(journal.clone(), false)).await?;
    drop(abandoned);
    assert_eq!(view.get::<Summary>(id, 1).await?, QueryResult::Missing);
    assert_eq!(
        consume(&db, &commands, &notices, Duration::ZERO).await?,
        Some(1)
    );
    assert_eq!(journal.0.events.head().await?, 1);
    assert_eq!(
        consume(&db, &commands, &notices, Duration::ZERO).await?,
        None
    );

    db.run_command(doc! {"collMod":"orderSummary","validator":{"shipped":false}})
        .await?;
    assert!(project_next(&db, &notices, &view, IDLE).await.is_err());
    db.run_command(doc! {"collMod":"orderSummary","validator":{}})
        .await?;
    assert_eq!(
        project_next(&db, &notices, &view, Duration::ZERO).await?,
        Some(1)
    );
    assert_eq!(
        view.get::<Summary>(id, 2).await?,
        QueryResult::Behind { revision: 1 }
    );
    assert!(view.get::<Summary>(id, -1).await.is_err());

    // A notification ahead of the journal must stay pending, even for a nonempty stream.
    notices
        .publish(&Notice {
            id: id.into(),
            revision: 2,
        })
        .await?;
    assert!(project_next(&db, &notices, &view, IDLE).await.is_err());
    let (mut current, _) = journal.restore::<Order>().await?;
    assert!(journal.commit(&mut current, Event::Shipped).await?);
    assert_eq!(
        project_next(&db, &notices, &view, Duration::ZERO).await?,
        Some(2)
    );
    notices
        .publish(&Notice {
            id: id.into(),
            revision: 1,
        })
        .await?;
    assert_eq!(project_next(&db, &notices, &view, IDLE).await?, Some(2));
    assert_eq!(
        project_next(&db, &notices, &view, Duration::ZERO).await?,
        None
    );
    assert_eq!(
        view.get::<Summary>(id, 1).await?,
        QueryResult::Ready {
            revision: 2,
            value: Summary { shipped: true }
        }
    );
    cleanup(&db, &url).await
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI and TEST_REDIS_URL"]
async fn cqrs_measures_commits_projections_and_queries() -> StoreResult<()> {
    use super::super::acceptance::batch;
    let client = Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let db = client.database(&format!("test_cqrs_{}", ObjectId::new()));
    let url = std::env::var("TEST_REDIS_URL")?;
    let notices = notices(&db, &url).await?;
    let view = order_projection(&db).await?;
    batch("cqrs/submit", async |i| {
        assert_eq!(submit(&db, &notices, &i.to_string()).await?, 1);
        Ok(())
    })
    .await?;
    batch("cqrs/project", async |_| {
        assert_eq!(project_next(&db, &notices, &view, IDLE).await?, Some(1));
        Ok(())
    })
    .await?;
    batch("cqrs/get", async |i| {
        assert_eq!(
            view.get::<Summary>(&i.to_string(), 1).await?,
            QueryResult::Ready {
                revision: 1,
                value: Summary { shipped: true }
            }
        );
        Ok(())
    })
    .await?;
    cleanup(&db, &url).await
}

async fn cleanup(db: &Database, url: &str) -> StoreResult<()> {
    let mut conn = redis::Client::open(url)?
        .get_multiplexed_async_connection()
        .await?;
    redis::cmd("DEL")
        .arg(key(db, "ship"))
        .arg(key(db, "project"))
        .query_async::<()>(&mut conn)
        .await?;
    db.drop().await?;
    Ok(())
}
