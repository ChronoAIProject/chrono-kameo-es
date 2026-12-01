//! Run with MONGODB_URI set. Commands and searchable fields are explicit application code.
use chrono_kameo_es::{
    projection::MongoProjection, providers, queue, Aggregate, CommandError, Entity, Journal,
    StoreResult,
};
use kameo::{
    actor::{ActorRef, Spawn},
    message::{Context, Message},
    Actor,
};
use mongodb::{bson::doc, Client, IndexModel};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Default, Serialize, Deserialize)]
struct Order {
    shipped: bool,
}
#[derive(Serialize, Deserialize)]
enum Event {
    Shipped,
}
impl Aggregate for Order {
    type Event = Event;
    fn apply(&mut self, event: Event) -> StoreResult<()> {
        match event {
            Event::Shipped => self.shipped = true,
        }
        Ok(())
    }
}
#[derive(Actor)]
struct OrderActor(Entity<Order>);
struct Ship;
impl Message<Ship> for OrderActor {
    type Reply = Result<i64, String>;
    async fn handle(&mut self, _: Ship, _: &mut Context<Self, Self::Reply>) -> Self::Reply {
        self.0
            .execute(|state| {
                if state.shipped {
                    Err("already shipped")
                } else {
                    Ok(Event::Shipped)
                }
            })
            .await
            .map_err(|e| match e {
                CommandError::Rejected(reason) => reason.to_owned(),
                CommandError::Unavailable(err) => err.to_string(),
            })
    }
}

struct Flush;
impl Message<Flush> for OrderActor {
    type Reply = Result<(), String>;
    async fn handle(&mut self, _: Flush, _: &mut Context<Self, Self::Reply>) -> Self::Reply {
        self.0.flush().await.map_err(|e| e.to_string())
    }
}

async fn stores(id: &str) -> StoreResult<(mongodb::Database, Journal)> {
    let client = Client::with_uri_str(std::env::var("MONGODB_URI")?).await?;
    let db = client
        .default_database()
        .ok_or("include a database in MONGODB_URI")?;
    let journal = Journal(providers(
        &db,
        &format!("order/{id}"),
        &std::env::vars().collect(),
    )?);
    Ok((db, journal))
}

#[tokio::main]
async fn main() -> StoreResult<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [operation, id] = args.as_slice() else {
        return Err("usage: order ship|project ORDER_ID".into());
    };
    match operation.as_str() {
        "ship" => {
            let mode = std::env::var("ORDER_WRITE_MODE").unwrap_or_else(|_| "durable".into());
            let entity = match mode.as_str() {
                "memory" => Entity::memory(),
                "write_behind" => {
                    let (db, journal) = stores(id).await?;
                    let capacity = std::num::NonZeroUsize::new(128).unwrap();
                    let stream = format!("{}/order/{id}", db.name());
                    let queue =
                        queue::provider(&stream, capacity, &std::env::vars().collect()).await?;
                    Entity::write_behind_with_queue(journal, capacity, false, queue).await?
                }
                "durable" => Entity::open(stores(id).await?.1, false),
                _ => return Err("choose memory, write_behind or durable".into()),
            };
            let actor: ActorRef<OrderActor> = OrderActor::spawn(OrderActor(entity));
            println!(
                "Accepted revision {}",
                actor.ask(Ship).await.map_err(|e| e.to_string())?
            );
            actor.ask(Flush).await.map_err(|e| e.to_string())?;
        }
        "project" => {
            let (db, journal) = stores(id).await?;
            let target = MongoProjection(db.collection("orderSummary"));
            target
                .0
                .create_index(
                    IndexModel::builder()
                        .keys(doc! {"shipped":1,"_id":1})
                        .build(),
                )
                .await?;
            println!(
                "Projected revision {}",
                journal
                    .project::<Order>(&target, id, |order| json!({"shipped":order.shipped}))
                    .await?
            );
        }
        _ => return Err("choose ship or project".into()),
    }
    Ok(())
}
