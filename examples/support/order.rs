use chrono_kameo_es::{Aggregate, StoreResult};
use serde::{Deserialize, Serialize};

#[derive(Default, Serialize, Deserialize)]
pub struct Order {
    pub shipped: bool,
}

#[derive(Serialize, Deserialize)]
pub enum Event {
    Shipped,
}

impl Order {
    pub fn ship(&self) -> Result<Event, &'static str> {
        if self.shipped {
            Err("already shipped")
        } else {
            Ok(Event::Shipped)
        }
    }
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
