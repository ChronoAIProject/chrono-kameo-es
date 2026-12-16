#[cfg(not(verus_keep_ghost))]
use chrono_kameo_es::{Aggregate, StoreResult};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(
    not(verus_keep_ghost),
    derive(Default, serde::Serialize, serde::Deserialize)
)]
pub struct Order {
    pub shipped: bool,
}

#[cfg_attr(not(verus_keep_ghost), derive(serde::Serialize, serde::Deserialize))]
pub enum Event {
    Shipped,
}

impl Order {
    #[cfg_attr(verus_keep_ghost, verus_spec(decision =>
        ensures decision.is_ok() == !self.shipped,
                decision.is_ok() ==> decision.unwrap() == Event::Shipped
    ))]
    pub fn ship(&self) -> Result<Event, &'static str> {
        if self.shipped {
            Err("already shipped")
        } else {
            Ok(Event::Shipped)
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self).shipped))]
    fn fold(&mut self, event: Event) {
        match event {
            Event::Shipped => self.shipped = true,
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl Aggregate for Order {
    type Event = Event;

    // verus-boundary 627c7d77caa9a7bbe34cba1e1698812b46ad53e747db233019dfde7ba5401fad Adapt the verified fold to the library Aggregate trait and StoreResult.
    fn apply(&mut self, event: Event) -> StoreResult<()> {
        self.fold(event);
        Ok(())
    }
}
