use crate::shadow::{Shadow, __announce_to_keepers};

/// Announce a row as its owner does: the service keeps it the way it keeps that copy.
pub async fn announce<S: Shadow>(row: S) -> laravel::Result<()> {
    __announce_to_keepers(&row).await
}
