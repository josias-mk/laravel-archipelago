use std::collections::BTreeMap;
use std::sync::LazyLock;

use futures_util::future::BoxFuture;
use laravel::db::{self, col, values};
use laravel::model::Model;
use laravel::time::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::Archipelago;
use crate::stream::emit;

pub use laravel_archipelago_macros::{shadow, shadowed};

// the copy of another service's rows: written by `#[shadow]` on the copy, such as UserShadow
pub trait Shadow: Model + Serialize + for<'de> Deserialize<'de> + Send + Sync + 'static {
    // the owner and its source, as `owner()` and `sourceTable()` of a ShadowModel
    const SERVICE: &'static str;
    const SOURCE: &'static str;
    // the stream its announcements travel on
    const STREAM: &'static str;
    // the copy's fields, which the owner announces; the key comes apart
    const COLUMNS: &'static [&'static str];

    // the row's key at the owner, the copy's key as well
    fn key(&self) -> i64;
    // `Some` when the copy has an `updated_at` field
    fn updated_at(&self) -> Option<Timestamp>;
    fn migrations() -> laravel::db::Migrations;

    #[doc(hidden)]
    fn __find(key: i64) -> BoxFuture<'static, laravel::Result<Option<Self>>>;
    #[doc(hidden)]
    fn __insert(self) -> BoxFuture<'static, laravel::Result<()>>;
    #[doc(hidden)]
    fn __replace(previous: Self, row: Self) -> BoxFuture<'static, laravel::Result<()>>;
    #[doc(hidden)]
    fn __delete(self) -> BoxFuture<'static, laravel::Result<()>>;
}

// how a service keeps a copy; every method has a default, which `keep::<UserShadow>()` takes
pub trait Keeper: Send + Sync + 'static {
    type Shadow: Shadow;

    // compared with the kept row's: an older announcement is ignored
    fn version(row: &Self::Shadow) -> Option<i64> {
        row.updated_at().map(|at| at.as_millisecond())
    }

    // a row refused is never written, and leaves the copy if it was there
    fn should_be_shadowed(row: &Self::Shadow) -> bool {
        let _ = row;

        true
    }

    // derives what the copy needs and the source never announced; `previous` is the kept row
    fn before_sync(row: &mut Self::Shadow, previous: Option<&Self::Shadow>) {
        let _ = (row, previous);
    }
}

// the default keeper of any copy
impl<S: Shadow> Keeper for S {
    type Shadow = S;
}

// what `keep::<K>()` records for the service
#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct Kept {
    pub service: &'static str,
    pub source: &'static str,
    pub stream: &'static str,
    pub migrations: fn() -> laravel::db::Migrations,
    pub sync: fn(Announced) -> BoxFuture<'static, laravel::Result<()>>,
}

impl Kept {
    pub(crate) fn of<K: Keeper>() -> Self {
        Self {
            service: K::Shadow::SERVICE,
            source: K::Shadow::SOURCE,
            stream: K::Shadow::STREAM,
            migrations: K::Shadow::migrations,
            sync: |announced| Box::pin(sync::<K>(announced)),
        }
    }
}

// a source an owner announces, recorded by `#[shadowed(UserShadow)]` on its model
#[doc(hidden)]
pub struct __Shadowed {
    pub crate_name: &'static str,
    pub source: &'static str,
    pub stream: &'static str,
    // every row of the source again, to these keepers only; how many were announced
    pub announce_all: fn(Vec<String>) -> BoxFuture<'static, laravel::Result<u64>>,
    // the copy's columns the owner's model lacks
    pub missing: fn() -> Vec<&'static str>,
}

inventory::collect!(__Shadowed);

pub(crate) fn sources(archipelago: &Archipelago) -> Vec<&'static __Shadowed> {
    static ALL: LazyLock<Vec<&'static __Shadowed>> = LazyLock::new(|| inventory::iter::<__Shadowed>().collect());

    ALL.iter()
        .copied()
        .filter(|source| archipelago.runs_handlers_of(source.crate_name))
        .collect()
}

pub(crate) const CHANGED: &str = "archipelago.shadow.changed";
pub(crate) const WANTED: &str = "archipelago.shadow.wanted";
const REMOVALS: &str = "shadow_removals";

// what `archipelago.shadow.changed` carries: the source table, the row's key, the copied columns; a deletion
// carries a `deleted_at` among them
#[doc(hidden)]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Announced {
    pub source: String,
    pub key: i64,
    pub attributes: Map<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Wanted {
    pub sources: Vec<String>,
    pub keeper: String,
}

// the columns of the copy, read from the owner's model; the key comes apart
#[doc(hidden)]
pub fn __announced<S: Shadow, M: Model + Serialize>(model: &M, deleted: bool) -> laravel::Result<Announced> {
    let Value::Object(mut row) = serde_json::to_value(model)? else {
        return Err(laravel::Error::msg(format!("{} doesn't serialize to an object", M::META.name)));
    };
    let key = row
        .get(M::META.key.name())
        .and_then(Value::as_i64)
        .ok_or_else(|| laravel::Error::msg(format!("{} has no integer key", M::META.name)))?;
    let mut attributes: Map<String, Value> = S::COLUMNS
        .iter()
        .filter_map(|column| row.remove(*column).map(|value| ((*column).to_owned(), value)))
        .collect();
    if deleted {
        attributes.insert("deleted_at".to_owned(), serde_json::to_value(laravel::now().timestamp())?);
    }

    Ok(Announced {
        source: S::SOURCE.to_owned(),
        key,
        attributes,
    })
}

// `#[shadowed]`'s listeners: in the transaction of the write, so the announcement leaves with it
#[doc(hidden)]
pub async fn __announce<S: Shadow, M: Model + Serialize>(model: &M, deleted: bool) -> laravel::Result<()> {
    let announced = __announced::<S, M>(model, deleted)?;

    emit::emit_on(S::STREAM, CHANGED, serde_json::to_value(announced)?, Vec::new()).await
}

// a test announces a row as its owner does: the service keeps it the way it keeps that copy
#[doc(hidden)]
pub async fn __announce_to_keepers<S: Shadow>(row: &S) -> laravel::Result<()> {
    let announced = __announced::<S, S>(row, false)?;

    changed(serde_json::to_value(announced)?, S::SERVICE).await
}

// whether an update touched a column of the copy
#[doc(hidden)]
pub fn __touches<S: Shadow>(columns: impl IntoIterator<Item = &'static str>) -> bool {
    columns.into_iter().any(|column| S::COLUMNS.contains(&column))
}

// `shadows:announce`, and the answer to `shadows:want`: every row, read from the source by pages of
// SHADOW_ANNOUNCE_SIZE, to the keepers named
#[doc(hidden)]
pub async fn __announce_all<S: Shadow, M: Model + Serialize>(
    pages: impl futures_util::Stream<Item = laravel::Result<Vec<M>>>,
    keepers: Vec<String>,
) -> laravel::Result<u64> {
    let mut pages = std::pin::pin!(pages);
    let mut announced = 0;
    while let Some(rows) = futures_util::TryStreamExt::try_next(&mut pages).await? {
        for row in &rows {
            let row = __announced::<S, M>(row, false)?;
            emit::emit_on(S::STREAM, CHANGED, serde_json::to_value(row)?, keepers.clone()).await?;
            announced += 1;
        }
    }

    Ok(announced)
}

#[doc(hidden)]
pub fn __announce_size() -> u64 {
    u64::from(laravel::config().section::<Archipelago>().shadow_announce_size)
}

tokio::task_local! {
    static SYNCING: bool;
}

// the copy's hooks let the package's writes through, and refuse the service's
#[doc(hidden)]
pub fn __refuse_write(copy: &str) -> laravel::Result<()> {
    if SYNCING.try_with(|syncing| *syncing).unwrap_or(false) {
        return Ok(());
    }

    Err(laravel::Error::msg(format!(
        "{copy} is a copy another service owns: only laravel-archipelago writes it"
    )))
}

// the package's handler for `archipelago.shadow.changed`: each copy the service keeps of this source
pub(crate) async fn changed(payload: Value, emitter: &str) -> laravel::Result<()> {
    let announced: Announced = serde_json::from_value(payload)?;
    let config = laravel::config();
    let kept: Vec<Kept> = config
        .section::<Archipelago>()
        .kept()
        .iter()
        .filter(|kept| kept.service == emitter && kept.source == announced.source)
        .cloned()
        .collect();
    for kept in kept {
        SYNCING.scope(true, (kept.sync)(announced.clone())).await?;
    }

    Ok(())
}

// the package's handler for `archipelago.shadow.wanted`: the owner sends its rows to the keeper again
pub(crate) async fn wanted(payload: Value) -> laravel::Result<()> {
    let wanted: Wanted = serde_json::from_value(payload)?;
    let config = laravel::config();
    for source in sources(config.section::<Archipelago>()) {
        if wanted.sources.iter().any(|name| name == source.source) {
            (source.announce_all)(vec![wanted.keeper.clone()]).await?;
        }
    }

    Ok(())
}

// an older announcement than the kept row, or than its removal, is ignored
async fn sync<K: Keeper>(announced: Announced) -> laravel::Result<()> {
    let mut attributes = announced.attributes;
    // a deletion is dated by its deleted_at: the latest of the two dates, as ShadowModel::version did
    let deleted_at = attributes
        .remove("deleted_at")
        .map(serde_json::from_value::<Timestamp>)
        .transpose()?;
    let deleted = deleted_at.is_some();
    let previous = K::Shadow::__find(announced.key).await?;
    let removal = removed_version(K::Shadow::SOURCE, announced.key).await?;

    let row = row::<K::Shadow>(announced.key, attributes);
    let announced_version = match (&row, deleted) {
        (Ok(row), _) => K::version(row),
        (Err(_), true) => None,
        (Err(error), false) => return Err(laravel::Error::msg(format!("{error:#}"))),
    };
    let announced_version = match deleted_at.map(|at| at.as_millisecond()) {
        Some(deleted_at) => Some(announced_version.map_or(deleted_at, |version| version.max(deleted_at))),
        None => announced_version,
    };
    let kept_version = match &previous {
        Some(previous) => K::version(previous),
        None => removal,
    };
    if let (Some(announced), Some(kept)) = (announced_version, kept_version)
        && announced < kept
    {
        return Ok(());
    }

    let row = match row {
        Ok(row) if !deleted && K::should_be_shadowed(&row) => row,
        // the source deleted the row, or the copy refuses it: it leaves, and its removal is remembered
        _ => {
            if let Some(previous) = previous {
                previous.__delete().await?;
            }
            return remember_removal(K::Shadow::SOURCE, announced.key, announced_version).await;
        }
    };

    let mut row = row;
    K::before_sync(&mut row, previous.as_ref());
    forget_removal(K::Shadow::SOURCE, announced.key).await?;
    match previous {
        Some(previous) => K::Shadow::__replace(previous, row).await,
        None => row.__insert().await,
    }
}

fn row<S: Shadow>(key: i64, mut attributes: Map<String, Value>) -> laravel::Result<S> {
    attributes.insert(S::META.key.name().to_owned(), Value::from(key));

    Ok(serde_json::from_value(Value::Object(attributes))?)
}

#[derive(db::FromRow)]
struct Removal {
    removed_version: Option<i64>,
}

async fn removed_version(source: &str, key: i64) -> laravel::Result<Option<i64>> {
    let removals: Vec<Removal> = db::table(REMOVALS)
        .select(["removed_version"])
        .filter(col("source").eq(source) & col("source_key").eq(key))
        .get()
        .await?;

    Ok(removals.into_iter().next().and_then(|removal| removal.removed_version))
}

async fn remember_removal(source: &str, key: i64, version: Option<i64>) -> laravel::Result<()> {
    forget_removal(source, key).await?;
    db::table(REMOVALS)
        .insert([values! {
            source: source,
            source_key: key,
            removed_version: version,
            removed_at: laravel::now().timestamp(),
        }])
        .await?;

    Ok(())
}

async fn forget_removal(source: &str, key: i64) -> laravel::Result<()> {
    db::table(REMOVALS)
        .filter(col("source").eq(source) & col("source_key").eq(key))
        .delete()
        .await?;

    Ok(())
}

// the sources of `shadows:want`, grouped by the service that owns them
pub(crate) fn owners(kept: &[Kept], sources: &[String]) -> BTreeMap<&'static str, Vec<String>> {
    let mut owners: BTreeMap<&'static str, Vec<String>> = BTreeMap::new();
    for kept in kept {
        if sources.is_empty() || sources.iter().any(|source| source == kept.source) {
            owners.entry(kept.service).or_default().push(kept.source.to_owned());
        }
    }

    owners
}

pub(crate) async fn want(owner: &str, sources: Vec<String>, keeper: &str) -> laravel::Result<()> {
    let wanted = Wanted {
        sources,
        keeper: keeper.to_owned(),
    };

    emit::emit_on("default", WANTED, serde_json::to_value(wanted)?, vec![owner.to_owned()]).await
}
