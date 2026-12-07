use laravel::config::Section;
use laravel::console::{Console, command};

use crate::Microservice;
use crate::shadow;

/// Ask the owners of the copies this service keeps to send their rows again.
#[command("shadows:want")]
pub async fn shadows_want(
    /// Only these sources, such as `users`; every copy the service keeps when left out.
    #[arg(long, value_delimiter = ',')]
    sources: Vec<String>,
    microservice: Section<Microservice>,
    console: &mut Console,
) -> laravel::Result<u8> {
    let owners = shadow::owners(microservice.kept(), &sources);
    if owners.is_empty() {
        console.error(format!("{} keeps no such copy", microservice.name));
        return Ok(1);
    }
    for (owner, sources) in owners {
        console.info(format!("{owner} is asked for {}.", sources.join(", ")));
        shadow::want(owner, sources, &microservice.name).await?;
    }

    Ok(0)
}

/// Send every row of a source again, to the services that keep its copy.
#[command("shadows:announce")]
pub async fn shadows_announce(
    /// The source, such as `users`.
    source: String,
    /// Only these services, such as `notifications`; every keeper when left out.
    #[arg(long, value_delimiter = ',')]
    keepers: Vec<String>,
    microservice: Section<Microservice>,
    console: &mut Console,
) -> laravel::Result<u8> {
    let Some(announced) = shadow::sources(&microservice)
        .into_iter()
        .find(|announced| announced.source == source)
    else {
        console.error(format!("{} announces no source named `{source}`", microservice.name));
        return Ok(1);
    };

    let rows = (announced.announce_all)(keepers).await?;
    console.success(format!("{rows} rows of `{source}` announced."));

    Ok(0)
}
