use std::collections::BTreeMap;
use std::future::IntoFuture;
use std::time::Duration;

use futures_util::future::BoxFuture;
use laravel::time::ExactDuration;
use uuid::Uuid;

use crate::rpc::calls::Calls;
use crate::rpc::{Call, Message, RpcInterceptors};

type Ttl<A> = Box<dyn Fn(&A) -> ExactDuration + Send + Sync>;

pub struct PendingCall<M: Message> {
    message: M,
    remember: Option<Remember<M>>,
}

struct Remember<M: Message> {
    key: String,
    ttl: Ttl<M::Answer>,
}

impl<M: Message> PendingCall<M> {
    pub(crate) fn new(message: M) -> Self {
        Self {
            message,
            remember: None,
        }
    }

    #[must_use]
    pub fn remember(self, key: impl Into<String>, ttl: impl Into<ExactDuration>) -> Self {
        let ttl = ttl.into();

        self.remember_until(key, move |_| ttl)
    }

    #[must_use]
    pub fn remember_until<D: Into<ExactDuration>>(
        mut self,
        key: impl Into<String>,
        ttl: impl Fn(&M::Answer) -> D + Send + Sync + 'static,
    ) -> Self {
        self.remember = Some(Remember {
            key: key.into(),
            ttl: Box::new(move |answer| ttl(answer).into()),
        });

        self
    }

    async fn send(self) -> laravel::Result<Option<M::Answer>> {
        self.message.validate().await?;

        let Some(remember) = self.remember else {
            return call(&self.message).await;
        };
        let calls = laravel::resolve::<Calls>().await?;
        if let Some(answer) = calls.remembered(&remember.key).await? {
            return Ok(Some(serde_json::from_str(&answer)?));
        }

        let Some(answer) = call(&self.message).await? else {
            return Ok(None);
        };
        let ttl = Duration::from((remember.ttl)(&answer));
        if ttl.is_zero() {
            return Ok(None);
        }
        calls
            .remember(&remember.key, serde_json::to_string(&answer)?, ttl)
            .await?;

        Ok(Some(answer))
    }
}

impl<M: Message> IntoFuture for PendingCall<M> {
    type Output = laravel::Result<Option<M::Answer>>;
    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.send())
    }
}

async fn call<M: Message>(message: &M) -> laravel::Result<Option<M::Answer>> {
    let calls = laravel::resolve::<Calls>().await?;
    let mut call = Call {
        service: M::SERVICE.to_owned(),
        message: M::NAME.to_owned(),
        version: M::VERSION,
        payload: serde_json::to_value(message)?,
        headers: BTreeMap::from([("call-id".to_owned(), Uuid::new_v4().to_string())]),
    };

    for interceptor in laravel::resolve::<RpcInterceptors>().await?.list() {
        interceptor.outgoing(&mut call);
    }
    let answer = match calls.fake() {
        Some(fake) => fake.answer(&call)?,
        None => calls.transport().await?.invoke(&call).await?,
    };

    Ok(answer.map(serde_json::from_value).transpose()?)
}
