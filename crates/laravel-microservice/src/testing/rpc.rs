use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use laravel::container::Inject;
use serde_json::Value;

use crate::rpc::calls::Calls;
use crate::rpc::{Call, Message, Unavailable};

type Respond = Arc<dyn Fn(&Call) -> laravel::Result<Option<Value>> + Send + Sync>;

type Callback<M> = Arc<dyn Fn(&M) -> FakeAnswer<M> + Send + Sync>;

pub async fn fake() -> RpcFake {
    let calls = laravel::resolve::<Calls>()
        .await
        .expect("rpc::fake() needs MicroserviceServiceProvider among the application's providers");
    let fake = Arc::new(FakeCalls::default());
    calls.push_fake(Arc::clone(&fake));

    RpcFake { calls, fake }
}

pub fn sequence<M: Message>() -> Sequence<M> {
    Sequence {
        answers: VecDeque::new(),
        when_empty: None,
    }
}

pub fn unavailable<M: Message>() -> FakeAnswer<M> {
    FakeAnswer(Kind::Unavailable)
}

pub struct RpcFake {
    calls: Inject<Calls>,
    fake: Arc<FakeCalls>,
}

impl RpcFake {
    pub fn answer<M: Message>(&self, answer: impl Into<FakeAnswer<M>>) -> &Self {
        let answer = answer.into();
        let respond: Respond = Arc::new(move |call| {
            let message: M = serde_json::from_value(call.payload.clone())?;

            answer.respond(call, &message)
        });
        lock(&self.fake.answers).insert(key::<M>(), respond);

        self
    }

    pub fn sent(&self) -> Vec<Call> {
        lock(&self.fake.sent).clone()
    }

    #[track_caller]
    pub fn assert_sent<M: Message>(&self, matches: impl Fn(&M) -> bool) {
        let sent = self.sent();

        assert!(
            any_sent(&sent, matches),
            "no matching {} {} call was sent; sent: {sent:?}",
            M::SERVICE,
            M::NAME
        );
    }

    #[track_caller]
    pub fn assert_not_sent<M: Message>(&self, matches: impl Fn(&M) -> bool) {
        let sent = self.sent();

        assert!(
            !any_sent(&sent, matches),
            "a matching {} {} call was sent; sent: {sent:?}",
            M::SERVICE,
            M::NAME
        );
    }

    #[track_caller]
    pub fn assert_sent_count(&self, count: usize) {
        let sent = self.sent();

        assert_eq!(sent.len(), count, "{count} calls should have been sent; sent: {sent:?}");
    }

    #[track_caller]
    pub fn assert_nothing_sent(&self) {
        let sent = self.sent();

        assert!(sent.is_empty(), "no call should have been sent; sent: {sent:?}");
    }
}

impl Drop for RpcFake {
    fn drop(&mut self) {
        self.calls.remove_fake(&self.fake);

        let strays = lock(&self.fake.strays);
        if !strays.is_empty() && !std::thread::panicking() {
            panic!("calls without a fake answer: {}", strays.join("; "));
        }
    }
}

// What a fake answers to a message: an answer, a function of the message, a sequence, or an
// unavailable service...
pub struct FakeAnswer<M: Message>(Kind<M>);

enum Kind<M: Message> {
    Answer(Option<Value>),
    Unavailable,
    Callback(Callback<M>),
    Sequence(Arc<Mutex<Sequence<M>>>),
}

impl<M: Message> Clone for FakeAnswer<M> {
    fn clone(&self) -> Self {
        Self(match &self.0 {
            Kind::Answer(answer) => Kind::Answer(answer.clone()),
            Kind::Unavailable => Kind::Unavailable,
            Kind::Callback(respond) => Kind::Callback(Arc::clone(respond)),
            Kind::Sequence(sequence) => Kind::Sequence(Arc::clone(sequence)),
        })
    }
}

impl<M: Message> FakeAnswer<M> {
    fn respond(&self, call: &Call, message: &M) -> laravel::Result<Option<Value>> {
        match &self.0 {
            Kind::Answer(answer) => Ok(answer.clone()),
            Kind::Unavailable => Err(Unavailable {
                service: call.service.clone(),
                message: call.message.clone(),
                reason: "faked".to_owned(),
            }
            .into()),
            Kind::Callback(respond) => respond(message).respond(call, message),
            Kind::Sequence(sequence) => {
                let next = {
                    let mut sequence = lock(sequence);
                    sequence.answers.pop_front().or_else(|| sequence.when_empty.clone())
                };

                match next {
                    Some(answer) => answer.respond(call, message),
                    None => Err(laravel::Error::msg(format!(
                        "the fake sequence for {} {} has no answers left: push more, or give one to `when_empty`",
                        call.service, call.message
                    ))),
                }
            }
        }
    }
}

impl<M: Message> From<Option<M::Answer>> for FakeAnswer<M> {
    fn from(answer: Option<M::Answer>) -> Self {
        let answer = answer.map(|answer| serde_json::to_value(answer).expect("a fake answer serializes to JSON"));

        Self(Kind::Answer(answer))
    }
}

impl<M: Message> From<Sequence<M>> for FakeAnswer<M> {
    fn from(sequence: Sequence<M>) -> Self {
        Self(Kind::Sequence(Arc::new(Mutex::new(sequence))))
    }
}

impl<M, F, R> From<F> for FakeAnswer<M>
where
    M: Message,
    F: Fn(&M) -> R + Send + Sync + 'static,
    R: Into<FakeAnswer<M>>,
{
    fn from(respond: F) -> Self {
        Self(Kind::Callback(Arc::new(move |message| respond(message).into())))
    }
}

// Answers given one per call, in order...
pub struct Sequence<M: Message> {
    answers: VecDeque<FakeAnswer<M>>,
    when_empty: Option<FakeAnswer<M>>,
}

impl<M: Message> Sequence<M> {
    #[must_use]
    pub fn push(mut self, answer: impl Into<FakeAnswer<M>>) -> Self {
        self.answers.push_back(answer.into());

        self
    }

    #[must_use]
    pub fn when_empty(mut self, answer: impl Into<FakeAnswer<M>>) -> Self {
        self.when_empty = Some(answer.into());

        self
    }
}

#[derive(Default)]
pub(crate) struct FakeCalls {
    answers: Mutex<HashMap<(String, String, u32), Respond>>,
    sent: Mutex<Vec<Call>>,
    strays: Mutex<Vec<String>>,
}

impl FakeCalls {
    pub(crate) fn answer(&self, call: &Call) -> laravel::Result<Option<Value>> {
        lock(&self.sent).push(call.clone());

        let key = (call.service.clone(), call.message.clone(), call.version);
        let respond = lock(&self.answers).get(&key).cloned();
        if let Some(respond) = respond {
            return respond(call);
        }

        let stray = format!(
            "{} {} version {} with {}",
            call.service, call.message, call.version, call.payload
        );
        lock(&self.strays).push(stray.clone());

        Err(laravel::Error::msg(format!("no fake answer for {stray}")))
    }
}

fn any_sent<M: Message>(sent: &[Call], matches: impl Fn(&M) -> bool) -> bool {
    sent.iter()
        .filter(|call| (call.service.as_str(), call.message.as_str(), call.version) == key_of::<M>())
        .filter_map(|call| serde_json::from_value::<M>(call.payload.clone()).ok())
        .any(|message| matches(&message))
}

fn key<M: Message>() -> (String, String, u32) {
    (M::SERVICE.to_owned(), M::NAME.to_owned(), M::VERSION)
}

fn key_of<M: Message>() -> (&'static str, &'static str, u32) {
    (M::SERVICE, M::NAME, M::VERSION)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
