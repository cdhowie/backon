use core::future::{Ready, ready};
use core::ops::ControlFlow;
use core::pin::Pin;
use core::task::{Context, Poll, ready};
use core::time::Duration;

use crate::Backoff;

pub(crate) fn always_retry<E>(_: &E) -> bool {
    true
}

pub(crate) fn noop_notify<E>(_: &E, _: Duration) {}

pub(crate) fn identity_adjust<E>(_: &E, dur: Option<Duration>) -> Option<Duration> {
    dur
}

pub(crate) fn always_retry_async<E>(_: &E) -> Ready<bool> {
    ready(true)
}

pub(crate) fn noop_notify_async<E>(_: &E, _: Duration) -> Ready<()> {
    ready(())
}

pub(crate) fn identity_adjust_async<E>(_: &E, dur: Option<Duration>) -> Ready<Option<Duration>> {
    ready(dur)
}

/// Shared configuration for retry executors.
pub(crate) struct RetryConfig<B, Sleep, RetryFn, NotifyFn, AdjustFn> {
    pub(crate) backoff: B,
    pub(crate) sleep: Sleep,
    pub(crate) retryable: RetryFn,
    pub(crate) notify: NotifyFn,
    pub(crate) adjust: AdjustFn,
}

impl<B, Sleep, RetryFn, NotifyFn, AdjustFn> RetryConfig<B, Sleep, RetryFn, NotifyFn, AdjustFn> {
    pub(crate) fn new(
        backoff: B,
        sleep: Sleep,
        retryable: RetryFn,
        notify: NotifyFn,
        adjust: AdjustFn,
    ) -> Self {
        RetryConfig {
            backoff,
            sleep,
            retryable,
            notify,
            adjust,
        }
    }

    pub(crate) fn with_sleep<S>(self, sleep: S) -> RetryConfig<B, S, RetryFn, NotifyFn, AdjustFn> {
        RetryConfig {
            backoff: self.backoff,
            sleep,
            retryable: self.retryable,
            notify: self.notify,
            adjust: self.adjust,
        }
    }

    pub(crate) fn with_retryable<R>(
        self,
        retryable: R,
    ) -> RetryConfig<B, Sleep, R, NotifyFn, AdjustFn> {
        RetryConfig {
            backoff: self.backoff,
            sleep: self.sleep,
            retryable,
            notify: self.notify,
            adjust: self.adjust,
        }
    }

    pub(crate) fn with_notify<N>(self, notify: N) -> RetryConfig<B, Sleep, RetryFn, N, AdjustFn> {
        RetryConfig {
            backoff: self.backoff,
            sleep: self.sleep,
            retryable: self.retryable,
            notify,
            adjust: self.adjust,
        }
    }

    pub(crate) fn with_adjust<A>(self, adjust: A) -> RetryConfig<B, Sleep, RetryFn, NotifyFn, A> {
        RetryConfig {
            backoff: self.backoff,
            sleep: self.sleep,
            retryable: self.retryable,
            notify: self.notify,
            adjust,
        }
    }
}

impl<B, Sleep, RetryFn, NotifyFn, AdjustFn> RetryConfig<B, Sleep, RetryFn, NotifyFn, AdjustFn> {
    pub(crate) fn decide<E>(&mut self, err: &E) -> ControlFlow<(), Duration>
    where
        B: Backoff,
        RetryFn: FnMut(&E) -> bool,
        NotifyFn: FnMut(&E, Duration),
        AdjustFn: FnMut(&E, Option<Duration>) -> Option<Duration>,
    {
        if !(self.retryable)(err) {
            return ControlFlow::Break(());
        }

        let candidate = self.backoff.next();
        match (self.adjust)(err, candidate) {
            Some(dur) => {
                (self.notify)(err, dur);
                ControlFlow::Continue(dur)
            }
            None => ControlFlow::Break(()),
        }
    }

    pub(crate) unsafe fn decide_async<E, RetryFut, NotifyFut, AdjustFut>(
        this: *mut Self,
        err: *const E,
    ) -> Decide<RetryFn, RetryFut, NotifyFn, NotifyFut, AdjustFn, AdjustFut, E, B, Sleep>
    where
        RetryFn: FnMut(&E) -> RetryFut,
        RetryFut: Future<Output = bool>,
        NotifyFn: FnMut(&E, Duration) -> NotifyFut,
        NotifyFut: Future<Output = ()>,
        AdjustFn: FnMut(&E, Option<Duration>) -> AdjustFut,
        AdjustFut: Future<Output = Option<Duration>>,
    {
        Decide {
            state: DecideState::default(),
            error: err,
            config: this,
        }
    }
}

#[derive(Default)]
enum DecideState<RetryFut, NotifyFut, AdjustFut> {
    #[default]
    Idle,
    Retry(RetryFut),
    Notify(NotifyFut, Duration),
    Adjust(AdjustFut),
}

pub(crate) struct Decide<RetryFn, RetryFut, NotifyFn, NotifyFut, AdjustFn, AdjustFut, E, B, Sleep> {
    state: DecideState<RetryFut, NotifyFut, AdjustFut>,

    error: *const E,

    config: *mut RetryConfig<B, Sleep, RetryFn, NotifyFn, AdjustFn>,
}

// Manually impl Send and Sync since pointers don't implement either, based on
// the conceptual references the pointers represent.
unsafe impl<RetryFn, RetryFut, NotifyFn, NotifyFut, AdjustFn, AdjustFut, E, B, Sleep> Send
    for Decide<RetryFn, RetryFut, NotifyFn, NotifyFut, AdjustFn, AdjustFut, E, B, Sleep>
where
    DecideState<RetryFut, NotifyFut, AdjustFut>: Send,
    for<'a> &'a E: Send,
    for<'a> &'a mut RetryConfig<B, Sleep, RetryFn, NotifyFn, AdjustFn>: Send,
{
}

unsafe impl<RetryFn, RetryFut, NotifyFn, NotifyFut, AdjustFn, AdjustFut, E, B, Sleep> Sync
    for Decide<RetryFn, RetryFut, NotifyFn, NotifyFut, AdjustFn, AdjustFut, E, B, Sleep>
where
    DecideState<RetryFut, NotifyFut, AdjustFut>: Sync,
    for<'a> &'a E: Sync,
    for<'a> &'a mut RetryConfig<B, Sleep, RetryFn, NotifyFn, AdjustFn>: Sync,
{
}

impl<RetryFn, RetryFut, NotifyFn, NotifyFut, AdjustFn, AdjustFut, E, B, Sleep> Future
    for Decide<RetryFn, RetryFut, NotifyFn, NotifyFut, AdjustFn, AdjustFut, E, B, Sleep>
where
    RetryFn: FnMut(&E) -> RetryFut,
    RetryFut: Future<Output = bool>,
    NotifyFn: FnMut(&E, Duration) -> NotifyFut,
    NotifyFut: Future<Output = ()>,
    AdjustFn: FnMut(&E, Option<Duration>) -> AdjustFut,
    AdjustFut: Future<Output = Option<Duration>>,
    B: Backoff,
{
    type Output = ControlFlow<(), Duration>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = unsafe { self.get_unchecked_mut() };

        let error = unsafe { &*this.error };
        let config = unsafe { &mut *this.config };

        loop {
            match &mut this.state {
                DecideState::Idle => {
                    this.state = DecideState::Retry((config.retryable)(error));
                }

                DecideState::Retry(fut) => {
                    let mut fut = unsafe { Pin::new_unchecked(fut) };

                    let retryable = ready!(fut.as_mut().poll(cx));

                    if !retryable {
                        return Poll::Ready(ControlFlow::Break(()));
                    }

                    this.state = DecideState::Adjust((config.adjust)(error, config.backoff.next()));
                }

                DecideState::Adjust(fut) => {
                    let mut fut = unsafe { Pin::new_unchecked(fut) };

                    match ready!(fut.as_mut().poll(cx)) {
                        None => return Poll::Ready(ControlFlow::Break(())),
                        Some(dur) => {
                            this.state = DecideState::Notify((config.notify)(error, dur), dur)
                        }
                    };
                }

                DecideState::Notify(fut, dur) => {
                    let mut fut = unsafe { Pin::new_unchecked(fut) };

                    ready!(fut.as_mut().poll(cx));

                    return Poll::Ready(ControlFlow::Continue(*dur));
                }
            }
        }
    }
}
