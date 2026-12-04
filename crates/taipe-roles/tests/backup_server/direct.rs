use std::collections::VecDeque;
use taipe_core::clock::Instant;

use taipe_roles::backup::{Answer, Channel};
use taipe_roles::ingest::backup::{BackupError, Request, Service, Stored};

/// A channel whose calls the ingest worker's `service` answers as they are
/// made.
pub struct Direct<'s> {
    pub service: &'s mut dyn Service,
    answers: VecDeque<Answer>,
}

impl<'s> Direct<'s> {
    pub fn new(service: &'s mut dyn Service) -> Self {
        Self {
            service,
            answers: VecDeque::new(),
        }
    }
}

impl Channel for Direct<'_> {
    fn call(&mut self, request: Request) -> Result<(), taipe_ipc::Error> {
        let answer = match request {
            Request::Store(store) => Answer::Store(Ok(self.service.store(store))),
            Request::Finish(finish) => Answer::Finish(Ok(self.service.finish(finish))),
            Request::Train(train) => Answer::Train(Ok(self.service.train(train))),
        };
        self.answers.push_back(answer);
        Ok(())
    }

    fn answer(&mut self, _: Instant) -> Option<Answer> {
        self.answers.pop_front()
    }
}

/// Returns a store's answer from `answer`; panics if `answer` is not a
/// store's.
pub fn of_store(answer: Answer) -> Result<Result<Stored, BackupError>, taipe_ipc::Error> {
    match answer {
        Answer::Store(answer) => answer,
        other => panic!("{other:?} answers no store"),
    }
}

/// Returns a finish's answer from `answer`; panics if `answer` is not a
/// finish's.
pub fn of_finish(answer: Answer) -> Result<Result<(), BackupError>, taipe_ipc::Error> {
    match answer {
        Answer::Finish(answer) => answer,
        other => panic!("{other:?} answers no finish"),
    }
}
