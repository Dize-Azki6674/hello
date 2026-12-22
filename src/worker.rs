use std::sync::{Arc, mpsc, Mutex};
use std::thread;

use crate::Message;

pub trait FnBox<T> {
    fn call_box(self: Box<Self>) -> T;
}

impl<T, F: FnOnce() -> T> FnBox<T> for F {
    fn call_box(self: Box<Self>) -> T {
        (*self)()
    }
}

pub type Job<T> = Box<dyn FnBox<T> + Send + 'static>;

pub struct JobReceiver<T> (Arc<Mutex<mpsc::Receiver<Message<Job<T>>>>>);

impl <T> JobReceiver<T> {
    pub fn new(receiver: mpsc::Receiver<Message<Job<T>>>) -> JobReceiver<T> {
        JobReceiver(Arc::new(Mutex::new(receiver)))
    }

    pub fn unwrap(&self) -> Message<Job<T>> {
        self.0.lock().unwrap().recv().unwrap()
    }
}

impl<T> Clone for JobReceiver<T> {
    fn clone(&self) -> Self {
        JobReceiver(Arc::clone(&self.0))
    }
}

pub struct Worker {
    pub id: usize,
    pub thread: Option<thread::JoinHandle<()>>,
}

impl Worker {
    /// スレッドを作成する
    /// スレッドはメッセージを待機
    pub fn new<T: Send + 'static>(
        id: usize,
        receiver: JobReceiver<T>,
        sender: mpsc::Sender<Message<T>>
    ) -> Worker {
        let thread = thread::spawn(move || {
            while Self::handle_message(&receiver, &sender).is_some() {}
        });

        Worker { id, thread: Some(thread) }
    }

    fn handle_message<T: Send> (
        receiver: &JobReceiver<T>,
        sender: &mpsc::Sender<Message<T>>
    ) -> Option<()> {
        // 送られたジョブが原因でここでパニックが起こることは無い
        let message = receiver.unwrap();

        if message.is_terminate() {
            return None;
        }
        
        let result = message.unwrap().call_box();
        sender.send(Message::Some(result)).unwrap();

        Some(())
    }
}