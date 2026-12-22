use std::sync::mpsc;
use std::thread;

use crate::message::Message;

// コレクタは受信機とデータを持つべき
pub struct Collector<T> {
    res_sender: mpsc::Sender<Message<T>>,
    rec_receiver: mpsc::Receiver<Vec<T>>,
    thread: Option<thread::JoinHandle<()>>
}

impl<T: Send + 'static> Collector<T> {
    pub fn new() -> (mpsc::Sender<Message<T>> ,Collector<T>) {
        let mut records = Vec::new();
        let (rec_sender, rec_receiver) = mpsc::channel();
        let (res_sender, res_receiver) = mpsc::channel();

        let thread = thread::spawn(move || {
            while let Message::Some(record) = res_receiver.recv().unwrap() {
                records.push(record);
            }
            rec_sender.send(records).unwrap();
        });

        (
            res_sender.clone(),
            Collector {
                res_sender,
                rec_receiver,
                thread: Some(thread)
            }
        )
    }
}

impl<T> Collector<T> {
    pub fn terminate(&mut self) -> Vec<T> {
        println!("Collecting results...");
        self.res_sender.send(Message::Terminate).unwrap();

        let records = self.rec_receiver.recv().unwrap();

        println!("Shutting down collector channel...");
        if let Some(thread) = self.thread.take() {
            thread.join().unwrap();
        }

        records
    }
}