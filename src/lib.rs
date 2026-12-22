pub mod message;
mod collector;
mod worker;

use std::{sync::mpsc};

use worker::{Job, JobReceiver, Worker};
use message::Message;
use collector::Collector;

// スレッドプールは Worker の集合 + 送信機 + コレクタになるべき
pub struct ThreadPool<T: Send> {
    workers: Vec<Worker>,
    collector: Collector<T>,
    job_sender: mpsc::Sender<Message<Job<T>>>,
}

impl<T: Send + 'static> ThreadPool<T> {
    /// 新しい ThreadPool を作成する
    /// 
    /// size: プールのスレッド数
    /// 
    /// # Panics
    /// 
    /// size == 0 で `new` 関数はパニックする
    pub fn new(size: usize) -> ThreadPool<T> {
        assert_ne!(size, 0, "Number of threads must be larger than 0");

        let (job_sender, job_receiver) = mpsc::channel();
        let (res_sender, collector) = Collector::new();

        let job_receiver = JobReceiver::new(job_receiver);

        let mut workers = Vec::with_capacity(size);

        for id in 0..size {
            workers.push(Worker::new(
                id,
                JobReceiver::clone(&job_receiver),
                res_sender.clone()
            ));
        }

        ThreadPool { workers, job_sender, collector }

    }

    pub fn execute<F>(&self, f: F) -> Result<(), mpsc::SendError<Message<Job<T>>>>
        where F: FnOnce() -> T + Send + 'static
    {
        let job = Box::new(f);
        self.job_sender.send(Message::Some(job))
    }

}

impl <T: Send> ThreadPool<T> {
    pub fn terminate(&mut self) -> Option<Vec<T>> {
        if self.workers.iter().all(|w| w.thread.is_none()) {
            return None;
        }
        println!("Sending terminate message to all workers.");

        for worker in &mut self.workers {
            if let Err(_) = self.job_sender.send(Message::Terminate) {
                println!("Worker {} has already left for some reason", worker.id);
            }
        }

        println!("Shutting down all workers...");
        
        for worker in &mut self.workers {
            println!("Shutting down worker {}...", worker.id);

            if let Some(thread) = worker.thread.take() {
                if let Err(_) = thread.join() {
                    println!("Worker {} had left by crash!", worker.id)
                };
            }
        }

        Some(self.collector.terminate())
    }
}

impl<T: Send> Drop for ThreadPool<T> {
    fn drop(&mut self) {
        self.terminate();
    }
}