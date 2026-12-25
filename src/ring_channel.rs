use ringbuf::{
    HeapCons, HeapProd, HeapRb,
    traits::{Consumer, Observer, Producer, Split},
};
use std::sync::{
    Arc, Condvar, Mutex,
    atomic::{AtomicBool, Ordering},
};

struct Shared {
    done: AtomicBool,
    /// The consumer is dropped: nothing takes an item any more.
    closed: AtomicBool,
    consumer_waiting: AtomicBool,
    producer_waiting: AtomicBool,
    condvar: Condvar,
    mu: Mutex<()>,
}

pub struct RingProducer<T> {
    prod: HeapProd<T>,
    shared: Arc<Shared>,
}

pub struct RingConsumer<T> {
    cons: HeapCons<T>,
    shared: Arc<Shared>,
}

impl<T> RingProducer<T> {
    /// The consumer is dropped, so more work for it has no use.
    pub fn is_closed(&self) -> bool {
        self.shared.closed.load(Ordering::Acquire)
    }

    /// Blocking push. Blocks until space is available. Returns `false`, and
    /// drops the item, when the consumer is dropped.
    #[must_use]
    pub fn push(&mut self, item: T) -> bool {
        let mut item = item;
        loop {
            if self.is_closed() {
                return false;
            }
            match self.prod.try_push(item) {
                Ok(()) => {
                    if self.shared.consumer_waiting.load(Ordering::Acquire) {
                        let _guard = self.shared.mu.lock().unwrap();
                        self.shared.condvar.notify_one();
                    }
                    return true;
                }
                Err(rejected) => {
                    item = rejected;
                    for _ in 0..32 {
                        std::hint::spin_loop();
                        if !self.prod.is_full() {
                            break;
                        }
                    }
                    if !self.prod.is_full() {
                        continue;
                    }
                    let guard = self.shared.mu.lock().unwrap();
                    if self.prod.is_full() && !self.is_closed() {
                        self.shared.producer_waiting.store(true, Ordering::Release);
                        // The consumer can wait already: it saw no waiter while this side was
                        // between its check and the store above. Wake it, or both wait.
                        self.shared.condvar.notify_one();
                        drop(self.shared.condvar.wait(guard));
                        self.shared.producer_waiting.store(false, Ordering::Relaxed);
                    }
                }
            }
        }
    }
}

impl<T> Drop for RingProducer<T> {
    fn drop(&mut self) {
        self.shared.done.store(true, Ordering::Release);
        let _guard = self.shared.mu.lock().unwrap();
        self.shared.condvar.notify_one();
    }
}

/// Without this drop, a producer that waits for space in a full ring waits forever.
impl<T> Drop for RingConsumer<T> {
    fn drop(&mut self) {
        self.shared.closed.store(true, Ordering::Release);
        let _guard = self.shared.mu.lock().unwrap();
        self.shared.condvar.notify_one();
    }
}

impl<T> RingConsumer<T> {
    /// Blocking pop. Returns `None` when the producer is dropped and the buffer is empty (EOF).
    pub fn pop(&mut self) -> Option<T> {
        loop {
            if let Some(item) = self.cons.try_pop() {
                if self.shared.producer_waiting.load(Ordering::Acquire) {
                    let _guard = self.shared.mu.lock().unwrap();
                    self.shared.condvar.notify_one();
                }
                return Some(item);
            }
            if self.shared.done.load(Ordering::Acquire) {
                return self.cons.try_pop();
            }
            for _ in 0..32 {
                std::hint::spin_loop();
                if !self.cons.is_empty() || self.shared.done.load(Ordering::Relaxed) {
                    break;
                }
            }
            if !self.cons.is_empty() {
                continue;
            }
            let guard = self.shared.mu.lock().unwrap();
            if self.cons.is_empty() && !self.shared.done.load(Ordering::Acquire) {
                self.shared.consumer_waiting.store(true, Ordering::Release);
                // The producer can wait already: it saw no waiter while this side was
                // between its check and the store above. Wake it, or both wait.
                self.shared.condvar.notify_one();
                drop(self.shared.condvar.wait(guard));
                self.shared.consumer_waiting.store(false, Ordering::Relaxed);
            }
        }
    }
}

pub fn ring_channel<T>(capacity: usize) -> (RingConsumer<T>, RingProducer<T>) {
    let rb = HeapRb::<T>::new(capacity);
    let (prod, cons) = rb.split();
    let shared = Arc::new(Shared {
        done: AtomicBool::new(false),
        closed: AtomicBool::new(false),
        consumer_waiting: AtomicBool::new(false),
        producer_waiting: AtomicBool::new(false),
        condvar: Condvar::new(),
        mu: Mutex::new(()),
    });
    (
        RingConsumer {
            cons,
            shared: shared.clone(),
        },
        RingProducer { prod, shared },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// With room for one item, each side sleeps all the time. So a wakeup that
    /// is lost between a check and a wait shows as a hang.
    #[test]
    fn a_ring_that_is_always_full_or_empty_does_not_hang() {
        let (tx, rx) = std::sync::mpsc::channel();
        for _ in 0..4 {
            let tx = tx.clone();
            std::thread::spawn(move || {
                let (mut cons, mut prod) = ring_channel::<u32>(1);
                std::thread::spawn(move || (0..500_000).all(|n| prod.push(n)));
                for n in 0..500_000 {
                    assert_eq!(cons.pop(), Some(n));
                }
                assert_eq!(cons.pop(), None);
                tx.send(()).unwrap();
            });
        }
        for _ in 0..4 {
            rx.recv_timeout(Duration::from_secs(120))
                .expect("both sides wait");
        }
    }

    #[test]
    fn a_push_into_a_full_ring_ends_when_the_consumer_is_dropped() {
        let (cons, mut prod) = ring_channel::<u32>(1);
        assert!(prod.push(1));
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || tx.send(prod.push(2)));
        while !cons.shared.producer_waiting.load(Ordering::Acquire) {
            std::thread::yield_now();
        }
        // The producer sets the flag under the lock, and `wait` releases it.
        drop(cons.shared.mu.lock().unwrap());
        drop(cons);
        let pushed = rx.recv_timeout(Duration::from_secs(60));
        assert_eq!(pushed, Ok(false));
    }
}
