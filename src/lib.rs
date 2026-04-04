pub mod bounded_queue;

pub use bounded_queue::MpmcQueue;
pub use bounded_queue::lib::BoundedQueue;

#[cfg(test)]
mod tests {
    use crate::bounded_queue::MpmcQueue;
    use crate::bounded_queue::benchmark::benchmark;
    use crate::bounded_queue::lib::BoundedQueue;

    use std::sync::Arc;
    use std::thread;

    #[test]
    fn test_single_thread_push_pop() {
        let q = MpmcQueue::new(10);

        q.push(1);
        q.push(2);
        q.push(3);

        assert_eq!(q.pop(), 1);
        assert_eq!(q.pop(), 2);
        assert_eq!(q.pop(), 3);
    }

    #[test]
    fn test_try_push_try_pop() {
        let q = MpmcQueue::new(2);

        assert!(q.try_pop().is_none());

        assert!(q.try_push(1).is_ok());
        assert!(q.try_push(2).is_ok());

        assert!(q.try_push(3).is_err()); 

        assert_eq!(q.try_pop(), Some(1));
        assert_eq!(q.try_pop(), Some(2));
        assert_eq!(q.try_pop(), None);
    }
    #[test]
    fn test_mpmc_contention() {
        let q = Arc::new(MpmcQueue::new(100));
        let num_threads = 4;
        let items_per_thread = 1000;

        let mut handles = vec![];

        for i in 0..num_threads {
            let q = Arc::clone(&q);
            handles.push(thread::spawn(move || {
                for j in 0..items_per_thread {
                    q.push(i * items_per_thread + j);
                }
            }));
        }

        let results = Arc::new(std::sync::Mutex::new(Vec::new()));

        for _ in 0..num_threads {
            let q = Arc::clone(&q);
            let results = Arc::clone(&results);

            handles.push(thread::spawn(move || {
                for _ in 0..items_per_thread {
                    let val = q.pop();
                    results.lock().unwrap().push(val);
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        let results = results.lock().unwrap();

        assert_eq!(results.len(), num_threads * items_per_thread);

        let mut sorted = results.clone();
        sorted.sort();
        sorted.dedup();

        assert_eq!(sorted.len(), num_threads * items_per_thread);
    }

    #[test]
    fn test_blocking_behavior() {
        let q = Arc::new(MpmcQueue::new(1));

        let q1 = Arc::clone(&q);
        let producer = thread::spawn(move || {
            q1.push(1);
            q1.push(2);
        });

        let q2 = Arc::clone(&q);
        let consumer = thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(50));
            assert_eq!(q2.pop(), 1);
            assert_eq!(q2.pop(), 2);
        });

        producer.join().unwrap();
        consumer.join().unwrap();
    }
    #[test]
    fn stress_test() {
        let q = Arc::new(MpmcQueue::new(64));
        let num_threads = 8;
        let ops = 5000;

        let mut handles = vec![];

        for _ in 0..num_threads {
            let q = Arc::clone(&q);
            handles.push(thread::spawn(move || {
                for i in 0..ops {
                    q.push(i);
                    let _ = q.pop();
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }
    }
    #[test]
    #[ignore = "benchmark test; run explicitly with `cargo test -- --ignored --nocapture`"]
    fn run_benchmarks() {
        let thread_counts = [1, 2, 4, 8, 16];
        let capacities = [64, 256, 1024];
        let ops = 10_000;

        for &cap in &capacities {
            for &t in &thread_counts {
                benchmark(t, t, cap, ops);
            }
        }

        benchmark(8, 2, 256, ops);
        benchmark(2, 8, 256, ops);
    }
}
