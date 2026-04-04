use std::sync::Arc;
use std::thread;
use std::time::Instant;

use crate::bounded_queue::MpmcQueue;
use crate::bounded_queue::lib::BoundedQueue;

pub fn benchmark(producers: usize, consumers: usize, capacity: usize, ops: usize) {
    let q = MpmcQueue::new(capacity);
    let q = Arc::new(q);

    let total_items = producers * ops;
    let base_consume = total_items / consumers;
    let remainder = total_items % consumers;

    let start = Instant::now();
    let mut handles = vec![];

    for _ in 0..producers {
        let q = Arc::clone(&q);
        handles.push(thread::spawn(move || {
            for i in 0..ops {
                q.push(i);
            }
        }));
    }

    for c in 0..consumers {
        let q = Arc::clone(&q);
        let consume_count = base_consume + usize::from(c < remainder);
        handles.push(thread::spawn(move || {
            for _ in 0..consume_count {
                q.pop();
            }
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    let duration = start.elapsed();
    let total_ops = ops * (producers + consumers);

    println!(
        "P={} C={} cap={} → {:.2} ops/sec",
        producers,
        consumers,
        capacity,
        total_ops as f64 / duration.as_secs_f64()
    );
}

pub fn run_all_benchmarks() {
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
