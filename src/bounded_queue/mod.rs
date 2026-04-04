use std::sync::{Arc, Condvar, Mutex};

use crate::bounded_queue::lib::BoundedQueue;

pub mod benchmark;
pub mod lib;

type Link<T> = Option<Arc<Mutex<Node<T>>>>;

pub struct Node<T> {
    value: T,
    next: Link<T>,
}
impl<T> Node<T> {
    pub fn new(value: T) -> Self {
        Node { value, next: None }
    }
}

pub struct Inner<T> {
    top: Link<T>,
    bottom: Link<T>,
    capacity: usize,
    size: usize,
}

impl<T> Inner<T> {
    pub fn new(capacity: usize) -> Self {
        Inner {
            top: None,
            bottom: None,
            capacity,
            size: 0,
        }
    }
}

pub struct MpmcQueue<T> {
    inner: Arc<Mutex<Inner<T>>>,
    not_full: Condvar,
    not_empty: Condvar,
}

impl<T: Send> BoundedQueue<T> for MpmcQueue<T> {
    fn new(capacity: usize) -> Self {
        MpmcQueue {
            inner: Arc::new(Mutex::new(Inner::new(capacity))),
            not_full: Condvar::new(),
            not_empty: Condvar::new(),
        }
    }
    fn push(&self, item: T) {
        let mut inner = self.inner.lock().unwrap();

        let new_node = Arc::new(Mutex::new(Node::new(item)));

        while inner.size == inner.capacity {
            inner = self.not_full.wait(inner).unwrap();
        }

        if inner.top.is_none() {
            inner.top = Some(new_node.clone());
            inner.bottom = Some(new_node.clone());
        } else {
            (*inner.bottom.as_ref().unwrap().as_ref().lock().unwrap()).next =
                Some(new_node.clone());
            inner.bottom = Some(new_node.clone());
        }

        inner.size += 1;

        self.not_empty.notify_one();
    }

    fn pop(&self) -> T {
        let mut inner = self.inner.lock().unwrap();

        while inner.size == 0 {
            inner = self.not_empty.wait(inner).unwrap();
        }

        let top_node = inner.top.take().unwrap();

        if let Some(bottom) = &inner.bottom {
            if Arc::ptr_eq(bottom, &top_node) {
                inner.bottom = None;
            }
        }

        let node = Arc::try_unwrap(top_node)
            .ok()
            .unwrap()
            .into_inner()
            .unwrap();

        inner.top = node.next;

        if inner.top.is_none() {
            inner.bottom = None;
        }

        inner.size -= 1;

        self.not_full.notify_one();

        node.value
    }

    fn try_push(&self, item: T) -> Result<(), T> {
        let mut inner = self.inner.lock().unwrap();

        if inner.size == inner.capacity {
            return Err(item);
        }

        let new_node = Arc::new(Mutex::new(Node::new(item)));

        if inner.top.is_none() {
            inner.top = Some(new_node.clone());
            inner.bottom = Some(new_node.clone());
        } else {
            (*inner.bottom.as_ref().unwrap().as_ref().lock().unwrap()).next =
                Some(new_node.clone());
            inner.bottom = Some(new_node.clone());
        }

        inner.size += 1;
        self.not_empty.notify_one();
        Ok(())
    }

    fn try_pop(&self) -> Option<T> {
        let mut inner = self.inner.lock().unwrap();

        if inner.size == 0 {
            return None;
        }

        let top_node = inner.top.take().unwrap();

        if let Some(bottom) = &inner.bottom {
            if Arc::ptr_eq(bottom, &top_node) {
                inner.bottom = None;
            }
        }

        let node = Arc::try_unwrap(top_node)
            .ok()
            .unwrap()
            .into_inner()
            .unwrap();

        inner.top = node.next;
        if inner.top.is_none() {
            inner.bottom = None;
        }

        inner.size -= 1;

        self.not_full.notify_one();

        Some(node.value)
    }
}
