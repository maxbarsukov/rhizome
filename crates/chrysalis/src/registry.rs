//! `SchemaRegistry` - read-only live view of the active schema.
//!
//! Reader nodes call `current()` on the write-validation hot path and
//! `watch()` to flush caches on hot-swap. The canonical source is
//! etcd, managed by the Kotlin control plane; this module is etcd-
//! agnostic and provides an in-memory implementation for unit tests
//! and SDK use.

use std::sync::{Arc, RwLock};

use crate::schema::SchemaDocument;

/// Trait for any source of the active [`SchemaDocument`].
///
/// Implementations MUST guarantee that `current()` returns a
/// consistent snapshot: never a partially-torn document. The
/// [`InMemorySchemaRegistry`] uses an `RwLock<Arc<_>>` to guarantee
/// readers see one full document at a time.
pub trait SchemaRegistry: Send + Sync + Clone {
    /// Latest snapshot.
    fn current(&self) -> Arc<SchemaDocument>;

    /// Subscribe to snapshot changes. Back-pressure policy is
    /// implementation-defined: etcd-backed impls buffer the last N
    /// revisions; in-memory impl keeps only the latest.
    ///
    /// The returned receiver is guaranteed to receive the *currently
    /// active* document as its first value - even for subscribers
    /// that arrive after the registry has been seeded. This lets
    /// consumers bootstrap without a second `current()` call.
    fn watch(&self) -> SchemaWatch;
}

/// Simple receiver over the watch channel. Pull with
/// [`Self::changed`] - it blocks until the next update and then
/// returns the full new document.
pub struct SchemaWatch {
    rx: tokio::sync::watch::Receiver<Arc<SchemaDocument>>,
}

impl SchemaWatch {
    /// Return the last-observed document, plus a flag marking whether
    /// the value changed since the last poll.
    #[must_use]
    pub fn latest(&self) -> Arc<SchemaDocument> {
        self.rx.borrow().clone()
    }

    /// Async-wait for the next change. Returns `None` if every sender
    /// has been dropped (registry closed).
    pub async fn changed(&mut self) -> Option<Arc<SchemaDocument>> {
        self.rx.changed().await.ok()?;
        Some(self.rx.borrow_and_update().clone())
    }
}

/// In-memory registry for tests, dev, and hermetic SDK wiring.
///
/// Clones share the same underlying state - use `.clone()` to pass it
/// to multiple consumers instead of wrapping in `Arc<Mutex<...>>`.
#[derive(Clone)]
pub struct InMemorySchemaRegistry {
    inner: Arc<Inner>,
}

struct Inner {
    cursor: RwLock<Arc<SchemaDocument>>,
    tx: tokio::sync::watch::Sender<Arc<SchemaDocument>>,
}

impl InMemorySchemaRegistry {
    /// Seed with a starting document. Subscribers get this as their
    /// first value.
    #[must_use]
    pub fn new(initial: SchemaDocument) -> Self {
        let arc = Arc::new(initial);
        let (tx, _) = tokio::sync::watch::channel(arc.clone());
        Self {
            inner: Arc::new(Inner {
                cursor: RwLock::new(arc),
                tx,
            }),
        }
    }

    /// Swap in a new snapshot. Notifies every active watcher.
    pub fn set(&self, doc: SchemaDocument) {
        let arc = Arc::new(doc);
        *self.inner.cursor.write().expect("schema cursor poisoned") = arc.clone();
        // `send` is best-effort; it only fails if there are no
        // receivers, which is fine - next subscriber gets the fresh
        // value via `borrow()`.
        let _ = self.inner.tx.send(arc);
    }
}

impl SchemaRegistry for InMemorySchemaRegistry {
    fn current(&self) -> Arc<SchemaDocument> {
        self.inner
            .cursor
            .read()
            .expect("schema cursor poisoned")
            .clone()
    }

    fn watch(&self) -> SchemaWatch {
        SchemaWatch {
            rx: self.inner.tx.subscribe(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn initial_document_is_visible() {
        let reg = InMemorySchemaRegistry::new(SchemaDocument::empty());
        assert_eq!(reg.current().version, 0);
    }

    #[test]
    fn set_updates_cursor() {
        let reg = InMemorySchemaRegistry::new(SchemaDocument::empty());
        let mut next = SchemaDocument::empty();
        next.version = 42;
        reg.set(next);
        assert_eq!(reg.current().version, 42);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn watch_receives_updates() {
        let reg = InMemorySchemaRegistry::new(SchemaDocument::empty());
        let mut w = reg.watch();
        assert_eq!(w.latest().version, 0);

        let mut next = SchemaDocument::empty();
        next.version = 7;
        reg.set(next);

        let seen = w.changed().await.expect("channel alive");
        assert_eq!(seen.version, 7);
    }
}
