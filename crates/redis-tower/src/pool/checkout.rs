use super::{AcquisitionBudget, ConnectionPool, InflightReservation, PoolInner, now_millis};
use crate::{RedisExecutor, TransactionExecutor};
use redis_tower_commands::Unwatch;
use redis_tower_core::{Command, Frame, RedisConnection, RedisError};
use std::sync::atomic::Ordering;
use tokio::sync::MutexGuard;

/// One standalone pool slot reserved for a WATCH/read/EXEC sequence.
///
/// Use [`ConnectionPool::checkout`] to acquire it. Call [`Self::release`] to
/// return the connection. Dropping the guard instead retires the socket.
/// The guard implements both [`RedisExecutor`] and [`TransactionExecutor`].
/// It does not expose the underlying connection for replacement or extraction.
#[must_use = "call release().await to return the connection to the pool"]
pub struct PooledConnection<'a> {
    inner: &'a PoolInner<RedisConnection>,
    slot: MutexGuard<'a, Option<RedisConnection>>,
    reservation: InflightReservation<'a, RedisConnection>,
    released: bool,
}

impl ConnectionPool<RedisConnection> {
    /// Reserve one standalone connection until explicit release or drop.
    ///
    /// Uses the normal dispatch strategy and acquisition timeout. While held,
    /// the connection counts as in flight and pool shutdown waits for it.
    /// Use the guard for every command in the transaction. Re-entering the
    /// pool while holding its last slot can deadlock without a timeout.
    ///
    /// Prefer [`Self::connect_with_factory`] for cancellable work. A guard
    /// dropped without verified release **permanently removes a slot** from
    /// pools built with `connect`, `connect_with_config` or `from_connections`.
    /// Save the transaction result and release before propagating errors.
    /// Pool-wide health checks and credential rotation can wait on this guard.
    ///
    /// ```no_run
    /// # async fn example(pool: &redis_tower::ConnectionPool<redis_tower::RedisConnection>)
    /// #     -> Result<(), redis_tower::RedisError> {
    /// use redis_tower::{Transaction, transaction_with_retries};
    /// use redis_tower::commands::{Get, Set};
    ///
    /// let mut conn = pool.checkout().await?;
    /// // An early return with ? before release would retire the socket.
    /// let result = transaction_with_retries(&mut conn, ["source"], 3, async |conn| {
    ///     let value = conn.execute(Get::new("source")).await?.unwrap_or_default();
    ///     Ok(Transaction::new().push(Set::new("copy", value)))
    /// }).await;
    /// if conn.release().await.is_err() {
    ///     eprintln!("pool slot retired after cleanup failed");
    /// }
    /// result?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn checkout(&self) -> Result<PooledConnection<'_>, RedisError> {
        let budget = AcquisitionBudget::new(self.inner.acquisition_timeout, None);
        let mut reservation = self.next_index(budget).await?;
        let (index, slot) = self.inner.acquire(&mut reservation, budget).await?;
        let mut checkout = PooledConnection {
            inner: &self.inner,
            slot,
            reservation,
            released: false,
        };
        // Keep the guard armed across cancellation and transport failures.
        // A completed PING error (e.g. BUSY) restores protocol alignment,
        // and no caller has used this connection yet. With a factory, the
        // error could instead be from replacement of a broken transport.
        if let Err(error) = self.inner.check_idle(index, checkout.connection()).await {
            checkout.released =
                self.inner.factory.is_none() && matches!(error, RedisError::Redis(_));
            return Err(error);
        }
        Ok(checkout)
    }
}

impl PooledConnection<'_> {
    fn connection(&mut self) -> &mut RedisConnection {
        self.slot.as_mut().expect("checkout holds an occupied slot")
    }

    /// Execute an ordinary command or WATCH on this connection.
    ///
    /// Use [`crate::Transaction`] for MULTI/EXEC. Connection setup, subscriptions,
    /// protocol switches and blocking commands are outside this API's scope.
    /// Custom commands must preserve session settings and return one reply.
    pub async fn execute<C: Command>(&mut self, cmd: C) -> Result<C::Response, RedisError> {
        let frame = cmd.to_frame();
        validate(&frame)?;
        // Send exactly the frame that was checked, even for custom commands.
        let mut replies = self.connection().execute_pipeline(vec![frame]).await?;
        match replies.pop().ok_or(RedisError::ConnectionClosed)? {
            Frame::Error(e) | Frame::BlobError(e) => {
                Err(RedisError::Redis(String::from_utf8_lossy(&e).into_owned()))
            }
            reply => cmd.parse_response(reply),
        }
    }

    /// Clear WATCH and return the connection only after a positive UNWATCH reply.
    ///
    /// An error, cancellation or drop closes the socket. A factory-backed pool
    /// can replace the retired slot on demand. Without a retained factory the
    /// pool loses that slot permanently. Apply a caller timeout if needed.
    /// Cleanup failure says nothing about whether EXEC committed. Do not
    /// retry a transaction solely because release failed.
    pub async fn release(mut self) -> Result<(), RedisError> {
        // RedisConnection takes its transport before sending. Cancelled I/O
        // cannot supply a stale OK here because the transport was dropped.
        self.connection().execute(Unwatch::new()).await?;
        self.reservation
            .slot
            .last_used
            .store(now_millis(), Ordering::Release);
        self.released = true;
        Ok(())
    }
}

impl Drop for PooledConnection<'_> {
    fn drop(&mut self) {
        if !self.released {
            // Keep the slot locked until it is both inactive and empty. Never
            // run socket teardown while holding the synchronous topology lock.
            let retired = {
                let _topology = self.inner.topology_write();
                self.reservation.slot.active.store(false, Ordering::Release);
                self.slot.take()
            };
            drop(retired);
        }
    }
}

impl RedisExecutor for PooledConnection<'_> {
    async fn execute<C: Command>(&mut self, cmd: C) -> Result<C::Response, RedisError> {
        PooledConnection::execute(self, cmd).await
    }
}

impl TransactionExecutor for PooledConnection<'_> {
    async fn execute_transaction(
        &mut self,
        watch_frames: Vec<Frame>,
        command_frames: Vec<Frame>,
    ) -> Result<Option<Vec<Frame>>, RedisError> {
        for frame in watch_frames.iter().chain(&command_frames) {
            validate(frame)?;
        }
        self.connection()
            .execute_transaction(watch_frames, command_frames)
            .await
    }
}

// UNWATCH cannot undo identity, database, protocol or reply-mode changes.
// Inspect the wire command, including raw commands in a transaction body.
fn validate(frame: &Frame) -> Result<(), RedisError> {
    let name = frame
        .as_array()
        .and_then(|a| a.first())
        .and_then(Frame::as_str);
    const SESSION: &[&str] = &[
        "AUTH",
        "CLIENT",
        "HELLO",
        "SELECT",
        "RESET",
        "QUIT",
        "READONLY",
        "READWRITE",
        "ASKING",
        "MONITOR",
        "SYNC",
        "PSYNC",
        "REPLCONF",
        "SUBSCRIBE",
        "PSUBSCRIBE",
        "SSUBSCRIBE",
        "UNSUBSCRIBE",
        "PUNSUBSCRIBE",
        "SUNSUBSCRIBE",
        "MULTI",
        "EXEC",
        "DISCARD",
    ];
    if name.is_none_or(|name| SESSION.iter().any(|s| s.eq_ignore_ascii_case(name))) {
        return Err(RedisError::Redis(
            "unsupported session command on a pooled transaction checkout".into(),
        ));
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod checkout_tests {
    use super::*;
    use crate::PoolConfig;
    use futures::{SinkExt, StreamExt};
    use redis_tower_commands::{Get, Watch};
    use redis_tower_core::RedisStream;
    use redis_tower_protocol::RespCodec;
    use redis_tower_protocol::helpers::{array, bulk};
    use std::time::Duration;
    use tokio::net::UnixStream;
    use tokio_util::codec::Framed;

    fn pair() -> (
        ConnectionPool<RedisConnection>,
        Framed<UnixStream, RespCodec>,
    ) {
        let (client, server) = UnixStream::pair().unwrap();
        let pool = ConnectionPool::from_connections(
            vec![RedisConnection::from_stream(RedisStream::Unix(client))],
            PoolConfig::default().acquisition_timeout(Duration::from_millis(25)),
        )
        .unwrap();
        (pool, Framed::new(server, RespCodec::new()))
    }

    #[tokio::test]
    async fn checkout_excludes_callers_and_unwatches_before_reuse() {
        let (pool, mut peer) = pair();
        let mut lease = pool.checkout().await.unwrap();
        assert_eq!(pool.stats().total_inflight, 1);
        assert_eq!(pool.stats().idle_count, 0);
        assert!(matches!(
            pool.checkout().await,
            Err(RedisError::PoolAcquisitionTimeout { .. })
        ));
        assert!(matches!(
            pool.execute(Get::new("other")).await,
            Err(RedisError::PoolAcquisitionTimeout { .. })
        ));
        let server = async {
            for request in [
                array(vec![bulk("WATCH"), bulk("k")]),
                array(vec![bulk("UNWATCH")]),
            ] {
                assert_eq!(peer.next().await.unwrap().unwrap(), request);
                peer.send(Frame::SimpleString("OK".into())).await.unwrap();
            }
            assert_eq!(
                peer.next().await.unwrap().unwrap(),
                array(vec![bulk("GET"), bulk("k")])
            );
            peer.send(bulk("value")).await.unwrap();
        };
        let client = async {
            lease.execute(Watch::new("k")).await.unwrap();
            lease.release().await.unwrap();
            assert_eq!(pool.stats().idle_count, 1);
            assert_eq!(pool.execute(Get::new("k")).await.unwrap().unwrap(), "value");
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(client, server);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn checkout_with_zero_timeout_does_not_retire_a_fresh_socket() {
        let (client, _peer) = UnixStream::pair().unwrap();
        let pool = ConnectionPool::from_connections(
            vec![RedisConnection::from_stream(RedisStream::Unix(client))],
            PoolConfig::default()
                .acquisition_timeout(Duration::ZERO)
                .health_check_interval(Duration::from_secs(60)),
        )
        .unwrap();
        let lease = pool.checkout().await.unwrap();
        assert_eq!(pool.stats().total_inflight, 1);
        drop(lease);
    }

    #[tokio::test]
    async fn checkout_pings_idle_connections_before_lending() {
        let (client, server) = UnixStream::pair().unwrap();
        let pool = ConnectionPool::from_connections(
            vec![RedisConnection::from_stream(RedisStream::Unix(client))],
            PoolConfig::default().health_check_interval(Duration::from_millis(1)),
        )
        .unwrap();
        pool.inner.connections[0]
            .last_used
            .store(0, Ordering::Release);
        let mut peer = Framed::new(server, RespCodec::new());
        let server = async {
            assert_eq!(
                peer.next().await.unwrap().unwrap(),
                array(vec![bulk("PING")])
            );
            peer.send(Frame::Error("BUSY running a script".into()))
                .await
                .unwrap();
        };
        let (checkout, ()) = tokio::join!(pool.checkout(), server);
        assert!(matches!(checkout, Err(RedisError::Redis(_))));
        assert_eq!(pool.size(), 1);

        // A complete error reply left the transport aligned. Retry the
        // health check on the same socket, this time losing the peer.
        let disconnect = async move {
            assert_eq!(
                peer.next().await.unwrap().unwrap(),
                array(vec![bulk("PING")])
            );
            drop(peer);
        };
        let (checkout, ()) = tokio::join!(pool.checkout(), disconnect);
        assert!(checkout.is_err());
        assert_eq!(pool.size(), 0);
    }

    #[tokio::test]
    async fn checkout_checks_wire_commands_before_dispatch() {
        use redis_tower_commands::RawCommand;

        let (pool, mut peer) = pair();
        let mut lease = pool.checkout().await.unwrap();
        assert!(
            lease
                .execute(RawCommand::new("sELect").arg("2"))
                .await
                .is_err()
        );
        let change = array(vec![bulk("CLIENT"), bulk("REPLY"), bulk("OFF")]);
        assert!(
            lease
                .execute_transaction(vec![], vec![change])
                .await
                .is_err()
        );
        let server = async {
            assert_eq!(
                peer.next().await.unwrap().unwrap(),
                array(vec![bulk("UNWATCH")])
            );
            peer.send(Frame::SimpleString("OK".into())).await.unwrap();
        };
        let (result, ()) = tokio::join!(lease.release(), server);
        result.unwrap();
    }

    #[tokio::test]
    async fn checkout_cancelled_read_cannot_return_a_dirty_connection() {
        let (pool, mut peer) = pair();
        let mut lease = pool.checkout().await.unwrap();
        tokio::select! {
            reply = lease.execute(Get::new("k")) => panic!("unexpected result {reply:?}"),
            request = peer.next() => assert_eq!(request.unwrap().unwrap(), array(vec![bulk("GET"), bulk("k")])),
        }
        assert!(matches!(
            lease.release().await,
            Err(RedisError::ConnectionClosed)
        ));
        assert_eq!(pool.size(), 0);
        assert!(peer.next().await.is_none());
    }

    #[tokio::test]
    async fn checkout_retires_before_waiters_enter_and_factory_replaces() {
        use crate::pool::PoolFactory;
        use std::pin::Pin;
        struct Factory;
        impl PoolFactory for Factory {
            type Connection = RedisConnection;
            fn create(
                &self,
            ) -> Pin<Box<dyn Future<Output = Result<RedisConnection, RedisError>> + Send>>
            {
                Box::pin(async {
                    let (client, _peer) = UnixStream::pair().unwrap();
                    Ok(RedisConnection::from_stream(RedisStream::Unix(client)))
                })
            }
        }

        let pool = ConnectionPool::connect_with_factory(PoolConfig::default().size(1), Factory)
            .await
            .unwrap();
        let guard = pool.checkout().await.unwrap();
        let mut waiting = Box::pin(pool.checkout());
        assert!(futures::poll!(&mut waiting).is_pending());
        assert_eq!(pool.stats().total_inflight, 2);
        let mut closing = Box::pin(pool.clone().close());
        assert!(futures::poll!(&mut closing).is_pending());
        drop(guard);
        let replacement = waiting
            .await
            .expect("admitted waiter should acquire a fresh slot");
        assert_eq!(pool.size(), 1);
        assert_eq!(pool.stats().total_inflight, 1);
        drop(replacement);
        tokio::time::timeout(Duration::from_secs(1), closing)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn checkout_drop_retires_socket_and_unblocks_close() {
        let (pool, mut peer) = pair();
        let lease = pool.checkout().await.unwrap();
        let mut closing = Box::pin(pool.clone().close());
        assert!(futures::poll!(&mut closing).is_pending());
        assert!(matches!(
            pool.checkout().await,
            Err(RedisError::ConnectionClosed)
        ));
        drop(lease);
        tokio::time::timeout(Duration::from_secs(1), closing)
            .await
            .unwrap();
        assert_eq!(pool.size(), 0);
        assert!(peer.next().await.is_none());
    }

    #[tokio::test]
    async fn checkout_requires_positive_cleanup_reply() {
        for response in [
            Frame::Error("NOPERM".into()),
            Frame::SimpleString("QUEUED".into()),
        ] {
            let (pool, mut peer) = pair();
            let lease = pool.checkout().await.unwrap();
            let server = async {
                assert_eq!(
                    peer.next().await.unwrap().unwrap(),
                    array(vec![bulk("UNWATCH")])
                );
                peer.send(response).await.unwrap();
            };
            let (result, ()) = tokio::join!(lease.release(), server);
            assert!(result.is_err());
            assert_eq!(pool.stats().size, 0);
            assert!(matches!(
                pool.checkout().await,
                Err(RedisError::ConnectionClosed)
            ));
        }
    }

    #[tokio::test]
    async fn checkout_cancelled_release_cannot_leak_an_unread_reply() {
        let (pool, mut peer) = pair();
        let lease = pool.checkout().await.unwrap();
        tokio::select! {
            reply = lease.release() => panic!("unexpected cleanup result {reply:?}"),
            request = peer.next() => assert_eq!(request.unwrap().unwrap(), array(vec![bulk("UNWATCH")])),
        }
        assert_eq!(pool.size(), 0);
        assert!(peer.next().await.is_none());
    }
}
