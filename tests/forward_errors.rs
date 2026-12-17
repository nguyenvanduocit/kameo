//! Forwarding a message to an actor that cannot take it must hand the message
//! back as an error, never panic the forwarding actor.

use std::time::Duration;

use kameo::prelude::*;
use kameo::reply::ForwardedReply;
use tokio::sync::oneshot;

#[derive(Actor)]
struct Target;

struct Ping;

impl Message<Ping> for Target {
    type Reply = u32;

    async fn handle(&mut self, _msg: Ping, _ctx: &mut Context<Self, Self::Reply>) -> Self::Reply {
        1
    }
}

struct Block(Option<oneshot::Sender<()>>);

impl Message<Block> for Target {
    type Reply = ();

    async fn handle(&mut self, msg: Block, _ctx: &mut Context<Self, Self::Reply>) -> Self::Reply {
        if let Some(started) = msg.0 {
            let _ = started.send(());
        }
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}

#[derive(Actor)]
struct Forwarder {
    target: ActorRef<Target>,
}

enum Fwd {
    Try,
    Async,
}

impl Message<Fwd> for Forwarder {
    type Reply = ForwardedReply<Ping, u32>;

    async fn handle(&mut self, msg: Fwd, ctx: &mut Context<Self, Self::Reply>) -> Self::Reply {
        match msg {
            Fwd::Try => ctx.try_forward(&self.target, Ping),
            Fwd::Async => ctx.forward(&self.target, Ping).await,
        }
    }
}

async fn stopped_target() -> ActorRef<Target> {
    let target = Target::spawn(Target);
    target.stop_gracefully().await.unwrap();
    target.wait_for_shutdown().await;
    target
}

async fn full_target() -> ActorRef<Target> {
    let target = Target::spawn_with_mailbox(Target, mailbox::bounded(1));
    let (started_tx, started_rx) = oneshot::channel();
    target.tell(Block(Some(started_tx))).await.unwrap();
    started_rx.await.unwrap();
    target.tell(Block(None)).await.unwrap();
    target
}

#[tokio::test]
async fn try_forward_to_stopped_actor_returns_actor_not_running() {
    let forwarder = Forwarder::spawn(Forwarder {
        target: stopped_target().await,
    });
    let res = forwarder.ask(Fwd::Try).await;
    assert!(
        matches!(
            res,
            Err(SendError::HandlerError(SendError::ActorNotRunning(Ping)))
        ),
        "got {res:?}"
    );
    assert!(forwarder.is_alive());
}

#[tokio::test]
async fn try_forward_to_full_mailbox_returns_mailbox_full() {
    let forwarder = Forwarder::spawn(Forwarder {
        target: full_target().await,
    });
    let res = forwarder.ask(Fwd::Try).await;
    assert!(
        matches!(
            res,
            Err(SendError::HandlerError(SendError::MailboxFull(Ping)))
        ),
        "got {res:?}"
    );
    assert!(forwarder.is_alive());
}

#[tokio::test]
async fn forward_to_stopped_actor_returns_actor_not_running() {
    let forwarder = Forwarder::spawn(Forwarder {
        target: stopped_target().await,
    });
    let res = forwarder.ask(Fwd::Async).await;
    assert!(
        matches!(
            res,
            Err(SendError::HandlerError(SendError::ActorNotRunning(Ping)))
        ),
        "got {res:?}"
    );
    assert!(forwarder.is_alive());
}
