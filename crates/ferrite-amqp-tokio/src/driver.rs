use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::{Bytes, BytesMut};
use ferrite_amqp_protocol::{
    AmqpError, AmqpMessage, ConnectionEngine, DeliveryState, EngineConfig, Fields, LinkConfig,
    ProtocolEvent, Role, Source, Target,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};

use crate::error::TransportError;

#[derive(Debug, Clone)]
pub(crate) struct ConnectionInfo {
    pub container_id: String,
    pub hostname: Option<String>,
}

pub(crate) struct SessionInit {
    pub channel: u16,
    pub incoming_links_rx: mpsc::Receiver<IncomingLinkInfo>,
}

pub(crate) struct IncomingLinkInfo {
    pub channel: u16,
    pub handle: u32,
    pub name: String,
    pub remote_role: Role,
    pub local_role: Role,
    pub source: Option<Source>,
    pub target: Option<Target>,
    pub properties: Option<Fields>,
    pub msg_rx: mpsc::Receiver<ReceivedDelivery>,
}

pub(crate) struct LinkReady {
    pub channel: u16,
    pub handle: u32,
    pub name: String,
    pub role: Role,
    pub source: Option<Source>,
    pub target: Option<Target>,
    pub msg_rx: mpsc::Receiver<ReceivedDelivery>,
}

pub(crate) struct ReceivedDelivery {
    pub delivery_id: u32,
    pub delivery_tag: Option<Bytes>,
    pub settled: bool,
    pub message: AmqpMessage,
}

pub(crate) enum DriverCommand {
    BeginSession {
        reply: oneshot::Sender<Result<SessionInit, TransportError>>,
    },
    EndSession {
        channel: u16,
        error: Option<AmqpError>,
        reply: oneshot::Sender<Result<(), TransportError>>,
    },
    AttachLink {
        channel: u16,
        config: Box<LinkConfig>,
        reply: oneshot::Sender<Result<LinkReady, TransportError>>,
    },
    AcceptLink {
        channel: u16,
        handle: u32,
        source: Option<Source>,
        target: Option<Target>,
        reply: oneshot::Sender<Result<(), TransportError>>,
    },
    DetachLink {
        channel: u16,
        handle: u32,
        closed: bool,
        error: Option<AmqpError>,
        reply: oneshot::Sender<Result<(), TransportError>>,
    },
    GrantCredit {
        channel: u16,
        handle: u32,
        credit: u32,
        drain: bool,
        reply: oneshot::Sender<Result<(), TransportError>>,
    },
    SendMessage {
        channel: u16,
        handle: u32,
        delivery_tag: Option<Bytes>,
        message: AmqpMessage,
        settled: bool,
        reply: oneshot::Sender<Result<DeliveryState, TransportError>>,
    },
    Settle {
        channel: u16,
        delivery_id: u32,
        state: DeliveryState,
        reply: oneshot::Sender<Result<(), TransportError>>,
    },
    Close {
        error: Option<AmqpError>,
        reply: oneshot::Sender<Result<(), TransportError>>,
    },
}

struct PendingSend {
    delivery_tag: Option<Bytes>,
    message: AmqpMessage,
    settled: bool,
    reply: oneshot::Sender<Result<DeliveryState, TransportError>>,
}

struct PendingAttach {
    name: String,
    local_role: Role,
    source: Option<Source>,
    target: Option<Target>,
    reply: oneshot::Sender<Result<LinkReady, TransportError>>,
}

struct LinkDriverState {
    credit: u32,
    msg_tx: mpsc::Sender<ReceivedDelivery>,
    pending_sends: VecDeque<PendingSend>,
}

pub(crate) struct DriverChannels {
    pub cmd_tx: mpsc::Sender<DriverCommand>,
    pub opened_rx: oneshot::Receiver<Result<ConnectionInfo, TransportError>>,
    pub incoming_sessions_rx: mpsc::Receiver<SessionInit>,
    pub clean_closed: Arc<AtomicBool>,
}

pub(crate) fn spawn_driver<S>(stream: S, config: EngineConfig) -> DriverChannels
where
    S: AsyncRead + AsyncWrite + Send + 'static,
{
    let (cmd_tx, cmd_rx) = mpsc::channel(256);
    let (opened_tx, opened_rx) = oneshot::channel();
    let (incoming_sessions_tx, incoming_sessions_rx) = mpsc::channel(64);
    let clean_closed = Arc::new(AtomicBool::new(false));
    let clean_closed_task = Arc::clone(&clean_closed);

    tokio::spawn(async move {
        run_driver(
            stream,
            config,
            cmd_rx,
            opened_tx,
            incoming_sessions_tx,
            clean_closed_task,
        )
        .await;
    });

    DriverChannels {
        cmd_tx,
        opened_rx,
        incoming_sessions_rx,
        clean_closed,
    }
}

async fn run_driver<S>(
    stream: S,
    config: EngineConfig,
    mut cmd_rx: mpsc::Receiver<DriverCommand>,
    opened_tx: oneshot::Sender<Result<ConnectionInfo, TransportError>>,
    incoming_sessions_tx: mpsc::Sender<SessionInit>,
    clean_closed: Arc<AtomicBool>,
) where
    S: AsyncRead + AsyncWrite + Send + 'static,
{
    let (mut reader, mut writer) = tokio::io::split(stream);
    let mut engine = ConnectionEngine::new(config);
    let mut rx_buf = BytesMut::with_capacity(8192);
    let mut tx_buf = BytesMut::with_capacity(8192);

    let mut opened_tx = Some(opened_tx);
    let mut pending_begins: HashMap<u16, oneshot::Sender<Result<SessionInit, TransportError>>> =
        HashMap::new();
    let mut session_link_txs: HashMap<u16, mpsc::Sender<IncomingLinkInfo>> = HashMap::new();
    let mut pending_attaches: HashMap<(u16, u32), PendingAttach> = HashMap::new();
    let mut link_states: HashMap<(u16, u32), LinkDriverState> = HashMap::new();
    let mut pending_dispositions: HashMap<
        (u16, u32),
        oneshot::Sender<Result<DeliveryState, TransportError>>,
    > = HashMap::new();

    if let Err(err) = flush_engine(&mut engine, &mut writer, &mut tx_buf).await {
        if let Some(tx) = opened_tx.take() {
            let _ = tx.send(Err(err));
        }
        return;
    }

    let exit_err: Option<TransportError> = loop {
        tokio::select! {
            read_res = reader.read_buf(&mut rx_buf) => {
                match read_res {
                    Ok(0) => break Some(TransportError::ConnectionClosed),
                    Ok(_) => {
                        let events = match engine.feed_bytes(&mut rx_buf) {
                            Ok(ev) => ev,
                            Err(e) => {
                                // Flush any error frame queued before returning Err (e.g. SaslOutcome).
                                let _ = flush_engine(&mut engine, &mut writer, &mut tx_buf).await;
                                break Some(TransportError::Protocol(e));
                            }
                        };

                        for event in events {
                            match event {
                                ProtocolEvent::SaslAuthenticated { .. } => {}
                                ProtocolEvent::ConnectionOpened { container_id, hostname, .. } => {
                                    if let Some(tx) = opened_tx.take() {
                                        let _ = tx.send(Ok(ConnectionInfo { container_id, hostname }));
                                    }
                                }
                                ProtocolEvent::SessionBegun { channel, .. } => {
                                    let (link_tx, link_rx) = mpsc::channel(64);
                                    session_link_txs.insert(channel, link_tx);
                                    let init = SessionInit {
                                        channel,
                                        incoming_links_rx: link_rx,
                                    };
                                    if let Some(reply) = pending_begins.remove(&channel) {
                                        let _ = reply.send(Ok(init));
                                    } else {
                                        let _ = incoming_sessions_tx.send(init).await;
                                    }
                                }
                                ProtocolEvent::LinkAttached {
                                    channel,
                                    handle,
                                    name,
                                    role,
                                    source,
                                    target,
                                    properties,
                                } => {
                                    let (msg_tx, msg_rx) = mpsc::channel(256);
                                    if let Some(pending) = pending_attaches.remove(&(channel, handle)) {
                                        link_states.insert(
                                            (channel, handle),
                                            LinkDriverState {
                                                credit: 0,
                                                msg_tx,
                                                pending_sends: VecDeque::new(),
                                            },
                                        );
                                        let _ = pending.reply.send(Ok(LinkReady {
                                            channel,
                                            handle,
                                            name: pending.name,
                                            role: pending.local_role,
                                            source: source.or(pending.source),
                                            target: target.or(pending.target),
                                            msg_rx,
                                        }));
                                    } else {
                                        let local_role = role.opposite();
                                        link_states.insert(
                                            (channel, handle),
                                            LinkDriverState {
                                                credit: 0,
                                                msg_tx,
                                                pending_sends: VecDeque::new(),
                                            },
                                        );
                                        if let Some(tx) = session_link_txs.get(&channel) {
                                            let info = IncomingLinkInfo {
                                                channel,
                                                handle,
                                                name,
                                                remote_role: role,
                                                local_role,
                                                source,
                                                target,
                                                properties,
                                                msg_rx,
                                            };
                                            let _ = tx.send(info).await;
                                        }
                                    }
                                }
                                ProtocolEvent::FlowUpdated {
                                    channel,
                                    handle: Some(handle),
                                    link_credit: Some(credit),
                                    ..
                                } => {
                                    if let Some(state) = link_states.get_mut(&(channel, handle)) {
                                        state.credit = credit;
                                        flush_pending_sends(
                                            channel,
                                            handle,
                                            &mut engine,
                                            state,
                                            &mut pending_dispositions,
                                        );
                                    }
                                }
                                ProtocolEvent::FlowUpdated { .. } => {}
                                ProtocolEvent::MessageReceived {
                                    channel,
                                    handle,
                                    delivery_id,
                                    delivery_tag,
                                    settled,
                                    message,
                                } => {
                                    if let Some(state) = link_states.get(& (channel, handle)) {
                                        let _ = state.msg_tx.send(ReceivedDelivery {
                                            delivery_id,
                                            delivery_tag,
                                            settled,
                                            message,
                                        }).await;
                                    }
                                }
                                ProtocolEvent::DispositionUpdated {
                                    channel,
                                    first,
                                    last,
                                    state,
                                    ..
                                } => {
                                    let end = last.unwrap_or(first);
                                    let outcome = state.unwrap_or(DeliveryState::Accepted);
                                    for id in first..=end {
                                        if let Some(tx) = pending_dispositions.remove(&(channel, id)) {
                                            let _ = tx.send(Ok(outcome.clone()));
                                        }
                                    }
                                }
                                ProtocolEvent::LinkDetached {
                                    channel,
                                    handle,
                                    error,
                                    ..
                                } => {
                                    if let Some(pending) = pending_attaches.remove(&(channel, handle)) {
                                        let msg = error
                                            .as_ref()
                                            .map(|e| e.condition.clone())
                                            .unwrap_or_else(|| "link detached".to_owned());
                                        let _ = pending.reply.send(Err(TransportError::RemoteError(msg)));
                                    }
                                    if let Some(mut state) = link_states.remove(&(channel, handle)) {
                                        let err_msg = error.as_ref().map(|e| e.condition.clone());
                                        while let Some(send) = state.pending_sends.pop_front() {
                                            let err = match &err_msg {
                                                Some(m) => TransportError::RemoteError(m.clone()),
                                                None => TransportError::HandleClosed,
                                            };
                                            let _ = send.reply.send(Err(err));
                                        }
                                    }
                                }
                                ProtocolEvent::SessionEnded { channel, .. } => {
                                    session_link_txs.remove(&channel);
                                    link_states.retain(|(ch, _), _| *ch != channel);
                                    pending_attaches.retain(|(ch, _), _| *ch != channel);
                                }
                                ProtocolEvent::ConnectionClosed { .. } => {
                                    clean_closed.store(true, Ordering::Release);
                                    let _ = flush_engine(&mut engine, &mut writer, &mut tx_buf).await;
                                    break;
                                }
                            }
                        }

                        if let Err(e) = flush_engine(&mut engine, &mut writer, &mut tx_buf).await {
                            break Some(e);
                        }
                        if engine.is_closed() {
                            clean_closed.store(true, Ordering::Release);
                            break None;
                        }
                    }
                    Err(e) => break Some(TransportError::Io(e)),
                }
            }
            cmd_opt = cmd_rx.recv() => {
                let Some(cmd) = cmd_opt else {
                    let _ = engine.close(None);
                    let _ = flush_engine(&mut engine, &mut writer, &mut tx_buf).await;
                    break None;
                };
                match cmd {
                    DriverCommand::BeginSession { reply } => {
                        match engine.begin_session() {
                            Ok(ch) => {
                                pending_begins.insert(ch, reply);
                            }
                            Err(e) => {
                                let _ = reply.send(Err(TransportError::Protocol(e)));
                            }
                        }
                    }
                    DriverCommand::EndSession { channel, error, reply } => {
                        let res = engine.end_session(channel, error).map_err(TransportError::Protocol);
                        session_link_txs.remove(&channel);
                        link_states.retain(|(ch, _), _| *ch != channel);
                        let _ = reply.send(res);
                    }
                    DriverCommand::AttachLink { channel, config, reply } => {
                        let name = config.name.clone();
                        let local_role = config.role;
                        let source = config.source.clone();
                        let target = config.target.clone();
                        match engine.attach_link(channel, *config) {
                            Ok(handle) => {
                                pending_attaches.insert(
                                    (channel, handle),
                                    PendingAttach {
                                        name,
                                        local_role,
                                        source,
                                        target,
                                        reply,
                                    },
                                );
                            }
                            Err(e) => {
                                let _ = reply.send(Err(TransportError::Protocol(e)));
                            }
                        }
                    }
                    DriverCommand::AcceptLink { channel, handle, source, target, reply } => {
                        let res = engine
                            .accept_link(channel, handle, source, target)
                            .map_err(TransportError::Protocol);
                        let _ = reply.send(res);
                    }
                    DriverCommand::DetachLink { channel, handle, closed, error, reply } => {
                        let res = engine
                            .detach_link(channel, handle, closed, error)
                            .map_err(TransportError::Protocol);
                        link_states.remove(&(channel, handle));
                        let _ = reply.send(res);
                    }
                    DriverCommand::GrantCredit { channel, handle, credit, drain, reply } => {
                        let res = engine
                            .send_flow(channel, handle, credit, drain)
                            .map_err(TransportError::Protocol);
                        let _ = reply.send(res);
                    }
                    DriverCommand::SendMessage { channel, handle, delivery_tag, message, settled, reply } => {
                        if let Some(state) = link_states.get_mut(&(channel, handle)) {
                            state.pending_sends.push_back(PendingSend {
                                delivery_tag,
                                message,
                                settled,
                                reply,
                            });
                            flush_pending_sends(
                                channel,
                                handle,
                                &mut engine,
                                state,
                                &mut pending_dispositions,
                            );
                        } else {
                            let _ = reply.send(Err(TransportError::HandleClosed));
                        }
                    }
                    DriverCommand::Settle { channel, delivery_id, state, reply } => {
                        let res = engine
                            .send_disposition(channel, Role::Receiver, delivery_id, None, true, Some(state))
                            .map_err(TransportError::Protocol);
                        let _ = reply.send(res);
                    }
                    DriverCommand::Close { error, reply } => {
                        let res = engine.close(error).map_err(TransportError::Protocol);
                        let flush_res = flush_engine(&mut engine, &mut writer, &mut tx_buf).await;
                        let _ = reply.send(res.and(flush_res));
                        if engine.is_closed() {
                            clean_closed.store(true, Ordering::Release);
                            break None;
                        }
                        continue;
                    }
                }

                if let Err(e) = flush_engine(&mut engine, &mut writer, &mut tx_buf).await {
                    break Some(e);
                }
            }
        }
    };

    let close_err = exit_err.unwrap_or(TransportError::ConnectionClosed);
    if let Some(tx) = opened_tx.take() {
        let _ = tx.send(Err(TransportError::ConnectionClosed));
    }
    for (_, tx) in pending_begins {
        let _ = tx.send(Err(TransportError::ConnectionClosed));
    }
    for (_, pending) in pending_attaches {
        let _ = pending.reply.send(Err(TransportError::ConnectionClosed));
    }
    for (_, mut state) in link_states {
        while let Some(send) = state.pending_sends.pop_front() {
            let _ = send.reply.send(Err(TransportError::ConnectionClosed));
        }
    }
    for (_, tx) in pending_dispositions {
        let _ = tx.send(Err(TransportError::ConnectionClosed));
    }
    let _ = close_err;
}

fn flush_pending_sends(
    channel: u16,
    handle: u32,
    engine: &mut ConnectionEngine,
    state: &mut LinkDriverState,
    pending_dispositions: &mut HashMap<
        (u16, u32),
        oneshot::Sender<Result<DeliveryState, TransportError>>,
    >,
) {
    while state.credit > 0 {
        let Some(send) = state.pending_sends.pop_front() else {
            break;
        };
        match engine.send_message(
            channel,
            handle,
            send.delivery_tag,
            &send.message,
            send.settled,
        ) {
            Ok(delivery_id) => {
                state.credit -= 1;
                if send.settled {
                    let _ = send.reply.send(Ok(DeliveryState::Accepted));
                } else {
                    pending_dispositions.insert((channel, delivery_id), send.reply);
                }
            }
            Err(e) => {
                let _ = send.reply.send(Err(TransportError::Protocol(e)));
            }
        }
    }
}

async fn flush_engine<W: AsyncWrite + Unpin>(
    engine: &mut ConnectionEngine,
    writer: &mut W,
    tx_buf: &mut BytesMut,
) -> Result<(), TransportError> {
    engine.poll_transmit(tx_buf);
    if !tx_buf.is_empty() {
        writer.write_all(tx_buf).await?;
        writer.flush().await?;
        tx_buf.clear();
    }
    Ok(())
}
