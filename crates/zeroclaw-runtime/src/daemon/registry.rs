use anyhow::Result;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use zeroclaw_config::schema::{Config, MqttConfig};

use super::{GatewayReadinessReporter, SocketReadinessReporter};
use crate::LiveConfigAuthority;
use crate::rpc::context::RpcContext;
use crate::rpc::tui_identity::TuiRegistry;

pub type ChannelRegistryClearer = Arc<dyn Fn() + Send + Sync>;

pub type StarterFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

/// The listener of a supervised gateway, kept bound from the instance that
/// stops for a reload to the instance that replaces it.
///
/// The daemon owns one for the life of its process and gives every gateway
/// instance its listener through it. A gateway that stops used to let its
/// port go at once, so a connection made before the next instance bound was
/// refused. For a reload the daemon marks that a successor is coming before
/// it tells the gateway to stop; the instance then keeps its listener here,
/// and the next instance takes it. A connection made in between is taken by
/// the listener and waits for that instance. Any other stop lets the port go
/// as before.
#[derive(Debug, Default)]
pub struct GatewayListenerHandover {
    /// Whether the instance that stops next hands its listener to a
    /// successor.
    successor_expected: std::sync::atomic::AtomicBool,
    /// The listener the instance that stopped kept for its successor.
    parked: std::sync::Mutex<Option<Arc<tokio::net::TcpListener>>>,
}

impl GatewayListenerHandover {
    /// The daemon calls this before it tells the gateway to stop for a
    /// reload.
    pub fn expect_successor(&self) {
        self.successor_expected
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Called by the gateway instance that stops, with its listener. Returns
    /// whether the listener was kept bound for the successor; when it was
    /// not, the port is let go as the caller lets go of its reference.
    pub fn park(&self, listener: Arc<tokio::net::TcpListener>) -> bool {
        if !self
            .successor_expected
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return false;
        }
        *self.locked() = Some(listener);
        true
    }

    /// The listener kept for the instance about to serve on `addr`, when one
    /// was kept and it is bound to that same address. A listener kept for
    /// another address is let go, and nothing is kept after this call.
    pub fn take_for(&self, addr: std::net::SocketAddr) -> Option<Arc<tokio::net::TcpListener>> {
        self.successor_expected
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let parked = self.locked().take()?;
        parked
            .local_addr()
            .is_ok_and(|bound| bound == addr)
            .then_some(parked)
    }

    /// The daemon calls this when no successor takes the listener after all:
    /// a reload it had taken is refused while the generation was being taken
    /// down, or a generation that serves no gateway. The listener kept for the
    /// successor is let go, and the next stop lets the port go as any stop
    /// does.
    pub fn cancel_successor(&self) {
        self.successor_expected
            .store(false, std::sync::atomic::Ordering::SeqCst);
        drop(self.locked().take());
    }

    fn locked(&self) -> std::sync::MutexGuard<'_, Option<Arc<tokio::net::TcpListener>>> {
        self.parked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[derive(Clone)]
pub struct GatewayReloadControls {
    pub shutdown_tx: watch::Sender<bool>,
    pub reload_tx: watch::Sender<bool>,
    /// The generation's in-process RPC connector, so the supervised gateway
    /// can dial the dispatcher over an in-memory duplex instead of the
    /// socket. `None` for a standalone gateway, which has no daemon to dial.
    pub inproc: Option<crate::rpc::inproc::InprocConnector>,
    /// Where an instance hands its listener when it stops for a reload.
    /// `None` for a gateway that runs without a daemon.
    pub listener_handover: Option<Arc<GatewayListenerHandover>>,
    pub(crate) channel_generation_control: Option<Arc<super::ChannelGenerationControl>>,
}

impl GatewayReloadControls {
    pub fn standalone(shutdown_tx: watch::Sender<bool>, reload_tx: watch::Sender<bool>) -> Self {
        Self {
            shutdown_tx,
            reload_tx,
            inproc: None,
            listener_handover: None,
            channel_generation_control: None,
        }
    }

    /// Give these controls the listener handover of a daemon.
    #[must_use]
    pub fn with_listener_handover(mut self, handover: Arc<GatewayListenerHandover>) -> Self {
        self.listener_handover = Some(handover);
        self
    }

    #[doc(hidden)]
    pub fn with_channel_generation(
        shutdown_tx: watch::Sender<bool>,
        reload_tx: watch::Sender<bool>,
        registry_clearer: ChannelRegistryClearer,
    ) -> Self {
        Self {
            shutdown_tx,
            reload_tx,
            inproc: None,
            listener_handover: None,
            channel_generation_control: Some(Arc::new(super::ChannelGenerationControl::new(Some(
                registry_clearer,
            )))),
        }
    }

    pub fn send(&self, value: bool) -> Result<(), watch::error::SendError<bool>> {
        self.reload_tx.send(value)
    }

    pub fn prepare_channel_generation(&self) -> Option<super::PreparedChannelGenerationDrain> {
        self.channel_generation_control.as_ref()?.prepare()
    }
}

/// The daemon generation's one inbound-authentication state, handed to the
/// supervised gateway so HTTP and RPC authenticate against the same accepted
/// policy over the same live configuration.
///
/// Both surfaces persist under the process-wide config write lock and then
/// publish the policy compiled from the configuration they just wrote into
/// `inbound_auth`, as the next accepted revision. Because they share the one
/// authority and the one live configuration, a revocation persisted through
/// either surface binds the other before the writer returns, and neither can
/// republish policy compiled from a stale copy of the configuration.
#[derive(Clone)]
pub struct DaemonInboundAuthority {
    /// Canonical live pairing authority for native bearer tokens.
    pub pairing: zeroclaw_config::pairing::PairingGuard,
    /// The accepted provider, profile and roster policy, shared with the RPC
    /// context.
    pub inbound_auth: Arc<crate::rpc::auth::RpcInboundAuth>,
    /// The live configuration the RPC context reads and writes.
    pub config: zeroclaw_config::live::LiveConfigHandle,
    /// The generation's single certificate-audit writer, shared with device
    /// enrollment and RPC renewal. The gateway must never open a second writer.
    pub cert_audit: Option<Arc<crate::security::audit::AuditLogger>>,
}

pub type GatewayStarter = Box<
    dyn Fn(
            String,
            u16,
            Config,
            LiveConfigAuthority,
            // The daemon's event bus; its observer hook is already installed.
            Option<crate::observability::EventBus>,
            Option<GatewayReloadControls>,
            Option<Arc<TuiRegistry>>,
            // The daemon's one inbound-auth state: pairing guard, accepted
            // policy and live configuration, shared with the RPC context so
            // pairing, revocation and policy changes act on both surfaces at
            // once. `None` only for standalone gateways.
            Option<DaemonInboundAuthority>,
            Option<GatewayReadinessReporter>,
        ) -> StarterFuture
        + Send
        + Sync,
>;

/// Starts the supervised channel orchestrator for one daemon run/reload iteration.
pub type ChannelsStarter =
    Box<dyn Fn(LiveConfigAuthority, CancellationToken) -> StarterFuture + Send + Sync>;

/// Starts the local IPC transport and optionally reports its secured bind.
pub type SocketStarter = Box<
    dyn Fn(
            Arc<RpcContext>,
            CancellationToken,
            Arc<AtomicUsize>,
            Option<SocketReadinessReporter>,
        ) -> StarterFuture
        + Send
        + Sync,
>;

/// Starts an RPC transport using the shared daemon RPC context.
pub type RpcStarter = Box<
    dyn Fn(Arc<RpcContext>, CancellationToken, Arc<AtomicUsize>) -> StarterFuture + Send + Sync,
>;

/// Starts the MQTT SOP listener for one configured MQTT channel alias.
pub type MqttStarter = Box<dyn Fn(MqttConfig) -> StarterFuture + Send + Sync>;

#[derive(Default)]
pub struct DaemonRegistry {
    gateway_start: Option<GatewayStarter>,
    channels_start: Option<ChannelsStarter>,
    channel_registry_clearer: Option<ChannelRegistryClearer>,
    socket_start: Option<SocketStarter>,
    wss_start: Option<RpcStarter>,
    relay_start: Option<RpcStarter>,
    enroll_start: Option<RpcStarter>,
    mqtt_start: Option<MqttStarter>,
    /// Shared SOP engine built by the daemon reload loop. Passed through to
    /// RpcContext so RPC/TUI agent sessions share the same engine.
    sop_engine: Option<Arc<std::sync::Mutex<crate::sop::SopEngine>>>,
    sop_audit: Option<Arc<crate::sop::SopAuditLogger>>,
    sop_driver_handles: Option<crate::sop::SopDriverHandles>,
}

/// The SOP wiring one daemon generation hands from `main` into the RPC
/// context: the shared engine, the audit logger, and the generation's
/// driver supervisor set.
type SopWiring = (
    Option<Arc<std::sync::Mutex<crate::sop::SopEngine>>>,
    Option<Arc<crate::sop::SopAuditLogger>>,
    Option<crate::sop::SopDriverHandles>,
);

impl DaemonRegistry {
    /// Create an empty registry. Missing starters are treated as unwired
    /// optional subsystems by `daemon::run`.
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_gateway(&mut self, starter: GatewayStarter) -> &mut Self {
        self.gateway_start = Some(starter);
        self
    }

    #[cfg(test)]
    fn has_gateway_start(&self) -> bool {
        self.gateway_start.is_some()
    }

    pub fn register_channels(&mut self, starter: ChannelsStarter) -> &mut Self {
        self.channels_start = Some(starter);
        self
    }

    pub fn register_channel_registry_clearer(
        &mut self,
        clearer: ChannelRegistryClearer,
    ) -> &mut Self {
        self.channel_registry_clearer = Some(clearer);
        self
    }

    #[cfg(test)]
    fn has_channels_start(&self) -> bool {
        self.channels_start.is_some()
    }

    pub fn register_socket(&mut self, starter: SocketStarter) -> &mut Self {
        self.socket_start = Some(starter);
        self
    }

    pub(crate) fn has_socket_start(&self) -> bool {
        self.socket_start.is_some()
    }

    pub fn register_wss(&mut self, starter: RpcStarter) -> &mut Self {
        self.wss_start = Some(starter);
        self
    }

    pub(crate) fn has_wss_start(&self) -> bool {
        self.wss_start.is_some()
    }

    pub fn register_relay(&mut self, starter: RpcStarter) -> &mut Self {
        self.relay_start = Some(starter);
        self
    }

    pub(crate) fn has_relay_start(&self) -> bool {
        self.relay_start.is_some()
    }

    pub(crate) fn take_relay_start(&mut self) -> Option<RpcStarter> {
        self.relay_start.take()
    }

    /// Register the certificate enrollment endpoint (the bootstrap surface a
    /// certless client reaches for its first cert). Supervised like the WSS
    /// listener; the starter parks when `[enroll]` is disabled.
    pub fn register_enroll(&mut self, starter: RpcStarter) -> &mut Self {
        self.enroll_start = Some(starter);
        self
    }

    pub(crate) fn has_enroll_start(&self) -> bool {
        self.enroll_start.is_some()
    }

    pub(crate) fn take_enroll_start(&mut self) -> Option<RpcStarter> {
        self.enroll_start.take()
    }

    pub fn register_mqtt(&mut self, starter: MqttStarter) -> &mut Self {
        self.mqtt_start = Some(starter);
        self
    }

    #[cfg(test)]
    fn has_mqtt_start(&self) -> bool {
        self.mqtt_start.is_some()
    }

    pub(crate) fn take_gateway_start(&mut self) -> Option<GatewayStarter> {
        self.gateway_start.take()
    }

    pub(crate) fn take_channels_start(&mut self) -> Option<ChannelsStarter> {
        self.channels_start.take()
    }

    pub(crate) fn take_channel_registry_clearer(&mut self) -> Option<ChannelRegistryClearer> {
        self.channel_registry_clearer.take()
    }

    pub(crate) fn take_socket_start(&mut self) -> Option<SocketStarter> {
        self.socket_start.take()
    }

    pub(crate) fn take_wss_start(&mut self) -> Option<RpcStarter> {
        self.wss_start.take()
    }

    pub(crate) fn take_mqtt_start(&mut self) -> Option<MqttStarter> {
        self.mqtt_start.take()
    }

    /// Set the shared SOP engine for this daemon iteration.
    pub fn set_sop_engine(
        &mut self,
        sop_engine: Option<Arc<std::sync::Mutex<crate::sop::SopEngine>>>,
        sop_audit: Option<Arc<crate::sop::SopAuditLogger>>,
        sop_driver_handles: Option<crate::sop::SopDriverHandles>,
    ) -> &mut Self {
        self.sop_engine = sop_engine;
        self.sop_audit = sop_audit;
        self.sop_driver_handles = sop_driver_handles;
        self
    }

    pub(crate) fn take_sop_engine(&mut self) -> SopWiring {
        (
            self.sop_engine.take(),
            self.sop_audit.take(),
            self.sop_driver_handles.take(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn gateway_starter() -> GatewayStarter {
        Box::new(|_, _, _, _, _, _, _, _, _| Box::pin(async { Ok(()) }))
    }

    fn channels_starter() -> ChannelsStarter {
        Box::new(|_, _| Box::pin(async { Ok(()) }))
    }

    fn socket_starter() -> SocketStarter {
        Box::new(|_, _, _, _| Box::pin(async { Ok(()) }))
    }

    fn rpc_starter() -> RpcStarter {
        Box::new(|_, _, _| Box::pin(async { Ok(()) }))
    }

    fn mqtt_starter() -> MqttStarter {
        Box::new(|_| Box::pin(async { Ok(()) }))
    }

    #[test]
    fn new_registry_has_no_start_hooks() {
        let registry = DaemonRegistry::new();

        assert!(!registry.has_gateway_start());
        assert!(!registry.has_channels_start());
        assert!(!registry.has_socket_start());
        assert!(!registry.has_wss_start());
        assert!(!registry.has_mqtt_start());
    }

    #[test]
    fn builder_records_typed_start_hooks() {
        let mut registry = DaemonRegistry::new();
        registry
            .register_gateway(gateway_starter())
            .register_channels(channels_starter())
            .register_socket(socket_starter())
            .register_wss(rpc_starter())
            .register_mqtt(mqtt_starter());

        assert!(registry.has_gateway_start());
        assert!(registry.has_channels_start());
        assert!(registry.has_socket_start());
        assert!(registry.has_wss_start());
        assert!(registry.has_mqtt_start());
    }

    #[test]
    fn taking_start_hooks_consumes_slots() {
        let mut registry = DaemonRegistry::new();
        registry
            .register_gateway(gateway_starter())
            .register_channels(channels_starter())
            .register_socket(socket_starter())
            .register_wss(rpc_starter())
            .register_mqtt(mqtt_starter());

        assert!(registry.take_gateway_start().is_some());
        assert!(registry.take_channels_start().is_some());
        assert!(registry.take_socket_start().is_some());
        assert!(registry.take_wss_start().is_some());
        assert!(registry.take_mqtt_start().is_some());

        assert!(!registry.has_gateway_start());
        assert!(!registry.has_channels_start());
        assert!(!registry.has_socket_start());
        assert!(!registry.has_wss_start());
        assert!(!registry.has_mqtt_start());
    }

    #[test]
    fn supervised_starters_receive_one_live_config_authority() {
        let authority = LiveConfigAuthority::new(Config::default());
        let expected_handle = authority.live_handle();
        let expected_epoch = authority.config_epoch();

        let gateway: GatewayStarter = Box::new({
            let expected_handle = expected_handle.clone();
            move |_, _, _, received_authority, _, _, _, _, _| {
                assert!(
                    expected_handle.same_storage(&received_authority.live_handle()),
                    "gateway starter must receive the daemon generation's authority"
                );
                assert_eq!(expected_epoch, received_authority.config_epoch());
                Box::pin(async { Ok(()) })
            }
        });
        let channels: ChannelsStarter = Box::new({
            let expected_handle = expected_handle.clone();
            move |received_authority, _| {
                assert!(
                    expected_handle.same_storage(&received_authority.live_handle()),
                    "channels starter must receive the daemon generation's authority"
                );
                assert_eq!(expected_epoch, received_authority.config_epoch());
                Box::pin(async { Ok(()) })
            }
        });

        std::mem::drop(gateway(
            String::new(),
            0,
            Config::default(),
            authority.clone(),
            None,
            None,
            None,
            None,
            None,
        ));
        std::mem::drop(channels(authority, CancellationToken::new()));
    }

    // ── The listener a reload hands over ──────────────────────────────

    async fn loopback_listener() -> (Arc<tokio::net::TcpListener>, std::net::SocketAddr) {
        let listener = Arc::new(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
        let addr = listener.local_addr().unwrap();
        (listener, addr)
    }

    /// An instance that stops while no successor is expected lets its port
    /// go, as a gateway always did.
    #[tokio::test]
    async fn a_listener_is_kept_only_for_an_expected_successor() {
        let handover = GatewayListenerHandover::default();
        let (listener, addr) = loopback_listener().await;

        assert!(!handover.park(Arc::clone(&listener)));
        drop(listener);

        tokio::net::TcpListener::bind(addr)
            .await
            .expect("the port is let go when no successor is expected");
    }

    /// The successor takes the listener kept for the address it serves on.
    #[tokio::test]
    async fn the_successor_takes_the_listener_kept_for_the_same_address() {
        let handover = GatewayListenerHandover::default();
        handover.expect_successor();
        let (listener, addr) = loopback_listener().await;

        assert!(handover.park(Arc::clone(&listener)));
        drop(listener);
        assert!(
            tokio::net::TcpListener::bind(addr).await.is_err(),
            "the port stays bound for the successor"
        );

        let taken = handover
            .take_for(addr)
            .expect("the successor takes the listener");
        assert_eq!(taken.local_addr().unwrap(), addr);
        assert!(handover.take_for(addr).is_none(), "it is taken once");

        // Once taken, a stop with no successor expected lets the port go
        // again.
        assert!(!handover.park(taken));
        tokio::net::TcpListener::bind(addr)
            .await
            .expect("the port is let go when the successor stops as any gateway does");
    }

    /// A listener kept for another address serves no one: the instance that
    /// bound another address does not take it, and its port is let go.
    #[tokio::test]
    async fn a_listener_kept_for_another_address_is_not_taken() {
        let handover = GatewayListenerHandover::default();
        handover.expect_successor();
        let (listener, addr) = loopback_listener().await;
        handover.park(Arc::clone(&listener));
        drop(listener);

        assert!(handover.take_for("127.0.0.1:1".parse().unwrap()).is_none());

        tokio::net::TcpListener::bind(addr)
            .await
            .expect("a listener nobody takes is let go");
    }

    /// A gateway that lets the system pick its port binds a new one on every
    /// start: the address it asks for carries no port to match, so a kept
    /// listener is never handed to it.
    #[tokio::test]
    async fn a_listener_is_never_taken_for_a_port_the_system_picks() {
        let handover = GatewayListenerHandover::default();
        handover.expect_successor();
        let (listener, addr) = loopback_listener().await;
        handover.park(Arc::clone(&listener));
        drop(listener);

        let any_port =
            std::net::SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 0);
        assert!(
            handover.take_for(any_port).is_none(),
            "the address asked for carries no port"
        );
        tokio::net::TcpListener::bind(addr)
            .await
            .expect("the kept listener is let go: nothing takes it");
    }

    /// A reload the daemon refuses while taking the generation down has no
    /// successor: the listener kept for it is let go at once, and the stop
    /// that follows lets the port go as any stop does.
    #[tokio::test]
    async fn a_cancelled_successor_takes_nothing_and_the_port_is_let_go() {
        let handover = GatewayListenerHandover::default();
        handover.expect_successor();
        let (listener, addr) = loopback_listener().await;
        handover.park(Arc::clone(&listener));
        drop(listener);

        handover.cancel_successor();
        tokio::net::TcpListener::bind(addr)
            .await
            .expect("the listener kept for a successor that will not come is let go");

        let (later, _) = loopback_listener().await;
        assert!(
            !handover.park(later),
            "after the cancel a stop lets the port go as any stop does"
        );
    }
}
