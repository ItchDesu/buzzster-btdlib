// src/state.rs — BTDLib state definitions and lifecycle state machine.

pub use crate::proto::{AuthorizationState, ConnectionState, SyncState};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientLifecycleState {
    Idle,
    Starting,
    Running,
    ShuttingDown,
    Shutdown,
}

#[derive(Debug, Clone)]
pub struct ClientState {
    connection: ConnectionState,
    authorization: AuthorizationState,
    sync: SyncState,
    lifecycle: ClientLifecycleState,
}

impl ClientState {
    pub fn new() -> Self {
        Self {
            connection: ConnectionState::Disconnected,
            authorization: AuthorizationState::Unauthorized,
            sync: SyncState::Idle,
            lifecycle: ClientLifecycleState::Idle,
        }
    }

    // Accessors
    pub fn connection(&self) -> ConnectionState {
        self.connection
    }

    pub fn authorization(&self) -> AuthorizationState {
        self.authorization
    }

    pub fn sync(&self) -> SyncState {
        self.sync
    }

    pub fn lifecycle(&self) -> ClientLifecycleState {
        self.lifecycle
    }

    // Transitions with validation
    pub fn set_connection(&mut self, state: ConnectionState) {
        if self.connection != state {
            tracing::info!("ConnectionState transitioned {:?} -> {:?}", self.connection, state);
            self.connection = state;
        }
    }

    pub fn set_authorization(&mut self, state: AuthorizationState) {
        if self.authorization != state {
            tracing::info!("AuthorizationState transitioned {:?} -> {:?}", self.authorization, state);
            self.authorization = state;
        }
    }

    pub fn set_sync(&mut self, state: SyncState) {
        if self.sync != state {
            tracing::info!("SyncState transitioned {:?} -> {:?}", self.sync, state);
            self.sync = state;
        }
    }

    pub fn set_lifecycle(&mut self, state: ClientLifecycleState) {
        if self.lifecycle != state {
            tracing::info!("ClientLifecycleState transitioned {:?} -> {:?}", self.lifecycle, state);
            self.lifecycle = state;
        }
    }
}

impl Default for ClientState {
    fn default() -> Self {
        Self::new()
    }
}
