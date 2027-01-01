//! Routing and exclusive model-slot state machine.
//! The broker is policy only: a future runtime adapter must prove load/unload and
//! re-read live resources; no process launch or external action is implemented.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Model {
    Fast4B,
    Review8B,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FactState {
    Fresh,
    MissingRequired,
    Stale,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    Initial,
    FastVerified,
    FastUnresolved,
    ReviewUnresolved,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Priority {
    Interactive,
    Background,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteRequest {
    pub semantics: bool,
    pub facts: FactState,
    pub stage: Stage,
    pub priority: Priority,
    /// The user/work policy permits a second, delayed semantic opinion.
    pub allow_review: bool,
    pub remaining_ms: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Resources {
    pub ram_free_mib: u32,
    pub vram_free_mib: u32,
    pub gpu_temp_c: u32,
    pub interactive_waiting: bool,
}
impl Resources {
    fn cold_ok(self, model: Model) -> bool {
        let threshold = match model {
            Model::Fast4B => 4500,
            Model::Review8B => 5900,
        };
        self.ram_free_mib >= threshold && self.vram_free_mib >= 3050 && self.gpu_temp_c < 80
    }
    fn warm_ok(self) -> bool {
        self.ram_free_mib >= 1200 && self.vram_free_mib >= 128 && self.gpu_temp_c < 86
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Slot {
    Idle,
    Loading(Model, u64),
    Ready(Model),
    Busy(Model, u64),
    Unloading(Model, u64),
    Faulted(Model, u64),
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    Backend,
    Refresh,
    Clarify,
    Verified,
    DeferredReview,
    WaitInteractive,
    ResourceWait,
    WaitLease,
    /// Runtime must wait for verified exit, then measure fresh headroom before
    /// routing again. Never interpret this as permission to load a second model.
    UnloadThenRecheck(Model),
    Load(Model),
    Run(Model),
}
pub fn decide(request: RouteRequest, slot: Slot, resources: Resources) -> Route {
    match request.facts {
        FactState::MissingRequired => return Route::Clarify,
        FactState::Stale => return Route::Refresh,
        FactState::Fresh => {}
    }
    if !request.semantics {
        return Route::Backend;
    }
    let model = match request.stage {
        Stage::Initial => Model::Fast4B,
        Stage::FastVerified => return Route::Verified,
        Stage::ReviewUnresolved => return Route::Clarify,
        Stage::FastUnresolved => {
            if !request.allow_review {
                return Route::Clarify;
            }
            if request.priority == Priority::Interactive {
                return Route::DeferredReview;
            }
            // Cold 8B load + review + recovery is not a 2–3s fast path.
            // Conservative budget; not a guaranteed latency bound.
            let budget = if slot == Slot::Ready(Model::Review8B) {
                8_000
            } else {
                25_000
            };
            if request.remaining_ms < budget {
                return Route::DeferredReview;
            }
            Model::Review8B
        }
    };
    if request.priority == Priority::Background && resources.interactive_waiting {
        return Route::WaitInteractive;
    }
    match slot {
        Slot::Idle => {
            if resources.cold_ok(model) {
                Route::Load(model)
            } else {
                Route::ResourceWait
            }
        }
        Slot::Ready(active) if active == model => {
            if resources.warm_ok() {
                Route::Run(model)
            } else {
                Route::ResourceWait
            }
        }
        Slot::Ready(active) => Route::UnloadThenRecheck(active),
        _ => Route::WaitLease,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Proof {
    Verified,
    Rejected,
    Unknown,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resolution {
    UseFast,
    UseReviewer,
    Clarify,
}
/// Proof is produced by an independent, authorized verifier, not by either
/// model's self-rated confidence. Agreement alone is deliberately insufficient.
pub fn reconcile(fast: Proof, reviewer: Proof, same_proposal: bool) -> Resolution {
    match (fast, reviewer) {
        (Proof::Verified, Proof::Verified) if !same_proposal => Resolution::Clarify,
        (Proof::Verified, _) => Resolution::UseFast,
        (_, Proof::Verified) => Resolution::UseReviewer,
        _ => Resolution::Clarify,
    }
}

#[derive(Debug)]
pub struct Broker {
    slot: Slot,
    next_token: u64,
}
impl Default for Broker {
    fn default() -> Self {
        Self {
            slot: Slot::Idle,
            next_token: 0,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransitionError;
impl Broker {
    pub fn slot(&self) -> Slot {
        self.slot
    }
    fn token(&mut self) -> Result<u64, TransitionError> {
        self.next_token = self.next_token.checked_add(1).ok_or(TransitionError)?;
        Ok(self.next_token)
    }
    pub fn begin_load(&mut self, model: Model) -> Result<u64, TransitionError> {
        if self.slot != Slot::Idle {
            return Err(TransitionError);
        }
        let token = self.token()?;
        self.slot = Slot::Loading(model, token);
        Ok(token)
    }
    /// Call only after the owned local runtime responds ready.
    pub fn loaded(&mut self, token: u64) -> Result<(), TransitionError> {
        match self.slot {
            Slot::Loading(m, t) if t == token => {
                self.slot = Slot::Ready(m);
                Ok(())
            }
            _ => Err(TransitionError),
        }
    }
    pub fn begin_run(&mut self, model: Model) -> Result<u64, TransitionError> {
        if self.slot != Slot::Ready(model) {
            return Err(TransitionError);
        }
        let token = self.token()?;
        self.slot = Slot::Busy(model, token);
        Ok(token)
    }
    pub fn finished(&mut self, token: u64) -> Result<(), TransitionError> {
        match self.slot {
            Slot::Busy(m, t) if t == token => {
                self.slot = Slot::Ready(m);
                Ok(())
            }
            _ => Err(TransitionError),
        }
    }
    pub fn begin_unload(&mut self) -> Result<u64, TransitionError> {
        if let Slot::Ready(model) = self.slot {
            let t = self.token()?;
            self.slot = Slot::Unloading(model, t);
            Ok(t)
        } else {
            Err(TransitionError)
        }
    }
    /// Faults retain ownership until actual process exit is confirmed.
    pub fn fault(&mut self, token: u64) -> Result<(), TransitionError> {
        match self.slot {
            Slot::Loading(m, t) | Slot::Busy(m, t) | Slot::Unloading(m, t) if t == token => {
                self.slot = Slot::Faulted(m, t);
                Ok(())
            }
            _ => Err(TransitionError),
        }
    }
    pub fn fault_ready(&mut self) -> Result<u64, TransitionError> {
        if let Slot::Ready(m) = self.slot {
            let t = self.token()?;
            self.slot = Slot::Faulted(m, t);
            Ok(t)
        } else {
            Err(TransitionError)
        }
    }
    /// Caller must verify the owned process has stopped. This state machine
    /// cannot establish that OS fact; the runtime integration is a later step.
    pub fn stopped(&mut self, token: u64) -> Result<(), TransitionError> {
        match self.slot {
            Slot::Unloading(_, t) | Slot::Faulted(_, t) if t == token => {
                self.slot = Slot::Idle;
                Ok(())
            }
            _ => Err(TransitionError),
        }
    }
}
