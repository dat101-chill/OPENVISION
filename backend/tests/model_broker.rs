use vision_backend::model_broker::*;

fn input() -> RouteRequest {
    RouteRequest {
        semantics: true,
        facts: FactState::Fresh,
        stage: Stage::Initial,
        priority: Priority::Interactive,
        allow_review: true,
        remaining_ms: 30_000,
    }
}
fn enough() -> Resources {
    Resources {
        ram_free_mib: 6500,
        vram_free_mib: 3600,
        gpu_temp_c: 55,
        interactive_waiting: false,
    }
}
#[test]
fn deterministic_never_loads_model() {
    let mut r = input();
    r.semantics = false;
    assert_eq!(decide(r, Slot::Idle, enough()), Route::Backend);
}
#[test]
fn missing_and_stale_data_never_escalate() {
    let mut r = input();
    r.facts = FactState::MissingRequired;
    assert_eq!(decide(r, Slot::Idle, enough()), Route::Clarify);
    r.facts = FactState::Stale;
    assert_eq!(decide(r, Slot::Idle, enough()), Route::Refresh);
}
#[test]
fn fast_model_default_and_preflight() {
    assert_eq!(
        decide(input(), Slot::Idle, enough()),
        Route::Load(Model::Fast4B)
    );
    let mut res = enough();
    res.ram_free_mib = 4499;
    assert_eq!(decide(input(), Slot::Idle, res), Route::ResourceWait);
}
#[test]
fn warm_model_can_run_below_cold_load_threshold() {
    let mut res = enough();
    res.ram_free_mib = 1800;
    res.vram_free_mib = 600;
    assert_eq!(
        decide(input(), Slot::Ready(Model::Fast4B), res),
        Route::Run(Model::Fast4B)
    );
    res.ram_free_mib = 1199;
    assert_eq!(
        decide(input(), Slot::Ready(Model::Fast4B), res),
        Route::ResourceWait
    );
}
#[test]
fn already_verified_does_not_review() {
    let mut r = input();
    r.stage = Stage::FastVerified;
    assert_eq!(decide(r, Slot::Idle, enough()), Route::Verified);
}
#[test]
fn interactive_never_cold_switches_to_reviewer() {
    let mut r = input();
    r.stage = Stage::FastUnresolved;
    assert_eq!(
        decide(r, Slot::Ready(Model::Fast4B), enough()),
        Route::DeferredReview
    );
    r.allow_review = false;
    assert_eq!(
        decide(r, Slot::Ready(Model::Fast4B), enough()),
        Route::Clarify
    );
}
#[test]
fn background_review_budget_and_priority() {
    let mut r = input();
    r.stage = Stage::FastUnresolved;
    r.priority = Priority::Background;
    let mut res = enough();
    res.interactive_waiting = true;
    assert_eq!(decide(r, Slot::Idle, res), Route::WaitInteractive);
    res.interactive_waiting = false;
    r.remaining_ms = 10_000;
    assert_eq!(decide(r, Slot::Idle, res), Route::DeferredReview);
    r.remaining_ms = 30_000;
    assert_eq!(decide(r, Slot::Idle, res), Route::Load(Model::Review8B));
    res.ram_free_mib = 5899;
    assert_eq!(decide(r, Slot::Idle, res), Route::ResourceWait);
}
#[test]
fn switch_requires_unload_then_fresh_check() {
    let mut r = input();
    r.priority = Priority::Background;
    r.stage = Stage::FastUnresolved;
    assert_eq!(
        decide(r, Slot::Ready(Model::Fast4B), enough()),
        Route::UnloadThenRecheck(Model::Fast4B)
    );
    assert_eq!(
        decide(r, Slot::Busy(Model::Fast4B, 1), enough()),
        Route::WaitLease
    );
    assert_eq!(
        decide(input(), Slot::Ready(Model::Review8B), enough()),
        Route::UnloadThenRecheck(Model::Review8B)
    );
}
#[test]
fn reviewer_cannot_loop_forever() {
    let mut r = input();
    r.stage = Stage::ReviewUnresolved;
    assert_eq!(decide(r, Slot::Idle, enough()), Route::Clarify);
}
#[test]
fn independent_backend_verifier_not_model_majority() {
    assert_eq!(
        reconcile(Proof::Unknown, Proof::Unknown, true),
        Resolution::Clarify
    );
    assert_eq!(
        reconcile(Proof::Verified, Proof::Rejected, false),
        Resolution::UseFast
    );
    assert_eq!(
        reconcile(Proof::Rejected, Proof::Verified, false),
        Resolution::UseReviewer
    );
    assert_eq!(
        reconcile(Proof::Verified, Proof::Verified, false),
        Resolution::Clarify
    );
    assert_eq!(
        reconcile(Proof::Rejected, Proof::Rejected, true),
        Resolution::Clarify
    );
}
#[test]
fn slot_exclusive_load_and_run() {
    let mut b = Broker::default();
    let load = b.begin_load(Model::Fast4B).unwrap();
    assert!(b.begin_load(Model::Review8B).is_err());
    assert!(b.begin_run(Model::Fast4B).is_err());
    b.loaded(load).unwrap();
    let run = b.begin_run(Model::Fast4B).unwrap();
    assert!(b.begin_unload().is_err());
    assert!(b.begin_run(Model::Review8B).is_err());
    b.finished(run).unwrap();
    let unload = b.begin_unload().unwrap();
    assert!(b.begin_load(Model::Review8B).is_err());
    b.stopped(unload).unwrap();
    let other = b.begin_load(Model::Review8B).unwrap();
    b.loaded(other).unwrap();
    assert_eq!(b.slot(), Slot::Ready(Model::Review8B));
}
#[test]
fn stale_completion_cannot_release_new_lease() {
    let mut b = Broker::default();
    let l = b.begin_load(Model::Fast4B).unwrap();
    b.loaded(l).unwrap();
    let old = b.begin_run(Model::Fast4B).unwrap();
    b.finished(old).unwrap();
    let new = b.begin_run(Model::Fast4B).unwrap();
    assert!(b.finished(old).is_err());
    assert_eq!(b.slot(), Slot::Busy(Model::Fast4B, new));
    b.finished(new).unwrap();
}
#[test]
fn fault_is_quarantined_until_verified_stop() {
    let mut b = Broker::default();
    let l = b.begin_load(Model::Fast4B).unwrap();
    b.fault(l).unwrap();
    assert!(b.begin_load(Model::Review8B).is_err());
    assert!(b.loaded(l).is_err());
    assert_eq!(decide(input(), b.slot(), enough()), Route::WaitLease);
    b.stopped(l).unwrap();
    assert_eq!(b.slot(), Slot::Idle);
}
#[test]
fn hot_or_low_vram_denies_run() {
    let mut res = enough();
    res.gpu_temp_c = 86;
    assert_eq!(
        decide(input(), Slot::Ready(Model::Fast4B), res),
        Route::ResourceWait
    );
    res.gpu_temp_c = 50;
    res.vram_free_mib = 127;
    assert_eq!(
        decide(input(), Slot::Ready(Model::Fast4B), res),
        Route::ResourceWait
    );
}
