pub mod launcher;
pub mod lock;
pub mod registry;
pub mod surface;

pub use launcher::{
    ResumeRunOptions, list_ready_resume_candidates, next_detached_attach_deadline_ms,
    run_pending_resumes, run_single_candidate, run_single_candidate_with_cancel,
    sweep_timed_out_detached_launches,
};
pub use lock::{
    WriterLockGuard, try_acquire_exclusive_writer_lock, try_acquire_shared_writer_lock,
    verify_exclusive_writer_lock_held,
};
pub use registry::{resume_claim, resume_list, resume_pending, resume_register, resume_unregister};
pub use surface::{
    CustomSurface, GhosttyPlatform, GhosttySurface, RexSurface, SurfaceLaunchError,
    SurfaceLaunchRequest, SurfaceLaunchResult, TerminalSurface, TmuxSurface, ZellijSurface,
    build_surface_adapter, resolve_surface_executable,
};
