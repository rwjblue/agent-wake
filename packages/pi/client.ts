import { execFile, execFileSync } from "node:child_process";
import { isAbsolute, resolve } from "node:path";
import type { ParsedScheduleSpec, SessionRef } from "./guards.ts";

export type LocalReadiness =
  | "unknown"
  | "ready"
  | "busy"
  | "draft"
  | "waiting_approval"
  | "ui_prompt"
  | "queued_input"
  | "preflight"
  | "staged_revert"
  | "host_reserved"
  | "cooldown"
  | "draft_unknown";

export type Policy = "inbox_only" | "notify" | "wake_if_open" | "resume_if_closed";
export type ObservedEvidence =
  | "host_enqueue_accepted"
  | "host_turn_started"
  | "payload_marker_observed"
  | "provider_response_observed";
export type TurnOutcome = "completed" | "failed" | "aborted" | "unknown";

export interface AgentWakeErrorBody {
  code: string;
  message: string;
  retryable: boolean;
  details?: Record<string, unknown>;
}

export class AgentWakeError extends Error {
  readonly code: string;
  readonly retryable: boolean;
  readonly details?: Record<string, unknown>;

  constructor(body: AgentWakeErrorBody) {
    super(body.message);
    this.name = "AgentWakeError";
    this.code = body.code;
    this.retryable = body.retryable;
    this.details = body.details;
  }
}

export interface AgentWakeClientConfig {
  bin: string;
  stateDir?: string;
  profile: string;
  boundAdapter?: string;
}

export interface BoundAgentScope {
  consumerId: string;
  sessionRef: SessionRef;
}

export interface Capabilities {
  pull: boolean;
  notify_passive: boolean;
  notify_next_turn: boolean;
  same_chat_wake: boolean;
  closed_session_resume: boolean;
  draft_detection: boolean;
  confirmation_threshold: ObservedEvidence;
}

export interface ConsumerBaseline {
  cursor: number;
  unread_count: number;
  new_unread_count: number;
  wake_baseline_id: number;
}

export interface HandoffAttemptInfo {
  attempt_id: string;
  consumer_id: string;
  occurrence_id?: string | null;
  delivery_ids: number[];
  wake_nonce: string;
  notice_text: string;
}

export interface SessionAttachResponse {
  protocol_version: number;
  ok: true;
  store_incarnation_id: string;
  attachment_id: string;
  binding_revision: number;
  owner_epoch: number;
  session_lease: "owner" | "standby";
  continuity_token: string;
  lease_expires_at: string;
  session_stopped: boolean;
  requires_reopen?: boolean;
  handoff_attempt_id?: string | null;
  handoff_attempt?: HandoffAttemptInfo | null;
  detached_resume_delivery_ids?: number[];
  baselines: Record<string, ConsumerBaseline>;
}

export type ExclusionMechanism = "sqlite_delete_shared_exclusive" | "flock_continuous";

export interface TerminalSurfaceHint {
  surface_kind: string;
  surface_context: Record<string, string>;
}

export interface TmuxSessionIdentity {
  session_id?: string;
  session_name?: string;
}

export interface DetectTerminalSurfaceOptions {
  resolveTmuxSession?: (params: {
    socketPath?: string;
    paneId?: string;
    tmuxEnv: string;
    env: NodeJS.ProcessEnv;
  }) => TmuxSessionIdentity | undefined;
}

function queryTmuxSessionIdentity(params: {
  socketPath?: string;
  paneId?: string;
  tmuxEnv: string;
  env: NodeJS.ProcessEnv;
}): TmuxSessionIdentity | undefined {
  // Pass `-u` so UTF-8 session names survive cleanly even under a scrubbed C locale.
  const args: string[] = ["-u"];
  if (params.socketPath) {
    args.push("-S", params.socketPath);
  }
  args.push("display-message", "-p");
  if (params.paneId) {
    args.push("-t", params.paneId);
  }
  // Use ASCII space (never \t, which tmux sanitizes to '_' in the C locale).
  // tmux #{session_id} is always `$<digits>` so splitting on the first space
  // preserves spaces inside #{session_name}.
  args.push("#{session_id} #{session_name}");

  const childEnv: NodeJS.ProcessEnv = {};
  const pathVar = params.env.PATH ?? process.env.PATH;
  if (pathVar) childEnv.PATH = pathVar;
  const homeVar = params.env.HOME ?? process.env.HOME;
  if (homeVar) childEnv.HOME = homeVar;
  if (!params.paneId) {
    childEnv.TMUX = params.tmuxEnv;
  }

  try {
    const raw = execFileSync("tmux", args, {
      cwd: "/",
      env: childEnv,
      encoding: "utf8",
      timeout: 1_500,
      stdio: ["ignore", "pipe", "ignore"],
    });
    const line = raw.replace(/\r?\n$/, "");
    if (!line) return undefined;
    const sep = line.indexOf(" ");
    const sessionId = (sep >= 0 ? line.slice(0, sep) : line).trim();
    const sessionName = (sep >= 0 ? line.slice(sep + 1) : "").trim();
    if (!sessionId && !sessionName) return undefined;
    return {
      ...(sessionId ? { session_id: sessionId } : {}),
      ...(sessionName ? { session_name: sessionName } : {}),
    };
  } catch {
    return undefined;
  }
}

export function detectTerminalSurface(
  env: NodeJS.ProcessEnv = process.env,
  options?: DetectTerminalSurfaceOptions,
): TerminalSurfaceHint | undefined {
  const rexSession = env.REX_SESSION?.trim();
  const rexBlock = env.REX_BLOCK?.trim();
  if (rexSession || rexBlock) {
    const ctx: Record<string, string> = {};
    if (rexSession) ctx.session_id = rexSession;
    if (rexBlock) ctx.block_id = rexBlock;
    const rexServer = env.REX_SERVER?.trim();
    if (rexServer) ctx.server = rexServer;
    return { surface_kind: "rex", surface_context: ctx };
  }

  const tmux = env.TMUX?.trim();
  if (tmux) {
    const ctx: Record<string, string> = {};
    const rawSocket = tmux.split(",")[0]?.trim();
    const socketPath = rawSocket && rawSocket.startsWith("/") ? rawSocket : undefined;
    if (socketPath) ctx.socket_path = socketPath;
    const tmuxPane = env.TMUX_PANE?.trim() || undefined;
    if (tmuxPane) ctx.pane_id = tmuxPane;
    const resolver = options?.resolveTmuxSession ?? queryTmuxSessionIdentity;
    const resolved = resolver({ socketPath, paneId: tmuxPane, tmuxEnv: tmux, env });
    if (resolved?.session_id) ctx.session_id = resolved.session_id;
    if (resolved?.session_name) ctx.session_name = resolved.session_name;
    return { surface_kind: "tmux", surface_context: ctx };
  }

  const zellijSession = env.ZELLIJ_SESSION_NAME?.trim();
  const zellij = env.ZELLIJ?.trim();
  if (zellijSession || zellij) {
    const ctx: Record<string, string> = {};
    if (zellijSession) ctx.session_name = zellijSession;
    const zellijPane = env.ZELLIJ_PANE_ID?.trim();
    if (zellijPane) ctx.pane_id = zellijPane;
    return { surface_kind: "zellij", surface_context: ctx };
  }

  const termProgram = env.TERM_PROGRAM?.trim().toLowerCase();
  if (termProgram === "ghostty" || env.GHOSTTY_RESOURCES_DIR?.trim()) {
    return { surface_kind: "ghostty", surface_context: { term_program: "ghostty" } };
  }

  return undefined;
}

export interface SessionRegistrationRecord {
  session_ref: SessionRef;
  consumer_id: string;
  workspace_path: string;
  session_path: string;
  exclusion_key: string;
  exclusion_mechanism: ExclusionMechanism;
  launcher_id?: string | null;
  surface_kind?: string | null;
  surface_context?: Record<string, unknown> | null;
  archived: boolean;
  registered_at?: string;
  created_at?: string;
  updated_at: string;
}

export interface ResumeRegisterResponse {
  protocol_version: number;
  ok: true;
  store_incarnation_id: string;
  registration: SessionRegistrationRecord;
}

export interface ResumePendingCandidate {
  delivery_id: number;
  occurrence_id: string;
  resume_grant_id: string;
  consumer_id: string;
  session_ref: SessionRef;
  grace_until: string;
  expires_at?: string | null;
  status: string;
  reason?: string | null;
  launcher_id?: string | null;
  resolved_launcher_id?: string | null;
  launch_mode?: "supervised" | "detached" | null;
  surface_kind?: string | null;
}

export interface ResumePendingResponse {
  protocol_version: number;
  ok: true;
  store_health: string;
  daemon_phase: string;
  store_incarnation_id?: string | null;
  candidates: ResumePendingCandidate[];
}

export interface SessionHeartbeatResponse {
  protocol_version: number;
  ok: true;
  attachment_id: string;
  binding_revision: number;
  owner_epoch: number;
  session_lease: "owner" | "standby";
  lease_expires_at: string;
  local_readiness: LocalReadiness;
  session_stopped: boolean;
}

export interface SessionRebindResponse {
  protocol_version: number;
  ok: true;
  store_incarnation_id: string;
  attachment_id: string;
  binding_revision: number;
  owner_epoch: number;
  session_lease: "owner" | "standby";
  requires_reopen: boolean;
  baselines: Record<string, ConsumerBaseline>;
}

export interface SessionDetachResponse {
  protocol_version: number;
  ok: true;
  session_lease_released: boolean;
}

export interface SessionStopResponse {
  protocol_version: number;
  ok: true;
  session_ref: SessionRef;
  session_stopped: boolean;
  stopped_at?: string;
  stopped_reason?: string;
}

export interface SnapshotResponse {
  protocol_version: number;
  ok: true;
  store_health: string;
  daemon_phase: string;
  store_incarnation_id?: string | null;
  cursor?: number;
  unread_count?: number;
  new_unread_count?: number;
  active_timers?: number;
  retry_after_ms?: number;
}

export interface InboxDeliverySummary {
  delivery_id: number;
  event_id: string;
  consumer_id: string;
  producer_namespace: string;
  requested_policy: Policy;
  effective_policy: Policy;
  quarantine_reason?: string | null;
  downgrade_reason?: string | null;
  target_kind: string;
  occurrence_id?: string | null;
  wake_status: string;
  kind: string;
  occurred_at: string;
  subject_ref: string;
  summary: string;
  accepted_at: string;
  acked_at?: string | null;
}

export interface InboxListResponse {
  protocol_version: number;
  ok: true;
  store_health?: string;
  daemon_phase?: string;
  store_incarnation_id?: string | null;
  deliveries?: InboxDeliverySummary[];
  has_more?: boolean;
  next_after_cursor?: number;
}

export interface InboxDeliveryDetail {
  delivery_id: number;
  event_id: string;
  consumer_id: string;
  producer_namespace: string;
  requested_policy: Policy;
  effective_policy: Policy;
  target_kind: string;
  pinned_session_ref?: SessionRef | null;
  quarantine_reason?: string | null;
  downgrade_reason?: string | null;
  occurrence_id?: string | null;
  wake_status: string;
  kind: string;
  occurred_at: string;
  subject_ref: string;
  summary: string;
  details: Record<string, unknown>;
  acked_at?: string | null;
}

export interface InboxShowResponse {
  protocol_version: number;
  ok: true;
  store_health?: string;
  daemon_phase?: string;
  store_incarnation_id?: string | null;
  delivery?: InboxDeliveryDetail | null;
}

export interface AckResponse {
  protocol_version: number;
  ok: true;
  store_incarnation_id: string;
  acknowledged: number[];
  already_acked: number[];
  not_found: number[];
}

export interface ScheduleTimerResponse {
  protocol_version: number;
  ok: true;
  store_incarnation_id: string;
  timer_id: string;
  occurrence_id: string;
  consumer_id: string;
  pinned_session_ref: SessionRef | null;
  requested_policy: Policy;
  fire_at: string;
  grace_seconds: number;
  grace_until: string;
  expires_at: string | null;
  allow_late_open_wake: boolean;
  state: string;
  duplicate: boolean;
}

export interface TimerSummary {
  timer_id: string;
  occurrence_id: string;
  consumer_id: string;
  target_kind: string;
  pinned_session_ref: SessionRef | null;
  requested_policy: Policy;
  fire_at: string;
  grace_seconds: number;
  grace_until: string;
  expires_at: string | null;
  allow_late_open_wake: boolean;
  state: string;
  kind: string;
  subject_ref: string;
  summary: string;
  created_at: string;
  settled_at: string | null;
  delivery_id: number | null;
  downgrade_reason?: string;
}

export interface TimerListResponse {
  protocol_version: number;
  ok: true;
  store_health?: string;
  daemon_phase?: string;
  store_incarnation_id?: string | null;
  timers?: TimerSummary[];
  has_more?: boolean;
  next_after_fire_at?: string;
  next_after_timer_id?: string;
}

export interface CancelTimerResponse {
  protocol_version: number;
  ok: true;
  store_incarnation_id: string;
  timer_id: string;
  occurrence_id: string;
  state: string;
  settled_at: string;
}

export interface WakeClaimResponse {
  protocol_version: number;
  ok: true;
  claimed: boolean;
  deferred?: boolean;
  defer_reason?: string;
  attempt_id?: string;
  state?: string;
  wake_nonce?: string;
  delivery_ids: number[];
  notice_text?: string;
}

export interface WakeDeferResponse {
  protocol_version: number;
  ok: true;
  deferred: boolean;
  consumer_id: string;
  reason: string;
  pending_count: number;
}

export interface WakeMarkDispatchingResponse {
  protocol_version: number;
  ok: true;
  attempt_id: string;
  state: string;
  reason?: string;
}

export interface WakeReleaseUnsentResponse {
  protocol_version: number;
  ok: true;
  attempt_id: string;
  state: string;
  released_delivery_ids: number[];
}

export interface WakeReportResponse {
  protocol_version: number;
  ok: true;
  attempt_id: string;
  state: string;
  released_delivery_ids?: number[];
  suppressed_delivery_ids?: number[];
  unread_count?: number;
}

export interface WakeConfirmResponse {
  protocol_version: number;
  ok: true;
  attempt_id: string;
  state: string;
  confirmed_delivery_ids: number[];
}

export interface WakeTurnSettledResponse {
  protocol_version: number;
  ok: true;
  attempt_id: string;
  state: string;
  turn_outcome: TurnOutcome;
}

export interface WakeRecoverResponse {
  protocol_version: number;
  ok: true;
  attempt_id: string;
  state: string;
  suppressed_delivery_ids?: number[];
  requeued_delivery_ids?: number[];
}

export interface WakeDiagnosticsResponse {
  protocol_version: number;
  ok: true;
  store_health: string;
  daemon_phase: string;
  store_incarnation_id?: string | null;
  sessions: Array<{
    session_ref: SessionRef;
    owner_attachment_id?: string | null;
    owner_epoch: number;
    owner_lease_expired: boolean;
    session_stopped: boolean;
    stopped_reason?: string | null;
    active_attachments: Array<{
      attachment_id: string;
      binding_revision: number;
      role: "owner" | "standby";
      local_readiness: LocalReadiness;
      requires_reopen: boolean;
    }>;
    interrupted_attempts: Array<{
      attempt_id: string;
      consumer_id: string;
      state: string;
      delivery_ids: number[];
    }>;
  }>;
  pending_work: Array<{
    consumer_id: string;
    unread_count: number;
    pending_wake_count: number;
    claimed_count: number;
    dispatching_count: number;
    admitted_count: number;
    confirmed_count: number;
    suppressed_unconfirmed_count: number;
    interrupted_count: number;
    failed_terminal_count: number;
  }>;
  suppressed_attempts: Array<{
    attempt_id?: string | null;
    consumer_id: string;
    category: string;
    reason: string;
    delivery_ids: number[];
  }>;
}

export interface SchedulerStatusResponse {
  protocol_version: number;
  ok: true;
  wake_profile: string;
  daemon_phase: string;
  lock_held: boolean;
  pid?: number;
  next_fire_at?: string;
  active_timers: number;
}

export interface SchedulerStartResponse {
  protocol_version: number;
  ok: true;
  wake_profile: string;
  started: boolean;
  pid: number;
  daemon_phase: string;
}

export interface SchedulerStopResponse {
  protocol_version: number;
  ok: true;
  wake_profile: string;
  stopped: boolean;
  pid?: number;
  daemon_phase: string;
}

export interface SchedulerTickResponse {
  protocol_version: number;
  ok: true;
  observed_at: string;
  fired: Array<{
    timer_id: string;
    occurrence_id: string;
    consumer_id: string;
    delivery_id: number;
    event_id: string;
  }>;
  expired: Array<{ timer_id: string; occurrence_id: string; consumer_id: string }>;
  grants_revoked: number;
}

const SCRUBBED_IDENTITY_ENV_VARS = [
  "AGENT_WAKE_AS_PRODUCER",
  "AGENT_WAKE_AS_BOUND_CALLER",
  "AGENT_WAKE_AS_BOUND_ADAPTER",
  "AGENT_WAKE_BOUND_CONSUMER",
  "AGENT_WAKE_BOUND_HARNESS",
  "AGENT_WAKE_BOUND_HOST_PROFILE",
  "AGENT_WAKE_BOUND_SESSION_ID",
  "AGENT_WAKE_RESUME_HANDOFF_TOKEN",
  "AGENT_WAKE_RESUME_ATTEMPT_ID",
  "AGENT_WAKE_RESUME_TARGET_SESSION_ID",
  "AGENT_WAKE_RESUME_EXCLUSION_KEY",
  "AGENT_WAKE_RESUME_LOCK_HELD",
] as const;

export function buildChildEnv(baseEnv: NodeJS.ProcessEnv = process.env): NodeJS.ProcessEnv {
  const env: NodeJS.ProcessEnv = { ...baseEnv };
  for (const key of SCRUBBED_IDENTITY_ENV_VARS) {
    delete env[key];
  }
  return env;
}

export function clientConfigFromEnv(): AgentWakeClientConfig {
  const rawBin = process.env.AGENT_WAKE_BIN?.trim();
  const rawStateDir = process.env.AGENT_WAKE_STATE_DIR?.trim();
  return {
    bin: rawBin || "agent-wake",
    stateDir: rawStateDir ? resolve(rawStateDir) : undefined,
    profile: process.env.AGENT_WAKE_PROFILE?.trim() || "default",
    boundAdapter: process.env.AGENT_WAKE_AS_BOUND_ADAPTER?.trim() || undefined,
  };
}

export class AgentWakeClient {
  readonly config: AgentWakeClientConfig;

  constructor(config: AgentWakeClientConfig = clientConfigFromEnv()) {
    this.config = {
      ...config,
      stateDir: config.stateDir ? resolve(config.stateDir) : undefined,
    };
  }

  private baseArgs(scope?: BoundAgentScope | "adapter"): string[] {
    const args: string[] = [];
    if (this.config.stateDir) {
      args.push("--state-dir", this.config.stateDir);
    }
    if (this.config.profile) {
      args.push("--profile", this.config.profile);
    }
    if (scope === "adapter") {
      if (this.config.boundAdapter) {
        args.push("--as-bound-adapter", this.config.boundAdapter);
      }
    } else if (scope) {
      args.push(
        "--as-bound-consumer",
        scope.consumerId,
        "--bound-harness",
        scope.sessionRef.harness,
        "--bound-host-profile",
        scope.sessionRef.host_profile,
        "--bound-session-id",
        scope.sessionRef.session_id,
      );
    }
    return args;
  }

  private execJson<T>(
    args: string[],
    stdinPayload?: string,
    signal?: AbortSignal,
    timeoutMs = 10_000,
  ): Promise<T> {
    if (this.config.bin !== "agent-wake" && !isAbsolute(this.config.bin)) {
      return Promise.reject(
        new AgentWakeError({
          code: "invalid_config",
          message: `AGENT_WAKE_BIN must be an absolute path when set (got relative path '${this.config.bin}').`,
          retryable: false,
        }),
      );
    }
    return new Promise((resolvePromise, reject) => {
      const child = execFile(
        this.config.bin,
        args,
        {
          cwd: "/",
          env: buildChildEnv(),
          encoding: "utf8",
          maxBuffer: 4 * 1024 * 1024,
          timeout: timeoutMs,
          signal,
        },
        (error, stdout, stderr) => {
          const raw = stdout.trim();
          if (raw) {
            try {
              const parsed = JSON.parse(raw) as Record<string, unknown>;
              if (parsed && typeof parsed === "object" && parsed.ok === false && parsed.error) {
                const err = parsed.error as AgentWakeErrorBody;
                reject(
                  new AgentWakeError({
                    code: typeof err.code === "string" ? err.code : "unknown_error",
                    message: typeof err.message === "string" ? err.message : "Agent Wake error",
                    retryable: Boolean(err.retryable),
                    details:
                      err.details && typeof err.details === "object"
                        ? (err.details as Record<string, unknown>)
                        : undefined,
                  }),
                );
                return;
              }
              if (!error || parsed.ok === true) {
                resolvePromise(parsed as T);
                return;
              }
            } catch {
              // Fall through to process error reporting below.
            }
          }
          if (error) {
            const detail = stderr.trim() || error.message;
            reject(
              new AgentWakeError({
                code: "cli_exec_failed",
                message: `Failed to execute \`${this.config.bin}\`: ${detail}`,
                retryable: false,
              }),
            );
            return;
          }
          reject(
            new AgentWakeError({
              code: "invalid_cli_output",
              message: `\`${this.config.bin}\` returned empty or non-JSON output.`,
              retryable: false,
            }),
          );
        },
      );
      if (stdinPayload !== undefined && child.stdin) {
        // Ignore asynchronous EPIPE/ERR_STREAM_DESTROYED when the child exits before reading stdin;
        // the execFile callback still reports the child exit failure cleanly.
        child.stdin.on("error", () => {});
        child.stdin.end(stdinPayload);
      }
    });
  }

  wire<T>(
    op: string,
    fields: Record<string, unknown>,
    options: { scope?: BoundAgentScope | "adapter"; signal?: AbortSignal } = {},
  ): Promise<T> {
    const frame: Record<string, unknown> = {
      protocol_version: 1,
      op,
      wake_profile: this.config.profile,
      ...fields,
    };
    const args = [...this.baseArgs(options.scope), "wire"];
    return this.execJson<T>(args, JSON.stringify(frame), options.signal);
  }

  schedulerStatus(signal?: AbortSignal): Promise<SchedulerStatusResponse> {
    return this.execJson<SchedulerStatusResponse>(
      [...this.baseArgs(), "--json", "scheduler", "status"],
      undefined,
      signal,
    );
  }

  schedulerStart(pollIntervalMs?: number, signal?: AbortSignal): Promise<SchedulerStartResponse> {
    const args = [...this.baseArgs(), "--json", "scheduler", "start"];
    if (pollIntervalMs !== undefined) {
      args.push("--poll-interval-ms", String(pollIntervalMs));
    }
    return this.execJson<SchedulerStartResponse>(args, undefined, signal);
  }

  schedulerStop(signal?: AbortSignal): Promise<SchedulerStopResponse> {
    return this.execJson<SchedulerStopResponse>(
      [...this.baseArgs(), "--json", "scheduler", "stop"],
      undefined,
      signal,
    );
  }

  schedulerTick(signal?: AbortSignal): Promise<SchedulerTickResponse> {
    return this.execJson<SchedulerTickResponse>(
      [...this.baseArgs(), "--json", "scheduler", "tick"],
      undefined,
      signal,
    );
  }

  sessionAttach(
    params: {
      session_ref: SessionRef;
      consumer_ids: string[];
      attach_mode: "ordinary_reopen" | "reconnect" | "resume_handoff";
      continuity_token?: string;
      handoff_token?: string;
      expected_store_incarnation_id?: string;
      surface_mode: string;
      surface_visibility: "active_view" | "background_tab" | "headless_owned" | "server_only";
      capabilities: Capabilities;
      local_readiness: LocalReadiness;
      guard_reason?: string;
      lease_ttl_seconds: number;
    },
    signal?: AbortSignal,
  ): Promise<SessionAttachResponse> {
    const fields: Record<string, unknown> = {
      session_ref: params.session_ref,
      consumer_ids: params.consumer_ids,
      attach_mode: params.attach_mode,
      surface_mode: params.surface_mode,
      surface_visibility: params.surface_visibility,
      capabilities: params.capabilities,
      local_readiness: params.local_readiness,
      lease_ttl_seconds: params.lease_ttl_seconds,
    };
    if (params.continuity_token) fields.continuity_token = params.continuity_token;
    if (params.handoff_token) fields.handoff_token = params.handoff_token;
    if (params.expected_store_incarnation_id) {
      fields.expected_store_incarnation_id = params.expected_store_incarnation_id;
    }
    if (params.guard_reason) fields.guard_reason = params.guard_reason;
    return this.wire<SessionAttachResponse>("session.attach", fields, { scope: "adapter", signal });
  }

  resumeRegister(
    params: {
      session_ref: SessionRef;
      consumer_id: string;
      workspace_path: string;
      session_path?: string;
      exclusion_key: string;
      exclusion_mechanism: ExclusionMechanism;
      launcher_id?: string;
      surface_kind?: string;
      surface_context?: Record<string, unknown>;
      archived?: boolean;
    },
    signal?: AbortSignal,
  ): Promise<ResumeRegisterResponse> {
    const fields: Record<string, unknown> = {
      session_ref: params.session_ref,
      consumer_id: params.consumer_id,
      workspace_path: params.workspace_path,
      session_path: params.session_path ?? "",
      exclusion_key: params.exclusion_key,
      exclusion_mechanism: params.exclusion_mechanism,
    };
    if (params.launcher_id) fields.launcher_id = params.launcher_id;
    if (params.surface_kind) fields.surface_kind = params.surface_kind;
    if (params.surface_context) fields.surface_context = params.surface_context;
    if (params.archived !== undefined) fields.archived = params.archived;
    return this.wire<ResumeRegisterResponse>("resume.register", fields, {
      scope: "adapter",
      signal,
    });
  }

  resumePending(signal?: AbortSignal): Promise<ResumePendingResponse> {
    return this.wire<ResumePendingResponse>("resume.pending", {}, { scope: "adapter", signal });
  }

  sessionHeartbeat(
    params: {
      expected_store_incarnation_id: string;
      attachment_id: string;
      binding_revision: number;
      owner_epoch: number;
      request_ownership?: boolean;
      local_readiness?: LocalReadiness;
      guard_reason?: string;
      surface_visibility?: "active_view" | "background_tab" | "headless_owned" | "server_only";
      lease_ttl_seconds?: number;
    },
    signal?: AbortSignal,
  ): Promise<SessionHeartbeatResponse> {
    const fields: Record<string, unknown> = {
      expected_store_incarnation_id: params.expected_store_incarnation_id,
      attachment_id: params.attachment_id,
      binding_revision: params.binding_revision,
      owner_epoch: params.owner_epoch,
      request_ownership: Boolean(params.request_ownership),
    };
    if (params.local_readiness) fields.local_readiness = params.local_readiness;
    if (params.guard_reason) fields.guard_reason = params.guard_reason;
    if (params.surface_visibility) fields.surface_visibility = params.surface_visibility;
    if (params.lease_ttl_seconds !== undefined) fields.lease_ttl_seconds = params.lease_ttl_seconds;
    return this.wire<SessionHeartbeatResponse>("session.heartbeat", fields, {
      scope: "adapter",
      signal,
    });
  }

  sessionRebind(
    params: {
      expected_store_incarnation_id: string;
      attachment_id: string;
      binding_revision: number;
      owner_epoch: number;
      consumer_ids: string[];
      requires_reopen?: boolean;
    },
    signal?: AbortSignal,
  ): Promise<SessionRebindResponse> {
    return this.wire<SessionRebindResponse>(
      "session.rebind",
      {
        expected_store_incarnation_id: params.expected_store_incarnation_id,
        attachment_id: params.attachment_id,
        binding_revision: params.binding_revision,
        owner_epoch: params.owner_epoch,
        consumer_ids: params.consumer_ids,
        requires_reopen: Boolean(params.requires_reopen),
      },
      { scope: "adapter", signal },
    );
  }

  sessionDetach(
    params: {
      expected_store_incarnation_id: string;
      attachment_id: string;
      binding_revision: number;
      owner_epoch: number;
      reason?: string;
    },
    signal?: AbortSignal,
  ): Promise<SessionDetachResponse> {
    const fields: Record<string, unknown> = {
      expected_store_incarnation_id: params.expected_store_incarnation_id,
      attachment_id: params.attachment_id,
      binding_revision: params.binding_revision,
      owner_epoch: params.owner_epoch,
    };
    if (params.reason) fields.reason = params.reason;
    return this.wire<SessionDetachResponse>("session.detach", fields, { scope: "adapter", signal });
  }

  sessionStop(
    params: {
      expected_store_incarnation_id: string;
      session_ref: SessionRef;
      reason?: string;
    },
    signal?: AbortSignal,
  ): Promise<SessionStopResponse> {
    const fields: Record<string, unknown> = {
      expected_store_incarnation_id: params.expected_store_incarnation_id,
      session_ref: params.session_ref,
    };
    if (params.reason) fields.reason = params.reason;
    return this.wire<SessionStopResponse>("session.stop", fields, { scope: "adapter", signal });
  }

  sessionClearStop(
    params: {
      expected_store_incarnation_id: string;
      session_ref: SessionRef;
      source: "human_turn" | "operator_clear";
    },
    signal?: AbortSignal,
  ): Promise<SessionStopResponse> {
    return this.wire<SessionStopResponse>(
      "session.clear_stop",
      {
        expected_store_incarnation_id: params.expected_store_incarnation_id,
        session_ref: params.session_ref,
        source: params.source,
      },
      { scope: "adapter", signal },
    );
  }

  snapshot(
    consumerId: string,
    afterCursor?: number,
    options: { scope?: BoundAgentScope | "adapter"; signal?: AbortSignal } = {},
  ): Promise<SnapshotResponse> {
    const fields: Record<string, unknown> = { consumer_id: consumerId };
    if (afterCursor !== undefined) fields.after_cursor = afterCursor;
    return this.wire<SnapshotResponse>("events.snapshot", fields, options);
  }

  inboxList(
    params: {
      consumer_id: string;
      after_cursor?: number;
      limit?: number;
      include_acked?: boolean;
    },
    options: { scope?: BoundAgentScope; signal?: AbortSignal } = {},
  ): Promise<InboxListResponse> {
    const fields: Record<string, unknown> = { consumer_id: params.consumer_id };
    if (params.after_cursor !== undefined) fields.after_cursor = params.after_cursor;
    if (params.limit !== undefined) fields.limit = params.limit;
    if (params.include_acked !== undefined) fields.include_acked = params.include_acked;
    return this.wire<InboxListResponse>("events.list", fields, options);
  }

  inboxShow(
    params: {
      consumer_id: string;
      delivery_id: number;
    },
    options: { scope?: BoundAgentScope; signal?: AbortSignal } = {},
  ): Promise<InboxShowResponse> {
    return this.wire<InboxShowResponse>(
      "events.show",
      { consumer_id: params.consumer_id, delivery_id: params.delivery_id },
      options,
    );
  }

  inboxAck(
    params: {
      expected_store_incarnation_id: string;
      consumer_id: string;
      delivery_ids: number[];
    },
    options: { scope?: BoundAgentScope; signal?: AbortSignal } = {},
  ): Promise<AckResponse> {
    return this.wire<AckResponse>("events.ack", params, options);
  }

  scheduleTimer(
    params: {
      request_id: string;
      consumer_id: string;
      pinned_session_ref: SessionRef;
      schedule_spec: ParsedScheduleSpec;
      policy: Policy;
      grace_seconds?: number;
      expires_at?: string;
      expire_after_seconds?: number;
      allow_late_open_wake?: boolean;
      payload: {
        kind: string;
        subject_ref: string;
        summary: string;
        details?: Record<string, unknown>;
      };
    },
    options: { scope?: BoundAgentScope; signal?: AbortSignal } = {},
  ): Promise<ScheduleTimerResponse> {
    const fields: Record<string, unknown> = {
      request_id: params.request_id,
      consumer_id: params.consumer_id,
      pinned_session_ref: params.pinned_session_ref,
      schedule_spec: params.schedule_spec,
      policy: params.policy,
      payload: params.payload,
    };
    if (params.grace_seconds !== undefined) fields.grace_seconds = params.grace_seconds;
    if (params.expires_at !== undefined) fields.expires_at = params.expires_at;
    if (params.expire_after_seconds !== undefined) {
      fields.expire_after_seconds = params.expire_after_seconds;
    }
    if (params.allow_late_open_wake !== undefined) {
      fields.allow_late_open_wake = params.allow_late_open_wake;
    }
    return this.wire<ScheduleTimerResponse>("timers.schedule", fields, options);
  }

  listTimers(
    params: {
      consumer_id: string;
      include_settled?: boolean;
      state?: string;
      limit?: number;
      after_fire_at?: string;
      after_timer_id?: string;
    },
    options: { scope?: BoundAgentScope; signal?: AbortSignal } = {},
  ): Promise<TimerListResponse> {
    const fields: Record<string, unknown> = { consumer_id: params.consumer_id };
    if (params.include_settled !== undefined) fields.include_settled = params.include_settled;
    if (params.state !== undefined) fields.state = params.state;
    if (params.limit !== undefined) fields.limit = params.limit;
    if (params.after_fire_at !== undefined) fields.after_fire_at = params.after_fire_at;
    if (params.after_timer_id !== undefined) fields.after_timer_id = params.after_timer_id;
    return this.wire<TimerListResponse>("timers.list", fields, options);
  }

  cancelTimer(
    params: {
      expected_store_incarnation_id: string;
      timer_id: string;
    },
    options: { scope?: BoundAgentScope; signal?: AbortSignal } = {},
  ): Promise<CancelTimerResponse> {
    return this.wire<CancelTimerResponse>("timers.cancel", params, options);
  }

  wakeClaim(
    params: {
      expected_store_incarnation_id: string;
      attachment_id: string;
      binding_revision: number;
      owner_epoch: number;
      consumer_id: string;
      local_readiness: LocalReadiness;
      guard_reason?: string;
      claim_ttl_seconds?: number;
    },
    signal?: AbortSignal,
  ): Promise<WakeClaimResponse> {
    const fields: Record<string, unknown> = {
      expected_store_incarnation_id: params.expected_store_incarnation_id,
      attachment_id: params.attachment_id,
      binding_revision: params.binding_revision,
      owner_epoch: params.owner_epoch,
      consumer_id: params.consumer_id,
      local_readiness: params.local_readiness,
    };
    if (params.guard_reason) fields.guard_reason = params.guard_reason;
    if (params.claim_ttl_seconds !== undefined) fields.claim_ttl_seconds = params.claim_ttl_seconds;
    return this.wire<WakeClaimResponse>("wake.claim", fields, { scope: "adapter", signal });
  }

  wakeDefer(
    params: {
      expected_store_incarnation_id: string;
      attachment_id: string;
      binding_revision: number;
      owner_epoch: number;
      consumer_id: string;
      reason: string;
    },
    signal?: AbortSignal,
  ): Promise<WakeDeferResponse> {
    return this.wire<WakeDeferResponse>("wake.defer", params, { scope: "adapter", signal });
  }

  wakeMarkDispatching(
    params: {
      expected_store_incarnation_id: string;
      attempt_id: string;
      attachment_id: string;
      binding_revision: number;
      owner_epoch: number;
    },
    signal?: AbortSignal,
  ): Promise<WakeMarkDispatchingResponse> {
    return this.wire<WakeMarkDispatchingResponse>("wake.mark_dispatching", params, {
      scope: "adapter",
      signal,
    });
  }

  wakeReleaseUnsent(
    params: {
      expected_store_incarnation_id: string;
      attempt_id: string;
      attachment_id: string;
      binding_revision: number;
      owner_epoch: number;
      reason: string;
    },
    signal?: AbortSignal,
  ): Promise<WakeReleaseUnsentResponse> {
    return this.wire<WakeReleaseUnsentResponse>("wake.release_unsent", params, {
      scope: "adapter",
      signal,
    });
  }

  wakeReport(
    params: {
      expected_store_incarnation_id: string;
      attempt_id: string;
      attachment_id: string;
      binding_revision: number;
      owner_epoch: number;
      outcome: "admitted" | "dropped" | "failed" | "unconfirmed";
      observed_evidence?: ObservedEvidence;
      host_ref?: string;
      error_code?: string;
      reason?: string;
      stop_session?: boolean;
    },
    signal?: AbortSignal,
  ): Promise<WakeReportResponse> {
    const fields: Record<string, unknown> = {
      expected_store_incarnation_id: params.expected_store_incarnation_id,
      attempt_id: params.attempt_id,
      attachment_id: params.attachment_id,
      binding_revision: params.binding_revision,
      owner_epoch: params.owner_epoch,
      outcome: params.outcome,
    };
    if (params.observed_evidence) fields.observed_evidence = params.observed_evidence;
    if (params.host_ref) fields.host_ref = params.host_ref;
    if (params.error_code) fields.error_code = params.error_code;
    if (params.reason) fields.reason = params.reason;
    if (params.stop_session !== undefined) fields.stop_session = params.stop_session;
    return this.wire<WakeReportResponse>("wake.report", fields, { scope: "adapter", signal });
  }

  wakeConfirm(
    params: {
      expected_store_incarnation_id: string;
      attempt_id: string;
      attachment_id: string;
      binding_revision: number;
      owner_epoch: number;
      observed_evidence: ObservedEvidence;
      correlation: {
        session_id: string;
        wake_nonce?: string;
        host_turn_id?: string;
      };
    },
    signal?: AbortSignal,
  ): Promise<WakeConfirmResponse> {
    return this.wire<WakeConfirmResponse>("wake.confirm", params, { scope: "adapter", signal });
  }

  wakeTurnSettled(
    params: {
      expected_store_incarnation_id: string;
      attempt_id: string;
      attachment_id: string;
      binding_revision: number;
      owner_epoch: number;
      turn_outcome: TurnOutcome;
      reason?: string;
    },
    signal?: AbortSignal,
  ): Promise<WakeTurnSettledResponse> {
    const fields: Record<string, unknown> = {
      expected_store_incarnation_id: params.expected_store_incarnation_id,
      attempt_id: params.attempt_id,
      attachment_id: params.attachment_id,
      binding_revision: params.binding_revision,
      owner_epoch: params.owner_epoch,
      turn_outcome: params.turn_outcome,
    };
    if (params.reason) fields.reason = params.reason;
    return this.wire<WakeTurnSettledResponse>("wake.turn_settled", fields, {
      scope: "adapter",
      signal,
    });
  }

  wakeRecover(
    params: {
      expected_store_incarnation_id: string;
      consumer_id: string;
      attempt_id: string;
      disposition: "dismiss" | "retry";
      verified_old_sender_stopped?: boolean;
    },
    signal?: AbortSignal,
  ): Promise<WakeRecoverResponse> {
    return this.wire<WakeRecoverResponse>("wake.recover", params, { signal });
  }

  wakeDiagnostics(
    params: {
      consumer_id?: string;
      session_ref?: SessionRef;
      limit?: number;
    },
    signal?: AbortSignal,
  ): Promise<WakeDiagnosticsResponse> {
    const fields: Record<string, unknown> = {};
    if (params.consumer_id) fields.consumer_id = params.consumer_id;
    if (params.session_ref) fields.session_ref = params.session_ref;
    if (params.limit !== undefined) fields.limit = params.limit;
    return this.wire<WakeDiagnosticsResponse>("wake.diagnostics", fields, {
      scope: "adapter",
      signal,
    });
  }
}
