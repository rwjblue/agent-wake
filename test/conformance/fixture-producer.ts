import { execFile, execFileSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";

export const REPO_ROOT = resolve(import.meta.dirname, "../..");
export const AGENT_WAKE_BIN =
  process.env.AGENT_WAKE_TEST_BIN || resolve(REPO_ROOT, "target/debug/agent-wake");

export type Policy = "inbox_only" | "notify" | "wake_if_open" | "resume_if_closed";
export type ObservedEvidence =
  | "host_enqueue_accepted"
  | "host_turn_started"
  | "payload_marker_observed"
  | "provider_response_observed";

export interface DeliveryRecord {
  delivery_id: number;
  event_id: string;
  consumer_id: string;
  producer_namespace: string;
  requested_policy: Policy;
  effective_policy: Policy;
  kind: string;
  subject_ref: string;
  summary: string;
  wake_status: string;
  acked_at: string | null;
}

export interface DiagnosticsResponse {
  protocol_version: number;
  ok: true;
  store_health: string;
  daemon_phase: string;
  store_incarnation_id?: string | null;
  sessions: Array<{
    session_ref: { harness: string; host_profile: string; session_id: string };
    owner_attachment_id?: string | null;
    owner_epoch: number;
    owner_lease_expired: boolean;
    session_stopped: boolean;
    stopped_reason?: string | null;
    active_attachments: Array<{
      attachment_id: string;
      binding_revision: number;
      role: "owner" | "standby";
      local_readiness: string;
      requires_reopen: boolean;
    }>;
    interrupted_attempts: Array<Record<string, unknown>>;
    last_confirmation?: {
      attempt_id: string;
      delivery_ids: number[];
      observed_evidence: ObservedEvidence;
      confirmed_at?: string;
      turn_outcome?: string | null;
    } | null;
    detached_launch?: {
      launch_id: string;
      surface_kind: string;
      state: string;
      delivery_id: number;
    } | null;
  }>;
  pending_work: Array<{
    consumer_id: string;
    unread_count: number;
    wakeable_count: number;
    interrupted_count?: number;
    resume_eligible_count?: number;
  }>;
  suppressed_attempts: Array<{
    attempt_id?: string | null;
    consumer_id: string;
    outcome: string;
    reason?: string | null;
    delivery_ids: number[];
  }>;
}

export interface SnapshotResult {
  store_health: string;
  daemon_phase: string;
  store_incarnation_id?: string | null;
  cursor?: number;
  unread_count?: number;
  new_unread_count?: number;
  active_timers?: number;
}

export function ensureAgentWakeBinary(): string {
  if (!existsSync(AGENT_WAKE_BIN)) {
    execFileSync("cargo", ["build", "--locked"], { cwd: REPO_ROOT, stdio: "inherit" });
  }
  return AGENT_WAKE_BIN;
}

export function buildCleanEnv(extra: Record<string, string> = {}): NodeJS.ProcessEnv {
  const env: NodeJS.ProcessEnv = { ...process.env };
  for (const key of [
    "AGENT_WAKE_STATE_DIR",
    "AGENT_WAKE_PROFILE",
    "AGENT_WAKE_AS_PRODUCER",
    "AGENT_WAKE_AS_BOUND_CALLER",
    "AGENT_WAKE_AS_BOUND_ADAPTER",
    "AGENT_WAKE_BOUND_CONSUMER",
    "AGENT_WAKE_BOUND_HARNESS",
    "AGENT_WAKE_BOUND_HOST_PROFILE",
    "AGENT_WAKE_BOUND_SESSION_ID",
  ]) {
    delete env[key];
  }
  return { ...env, ...extra };
}

export function runAgentWakeJsonSync(
  stateDir: string,
  args: string[],
  opts: { profile?: string; extraArgs?: string[] } = {},
): Record<string, unknown> {
  const bin = ensureAgentWakeBinary();
  const profile = opts.profile ?? "default";
  const argv = ["--state-dir", stateDir, "--profile", profile, "--json", ...(opts.extraArgs ?? []), ...args];
  const out = execFileSync(bin, argv, {
    encoding: "utf8",
    env: buildCleanEnv(),
  });
  return JSON.parse(out) as Record<string, unknown>;
}

export function runAgentWakeJson(
  stateDir: string,
  args: string[],
  opts: { profile?: string; extraArgs?: string[] } = {},
): Promise<Record<string, unknown>> {
  const bin = ensureAgentWakeBinary();
  const profile = opts.profile ?? "default";
  const argv = ["--state-dir", stateDir, "--profile", profile, "--json", ...(opts.extraArgs ?? []), ...args];
  return new Promise((resolvePromise, rejectPromise) => {
    execFile(bin, argv, { encoding: "utf8", env: buildCleanEnv(), maxBuffer: 4 * 1024 * 1024 }, (err, stdout, stderr) => {
      const trimmed = stdout.trim();
      let parsed: Record<string, unknown> | null = null;
      if (trimmed) {
        try {
          parsed = JSON.parse(trimmed) as Record<string, unknown>;
        } catch {
          parsed = null;
        }
      }
      if (err) {
        const msg = parsed?.error && typeof parsed.error === "object"
          ? JSON.stringify(parsed.error)
          : stderr.trim() || trimmed || err.message;
        rejectPromise(new Error(`agent-wake ${args.join(" ")} failed: ${msg}`));
        return;
      }
      resolvePromise(parsed ?? {});
    });
  });
}

export async function eventually<T>(
  predicate: () => T | Promise<T>,
  timeoutMs = 8_000,
  intervalMs = 30,
): Promise<NonNullable<T>> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = await predicate();
    if (val) return val as NonNullable<T>;
    await sleep(intervalMs);
  }
  throw new Error(`Condition not met within ${timeoutMs}ms`);
}

/**
 * Reusable external fixture producer driving the real unchanged `agent-wake` CLI binary.
 * Creates an isolated disposable state root, registers an external producer namespace,
 * publishes external events, ticks due timers separately, and inspects durable store state.
 */
export class FixtureProducer {
  readonly rootDir: string;
  readonly stateDir: string;
  readonly profile: string;
  readonly producerProfileName: string;
  readonly producerNamespace: string;
  readonly storeIncarnationId: string;
  private eventSeq = 0;

  private constructor(
    rootDir: string,
    stateDir: string,
    profile: string,
    producerProfileName: string,
    producerNamespace: string,
    storeIncarnationId: string,
  ) {
    this.rootDir = rootDir;
    this.stateDir = stateDir;
    this.profile = profile;
    this.producerProfileName = producerProfileName;
    this.producerNamespace = producerNamespace;
    this.storeIncarnationId = storeIncarnationId;
  }

  static create(prefix = "aw-conformance-"): FixtureProducer {
    ensureAgentWakeBinary();
    const rootDir = mkdtempSync(join(tmpdir(), prefix));
    const stateDir = join(rootDir, "state");
    mkdirSync(stateDir, { recursive: true });
    const init = runAgentWakeJsonSync(stateDir, ["init"]);
    const storeIncarnationId = String(init.store_incarnation_id ?? "");
    return new FixtureProducer(
      rootDir,
      stateDir,
      "default",
      "conformance-fixture",
      "conformance.fixture",
      storeIncarnationId,
    );
  }

  allowConsumer(consumerId: string, policyCeiling: Policy = "wake_if_open"): void {
    // Re-register with accumulated consumers by loading existing config if present.
    const cfgResp = runAgentWakeJsonSync(this.stateDir, ["config", "show"], { profile: this.profile }) as {
      config?: { producers?: Record<string, { allowed_consumers?: string[] }> };
    };
    const existing = cfgResp.config?.producers?.[this.producerProfileName]?.allowed_consumers ?? [];
    const consumers = Array.from(new Set([...existing, consumerId]));
    const args = [
      "config",
      "set-producer",
      this.producerProfileName,
      "--namespace",
      this.producerNamespace,
      "--policy-ceiling",
      policyCeiling,
    ];
    for (const c of consumers) {
      args.push("--allow-consumer", c);
    }
    runAgentWakeJsonSync(this.stateDir, args, { profile: this.profile });
  }

  /**
   * Publishes an external event via the registered fixture producer (`--as-producer`),
   * strictly separate from `agent-wake:timer` deliveries.
   */
  publishExternal(
    consumerId: string,
    opts: {
      summary: string;
      kind?: string;
      subjectRef?: string;
      policy?: Policy;
      idempotencyKey?: string;
      details?: Record<string, unknown>;
      useOperatorForResume?: boolean;
    },
  ): { delivery_id: number; event_id: string; effective_policy: Policy; producer_namespace: string } {
    this.eventSeq += 1;
    const policy = opts.policy ?? "wake_if_open";
    const key = opts.idempotencyKey ?? `fixture-${this.eventSeq}-${Date.now()}`;
    const args = [
      "events",
      "publish",
      "--consumer",
      consumerId,
      "--idempotency-key",
      key,
      "--policy",
      policy,
      "--kind",
      opts.kind ?? "conformance.external",
      "--occurred-at",
      new Date().toISOString(),
      "--subject-ref",
      opts.subjectRef ?? `fixture/item-${this.eventSeq}`,
      "--summary",
      opts.summary,
    ];
    if (opts.details) {
      args.push("--details", JSON.stringify(opts.details));
    }

    let extraArgs: string[];
    if (opts.useOperatorForResume || policy === "resume_if_closed") {
      extraArgs = ["--producer", this.producerNamespace];
    } else {
      this.allowConsumer(consumerId, "wake_if_open");
      extraArgs = ["--as-producer", this.producerProfileName];
    }

    const resp = runAgentWakeJsonSync(this.stateDir, args, { profile: this.profile, extraArgs });
    return {
      delivery_id: Number(resp.delivery_id),
      event_id: String(resp.event_id),
      effective_policy: String(resp.effective_policy) as Policy,
      producer_namespace: String(resp.producer_namespace),
    };
  }

  /**
   * Schedules an operator-authorized `resume_if_closed` one-shot timer pinned to a saved session.
   */
  scheduleClosedResumeTimer(opts: {
    consumerId: string;
    harness: string;
    hostProfile?: string;
    sessionId: string;
    summary: string;
    subjectRef?: string;
  }): { timer_id: string; occurrence_id: string } {
    this.eventSeq += 1;
    const resp = runAgentWakeJsonSync(
      this.stateDir,
      [
        "timers",
        "schedule",
        "--consumer",
        opts.consumerId,
        "--harness",
        opts.harness,
        "--host-profile",
        opts.hostProfile ?? "default",
        "--session-id",
        opts.sessionId,
        "--delay-seconds",
        "0",
        "--policy",
        "resume_if_closed",
        "--subject-ref",
        opts.subjectRef ?? `closed/item-${this.eventSeq}`,
        "--summary",
        opts.summary,
      ],
      { profile: this.profile },
    );
    return {
      timer_id: String(resp.timer_id),
      occurrence_id: String(resp.occurrence_id),
    };
  }

  /**
   * Executes one synchronous scheduler sweep (`agent-wake scheduler tick`) to fire due timers.
   */
  tickScheduler(): { fired: Array<Record<string, unknown>>; expired: Array<Record<string, unknown>> } {
    const resp = runAgentWakeJsonSync(this.stateDir, ["scheduler", "tick"], { profile: this.profile });
    return {
      fired: (resp.fired as Array<Record<string, unknown>>) ?? [],
      expired: (resp.expired as Array<Record<string, unknown>>) ?? [],
    };
  }

  snapshot(consumerId: string): SnapshotResult {
    return runAgentWakeJsonSync(this.stateDir, ["events", "snapshot", "--consumer", consumerId], {
      profile: this.profile,
    }) as unknown as SnapshotResult;
  }

  listDeliveries(consumerId: string, includeAcked = true): DeliveryRecord[] {
    const args = ["events", "list", "--consumer", consumerId, "--limit", "100"];
    if (includeAcked) args.push("--include-acked");
    const resp = runAgentWakeJsonSync(this.stateDir, args, { profile: this.profile });
    return (resp.deliveries as DeliveryRecord[]) ?? [];
  }

  diagnostics(consumerId?: string): DiagnosticsResponse {
    const args = ["wake", "diagnostics"];
    if (consumerId) args.push("--consumer", consumerId);
    return runAgentWakeJsonSync(this.stateDir, args, { profile: this.profile }) as unknown as DiagnosticsResponse;
  }

  cleanup(): void {
    rmSync(this.rootDir, { recursive: true, force: true });
  }
}
