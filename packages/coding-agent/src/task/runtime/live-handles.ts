/**
 * Live external task handles, addressable by OMP's IRC bus and kill paths.
 *
 * Native agents are addressable through `AgentRef.session`; an external
 * runtime has no `AgentSession`, so this registry is the delivery seam for
 * `write agent://<id>` and `write proc://<id>/kill` while its handle lives.
 */
import type { TaskRuntimeAgentDeliveryResult, TaskRuntimeHandle } from "./types";

export interface LiveExternalAgent {
	readonly agentId: string;
	readonly runtimeId: string;
	readonly parentAgentId?: string;
	/** Top-level session tree that owns this handle. */
	readonly sessionKey?: string;
	/** Registry generation this handle was admitted for. */
	readonly refGeneration?: number;
	readonly handle: TaskRuntimeHandle;
	/** Deliver an OMP message into the live handle; rejects when the handle is gone. */
	deliver(
		message: { readonly from: string; readonly body: string; readonly replyTo?: string; readonly progress?: boolean },
		mode: "steer" | "aside" | "followUp",
	): Promise<TaskRuntimeAgentDeliveryResult>;
	/** Kill path: cancel any turn, then dispose and unregister. Idempotent. */
	dispose(reason?: string): Promise<void>;
}

const live = new Map<string, LiveExternalAgent>();

/** Register `entry` for the life of its handle; returns an idempotent release. */
export function registerLiveExternalAgent(entry: LiveExternalAgent): () => void {
	live.set(entry.agentId, entry);
	let released = false;
	return () => {
		if (released) return;
		released = true;
		if (live.get(entry.agentId) === entry) live.delete(entry.agentId);
	};
}

export function getLiveExternalAgent(
	agentId: string,
	expected?: { readonly sessionKey?: string; readonly refGeneration?: number },
): LiveExternalAgent | undefined {
	const entry = live.get(agentId);
	if (!entry) return undefined;
	if (expected?.sessionKey !== undefined && entry.sessionKey !== expected.sessionKey) return undefined;
	if (
		expected?.refGeneration !== undefined &&
		entry.refGeneration !== undefined &&
		entry.refGeneration !== expected.refGeneration
	)
		return undefined;
	return entry;
}

/** Test-only: drop every registered handle without running its dispose. */
export function resetLiveExternalAgentsForTests(): void {
	live.clear();
}
