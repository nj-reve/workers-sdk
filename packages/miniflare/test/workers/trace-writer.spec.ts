import { setImmediate } from "node:timers/promises";
import { test } from "vitest";
import {
	parseTraceBatchCapacity,
	TRACE_BATCH_CAPACITY,
	TraceWriter,
	type BatchStore,
	type ClearableBatchStore,
} from "../../src/workers/observability/trace-writer";
import type {
	LogInput,
	SpanInput,
} from "../../src/workers/observability/trace-types";

interface StoreCall {
	spans: SpanInput[];
	logs: LogInput[];
	resolve: () => void;
	reject: (reason: unknown) => void;
}

interface ClearCall {
	resolve: () => void;
	reject: (reason: unknown) => void;
}

class DeferredStore implements BatchStore, ClearableBatchStore {
	readonly calls: StoreCall[] = [];
	readonly clearCalls: ClearCall[] = [];
	inFlight = 0;
	maxInFlight = 0;

	persist(spans: SpanInput[], logs: LogInput[]): Promise<void> {
		this.inFlight++;
		this.maxInFlight = Math.max(this.maxInFlight, this.inFlight);
		let resolvePromise!: () => void;
		let rejectPromise!: (reason: unknown) => void;
		const promise = new Promise<void>((resolve, reject) => {
			resolvePromise = resolve;
			rejectPromise = reject;
		});
		this.calls.push({
			spans,
			logs,
			resolve: () => {
				this.inFlight--;
				resolvePromise();
			},
			reject: (reason) => {
				this.inFlight--;
				rejectPromise(reason);
			},
		});
		return promise;
	}

	clear(): Promise<void> {
		let resolvePromise!: () => void;
		let rejectPromise!: (reason: unknown) => void;
		const promise = new Promise<void>((resolve, reject) => {
			resolvePromise = resolve;
			rejectPromise = reject;
		});
		this.clearCalls.push({ resolve: resolvePromise, reject: rejectPromise });
		return promise;
	}
}

test("detaches an immutable completed-span batch", async ({ expect }) => {
	const store = new DeferredStore();
	const writer = new TraceWriter(3);
	const owner = writer.createOwner(store);
	const root = span("root", 10, { phase: "closed", values: [1] });

	expect(writer.enqueueCompletedSpan(owner, root)).toBe(true);
	expect(writer.enqueueCompletedSpan(owner, span("child-1", 1))).toBe(true);
	expect(writer.enqueueCompletedSpan(owner, span("child-2", 1))).toBe(true);
	expect(store.calls).toHaveLength(1);
	expect(writer.enqueueCompletedSpan(owner, span("next-1", 1))).toBe(true);
	expect(writer.enqueueCompletedSpan(owner, span("next-2", 1))).toBe(true);
	expect(writer.enqueueCompletedSpan(owner, span("next-3", 1))).toBe(true);
	expect(writer.enqueueCompletedSpan(owner, span("overflow", 1))).toBe(false);

	root.attributes = { phase: "mutated", values: [1, 2] };
	expect(store.calls[0].spans[0]).toMatchObject({
		spanId: "root",
		durationMs: 10,
		attributes: { phase: "closed", values: [1] },
	});
	expect(store.maxInFlight).toBe(1);

	const drained = writer.drain(owner);
	store.calls[0].resolve();
	await setImmediate();
	expect(store.calls).toHaveLength(2);
	store.calls[1].resolve();
	await drained;
});

test("rejects open-span snapshots", ({ expect }) => {
	const writer = new TraceWriter();
	const owner = writer.createOwner(new DeferredStore());

	expect(() => writer.enqueueCompletedSpan(owner, span("open", null))).toThrow(
		"TraceWriter only accepts completed spans"
	);
});

test("uses a 20,480-row batch", ({ expect }) => {
	expect(TRACE_BATCH_CAPACITY).toBe(20_480);
});

test("parses batch capacity from the environment", ({ expect }) => {
	expect(parseTraceBatchCapacity(null)).toBe(20_480);
	expect(parseTraceBatchCapacity("4096")).toBe(4_096);
	for (const value of ["", "0", "-1", "1.5", "nope", "9007199254740992"]) {
		expect(() => parseTraceBatchCapacity(value)).toThrow(
			"X_LOCAL_OBSERVABILITY_BATCH_SIZE must be a positive safe integer"
		);
	}
});

test("persists invocation owners independently", async ({ expect }) => {
	const store = new DeferredStore();
	const writer = new TraceWriter(2);
	const first = writer.createOwner(store);
	const second = writer.createOwner(store);

	writer.enqueueCompletedSpan(first, span("first", 1));
	writer.flush(first);
	writer.enqueueCompletedSpan(second, span("second", 1));
	expect(store.calls).toHaveLength(1);

	const firstDrained = writer.drain(first);
	const secondDrained = writer.drain(second);
	store.calls[0].resolve();
	await firstDrained;
	await setImmediate();
	expect(store.calls).toHaveLength(2);
	expect(store.maxInFlight).toBe(2);

	store.calls[1].resolve();
	await secondDrained;
});

test("accepts another active batch while the full batch persists", async ({
	expect,
}) => {
	const store = new DeferredStore();
	const writer = new TraceWriter(2);
	const owner = writer.createOwner(store);

	for (let i = 0; i < 2; i++) {
		expect(writer.enqueueCompletedSpan(owner, span(`span-${i}`, 1))).toBe(true);
	}
	for (let i = 2; i < 4; i++) {
		expect(writer.enqueueCompletedSpan(owner, span(`span-${i}`, 1))).toBe(true);
	}
	expect(writer.enqueueCompletedSpan(owner, span("overflow", 1))).toBe(false);
	expect(store.calls).toHaveLength(1);
	expect(store.calls[0].spans).toHaveLength(2);

	const drained = writer.drain(owner);
	store.calls[0].resolve();
	await setImmediate();
	expect(store.calls).toHaveLength(2);
	expect(store.calls[1].spans).toHaveLength(2);
	store.calls[1].resolve();
	await drained;
});

test("continues draining after a failed persist and rejects the owner fence", async ({
	expect,
}) => {
	const store = new DeferredStore();
	const writer = new TraceWriter(2);
	const owner = writer.createOwner(store);

	writer.enqueueCompletedSpan(owner, span("root", 1));
	writer.flush(owner);
	writer.enqueueCompletedSpan(owner, span("child", 1));
	const drained = writer.drain(owner);

	store.calls[0].reject(new Error("persist failed"));
	await setImmediate();
	expect(store.calls).toHaveLength(2);
	store.calls[1].resolve();
	await expect(drained).rejects.toThrow("persist failed");
});

test("accepts active logs while a detached batch persists", async ({
	expect,
}) => {
	const store = new DeferredStore();
	const writer = new TraceWriter(2);
	const owner = writer.createOwner(store);
	const log = (message: string): LogInput => ({
		traceId: "trace",
		spanId: null,
		tsMs: 1,
		level: "info",
		message,
		operation: null,
	});

	expect(writer.enqueueLog(owner, log("in-flight"))).toBe(true);
	expect(writer.enqueueLog(owner, log("active-1"))).toBe(true);
	expect(writer.enqueueLog(owner, log("active-2"))).toBe(true);
	expect(writer.enqueueLog(owner, log("overflow"))).toBe(false);
	expect(store.calls).toHaveLength(1);

	store.calls[0].resolve();
	await setImmediate();
	expect(store.calls).toHaveLength(2);
	expect(store.calls[1].logs).toHaveLength(2);
	const drained = writer.drain(owner);
	store.calls[1].resolve();
	await drained;
});

test("discards queued rows and waits for earlier writes before clearing", async ({
	expect,
}) => {
	const store = new DeferredStore();
	const writer = new TraceWriter(3);
	const owner = writer.createOwner(store);
	writer.enqueueLog(owner, log("in-flight before clear"));
	writer.enqueueLog(owner, log("queued before clear"));
	const clearing = writer.clear(store);
	writer.enqueueLog(owner, log("accepted during clear"));
	const drained = writer.drain(owner);

	expect(store.calls).toHaveLength(1);
	expect(store.clearCalls).toHaveLength(0);
	store.calls[0].resolve();
	await expect.poll(() => store.clearCalls.length).toBe(1);
	expect(store.calls).toHaveLength(1);

	store.clearCalls[0].resolve();
	await clearing;
	await expect.poll(() => store.calls.length).toBe(2);
	expect(store.calls[1].logs).toEqual([log("accepted during clear")]);
	store.calls[1].resolve();
	await drained;
});

test("serialises concurrent clears and discards rows before each cutoff", async ({
	expect,
}) => {
	const store = new DeferredStore();
	const writer = new TraceWriter();
	const owner = writer.createOwner(store);
	const first = writer.clear(store);
	writer.enqueueLog(owner, log("before second clear"));
	const second = writer.clear(store);
	writer.enqueueLog(owner, log("after second clear"));
	const drained = writer.drain(owner);
	expect(store.clearCalls).toHaveLength(1);
	store.clearCalls[0].resolve();
	await first;
	await expect.poll(() => store.clearCalls.length).toBe(2);
	expect(store.calls).toHaveLength(0);
	store.clearCalls[1].resolve();
	await second;
	await expect.poll(() => store.calls.length).toBe(1);
	expect(store.calls[0].logs).toEqual([log("after second clear")]);
	store.calls[0].resolve();
	await drained;
});

test("bounds all owners' queued and in-flight rows and releases their budget", async ({
	expect,
}) => {
	const store = new DeferredStore();
	const writer = new TraceWriter(2);
	const first = writer.createOwner(store);
	const second = writer.createOwner(store);
	const third = writer.createOwner(store);
	expect(writer.enqueueLog(first, log("first in-flight"))).toBe(true);
	expect(writer.enqueueLog(first, log("first queued"))).toBe(true);
	expect(writer.enqueueLog(second, log("second in-flight"))).toBe(true);
	expect(writer.enqueueLog(second, log("second queued"))).toBe(true);
	expect(writer.enqueueLog(third, log("overflow"))).toBe(false);

	const firstDrained = writer.drain(first);
	store.calls[0].resolve();
	await setImmediate();
	expect(writer.enqueueLog(third, log("released"))).toBe(true);
	expect(writer.enqueueLog(third, log("overflow"))).toBe(false);
	const secondDrained = writer.drain(second);
	const thirdDrained = writer.drain(third);
	store.calls[1].resolve();
	store.calls[2].resolve();
	store.calls[3].resolve();
	await setImmediate();
	store.calls[4].resolve();
	await Promise.all([firstDrained, secondDrained, thirdDrained]);
});

test("releases discarded rows' budget while a clear is pending", async ({
	expect,
}) => {
	const store = new DeferredStore();
	const writer = new TraceWriter(1);
	const first = writer.createOwner(store);
	const second = writer.createOwner(store);
	writer.enqueueLog(first, log("in-flight"));
	writer.enqueueLog(first, log("queued"));
	expect(writer.enqueueLog(second, log("overflow"))).toBe(false);
	const clearing = writer.clear(store);
	expect(writer.enqueueLog(second, log("after clear"))).toBe(true);
	store.calls[0].resolve();
	await expect.poll(() => store.clearCalls.length).toBe(1);
	store.clearCalls[0].resolve();
	await clearing;
	await expect.poll(() => store.calls.length).toBe(2);
	store.calls[1].resolve();
	await Promise.all([writer.drain(first), writer.drain(second)]);
});

test("resumes new writes after a failed clear and reports the failure", async ({
	expect,
}) => {
	const store = new DeferredStore();
	const writer = new TraceWriter();
	const owner = writer.createOwner(store);
	const clearing = writer.clear(store);
	writer.enqueueLog(owner, log("after failed clear"));
	const rejected = expect(clearing).rejects.toThrow("clear failed");
	store.clearCalls[0].reject(new Error("clear failed"));
	await rejected;
	await expect.poll(() => store.calls.length).toBe(1);
	store.calls[0].resolve();
	await writer.drain(owner);
});

test("a synchronous persist failure releases budget and does not stall other owners", async ({
	expect,
}) => {
	const writer = new TraceWriter(1);
	const failed = writer.createOwner({
		persist() {
			throw new Error("persist failed");
		},
	});
	writer.enqueueLog(failed, log("failed"));
	await expect(writer.drain(failed)).rejects.toThrow("persist failed");
	const store = new DeferredStore();
	const next = writer.createOwner(store);
	expect(writer.enqueueLog(next, log("next"))).toBe(true);
	store.calls[0].resolve();
	await writer.drain(next);
});

function log(message: string): LogInput {
	return {
		traceId: "trace",
		spanId: null,
		tsMs: 1,
		level: "info",
		message,
		operation: null,
	};
}

function span(
	spanId: string,
	durationMs: number | null,
	attributes: Record<string, unknown> | null = null
): SpanInput {
	return {
		traceId: "trace",
		spanId,
		parentId: spanId === "root" ? null : "root",
		service: "worker",
		name: spanId,
		kind: "span",
		startMs: 1,
		durationMs,
		outcome: durationMs === null ? null : "ok",
		error: null,
		attributes,
	};
}
