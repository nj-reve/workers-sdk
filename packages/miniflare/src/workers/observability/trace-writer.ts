import type { LogInput, SpanInput } from "./trace-types";

export const TRACE_BATCH_CAPACITY = 20_480;
const TRACE_BATCH_CAPACITY_ENV = "X_LOCAL_OBSERVABILITY_BATCH_SIZE";

export function parseTraceBatchCapacity(value: string | null): number {
	if (value === null) {
		return TRACE_BATCH_CAPACITY;
	}
	const capacity = Number(value);
	if (!Number.isSafeInteger(capacity) || capacity <= 0) {
		throw new Error(
			`${TRACE_BATCH_CAPACITY_ENV} must be a positive safe integer; received ${JSON.stringify(value)}`
		);
	}
	return capacity;
}

/** The batched-write subset of the TraceStore used over RPC. */
export interface BatchStore {
	persist(spans: SpanInput[], logs: LogInput[]): void | Promise<void>;
}

export interface ClearableBatchStore extends BatchStore {
	clear(): void | Promise<void>;
}

export type TraceWriterOwner = symbol;

interface Batch {
	spans: Map<string, SpanInput>;
	logs: LogInput[];
}

/**
 * Shares only synchronous bookkeeping across tail invocations. Each owner has
 * its own batches, RPC stub, and asynchronous pump. At most two batches' worth
 * of rows are retained across all owners, including in-flight writes.
 */
export class TraceWriter {
	#owners = new Map<TraceWriterOwner, InvocationWriter>();
	#rows = 0;
	#writing = 0;
	#clearsRequested = 0;
	#clearsCompleted = 0;

	constructor(private readonly capacity = TRACE_BATCH_CAPACITY) {}

	createOwner(store: BatchStore): TraceWriterOwner {
		const owner = Symbol("trace-writer-owner");
		this.#owners.set(owner, new InvocationWriter(this, store, this.capacity));
		return owner;
	}

	enqueueCompletedSpan(owner: TraceWriterOwner, row: SpanInput): boolean {
		return this.#owner(owner).enqueueCompletedSpan(row);
	}

	enqueueLog(owner: TraceWriterOwner, row: LogInput): boolean {
		return this.#owner(owner).enqueueLog(row);
	}

	flush(owner: TraceWriterOwner): void {
		this.#owner(owner).flush();
	}

	/** Flush and wait for all rows accepted for this invocation. */
	async drain(owner: TraceWriterOwner): Promise<void> {
		try {
			await this.#owner(owner).drain();
		} finally {
			this.#owners.delete(owner);
		}
	}

	/** Discard queued rows and clear after earlier writes, before newer writes. */
	async clear(store: ClearableBatchStore): Promise<void> {
		const sequence = ++this.#clearsRequested;
		for (const writer of this.#owners.values()) {
			writer.discard();
		}
		try {
			while (this.#clearsCompleted !== sequence - 1 || this.#writing > 0) {
				await waitForClear();
			}
			await store.clear();
		} finally {
			this.#clearsCompleted = sequence;
		}
	}

	get clearing(): boolean {
		return this.#clearsCompleted !== this.#clearsRequested;
	}

	reserve(): boolean {
		if (this.#rows >= this.capacity * 2) {
			return false;
		}
		this.#rows++;
		return true;
	}

	release(rows: number): void {
		this.#rows -= rows;
	}

	startWrite(): void {
		this.#writing++;
	}

	finishWrite(): void {
		this.#writing--;
	}

	#owner(owner: TraceWriterOwner): InvocationWriter {
		const writer = this.#owners.get(owner);
		if (!writer) {
			throw new Error("Unknown trace writer owner");
		}
		return writer;
	}
}

/** All promises and I/O in this writer belong to one tail invocation. */
class InvocationWriter {
	#active: Batch = emptyBatch();
	#flushRequested = false;
	#pump: Promise<void> | undefined;
	#failure: unknown;

	constructor(
		private readonly writers: TraceWriter,
		private readonly store: BatchStore,
		private readonly capacity: number
	) {}

	enqueueCompletedSpan(row: SpanInput): boolean {
		if (row.durationMs === null) {
			throw new Error("TraceWriter only accepts completed spans");
		}
		const key = rowKey(row.traceId, row.spanId);
		if (!this.#active.spans.has(key) && !this.#reserve()) {
			return false;
		}
		this.#active.spans.set(key, cloneSpan(row));
		if (this.#activeRows() >= this.capacity) {
			this.flush();
		}
		return true;
	}

	enqueueLog(row: LogInput): boolean {
		if (!this.#reserve()) {
			return false;
		}
		this.#active.logs.push({ ...row });
		this.flush();
		return true;
	}

	flush(): void {
		if (this.#activeRows() === 0) {
			return;
		}
		this.#flushRequested = true;
		if (this.#pump === undefined) {
			this.#pump = this.#persist().finally(() => {
				this.#pump = undefined;
				if (this.#flushRequested) {
					this.flush();
				}
			});
		}
	}

	async drain(): Promise<void> {
		this.flush();
		while (this.#pump !== undefined) {
			await this.#pump;
		}
		if (this.#failure !== undefined) {
			throw this.#failure;
		}
	}

	discard(): void {
		this.writers.release(this.#activeRows());
		this.#active = emptyBatch();
		this.#flushRequested = false;
	}

	async #persist(): Promise<void> {
		while (this.#flushRequested) {
			while (this.writers.clearing) {
				await waitForClear();
			}
			if (this.#activeRows() === 0) {
				return;
			}
			const batch = this.#active;
			this.#active = emptyBatch();
			this.#flushRequested = false;
			this.writers.startWrite();
			try {
				await this.store.persist([...batch.spans.values()], batch.logs);
			} catch (error) {
				this.#failure ??= error;
			} finally {
				this.writers.release(batch.spans.size + batch.logs.length);
				this.writers.finishWrite();
			}
		}
	}

	#reserve(): boolean {
		return this.#activeRows() < this.capacity && this.writers.reserve();
	}

	#activeRows(): number {
		return this.#active.spans.size + this.#active.logs.length;
	}
}

/**
 * Clear is infrequent. A request-local timer keeps each waiting invocation alive
 * without awaiting another request's RPC promise. A shared promise or a deferred
 * resolved by another request can leave workerd with no I/O for this request and
 * cause it to cancel the invocation before the other request completes.
 */
function waitForClear(): Promise<void> {
	return new Promise((resolve) => setTimeout(resolve, 10));
}

function emptyBatch(): Batch {
	return { spans: new Map(), logs: [] };
}

function cloneSpan(row: SpanInput): SpanInput {
	return {
		...row,
		attributes:
			row.attributes === null
				? null
				: Object.fromEntries(
						Object.entries(row.attributes).map(([name, value]) => [
							name,
							Array.isArray(value) ? [...value] : value,
						])
					),
	};
}

function rowKey(traceId: string, spanId: string): string {
	return `${traceId}\u0000${spanId}`;
}
