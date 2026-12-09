import path from "node:path";
import esbuild from "esbuild";
import { Miniflare } from "miniflare";
import { test } from "vitest";
import { singleModuleManifest, useDispose, useServer } from "../test-shared";
import type { RequestListener } from "node:http";

async function useCollector(listener: RequestListener): Promise<Miniflare> {
	const gate = await useServer(listener);
	const built = await esbuild.build({
		entryPoints: [
			path.resolve(
				import.meta.dirname,
				"../fixtures/observability/collector.ts"
			),
		],
		bundle: true,
		write: false,
		format: "esm",
		external: ["cloudflare:workers"],
	});
	const mf = new Miniflare({
		workers: [
			{
				config: {
					name: "collector",
					compatibilityDate: "2026-06-01",
					manifest: singleModuleManifest(built.outputFiles[0].text),
					env: {
						TRACE_STORE: {
							type: "durable-object",
							worker: "collector",
							exportName: "DelayedTraceStore",
						},
						TRACE_BATCH_SIZE: { type: "json", value: 256 },
						GATE: { type: "text", value: gate.http.origin },
					},
					exports: {
						DelayedTraceStore: { type: "durable-object", storage: "sqlite" },
					},
				},
			},
		],
	});
	useDispose(mf);
	return mf;
}

// Tests wait for external gates before awaiting these results. Attach rejection
// handlers immediately so a runtime failure cannot become an unhandled promise.
function write(mf: Miniflare, id: string, logs = 1): Promise<string> {
	const result = mf
		.dispatchFetch(`http://collector/write?id=${id}&logs=${logs}`)
		.then((response) => response.text());
	void result.catch(() => {});
	return result;
}

function clear(mf: Miniflare, id: string): Promise<string> {
	const result = mf
		.dispatchFetch(`http://collector/clear?id=${id}`, { method: "POST" })
		.then((response) => response.text());
	void result.catch(() => {});
	return result;
}

async function started(mf: Miniflare): Promise<unknown> {
	return (await mf.dispatchFetch("http://collector/started")).json();
}

async function query(mf: Miniflare, sql: string): Promise<unknown> {
	const response = await mf.dispatchFetch("http://collector/query", {
		method: "POST",
		body: JSON.stringify({ sql }),
	});
	return response.json();
}

test("drains overlapping tail invocations in their own request contexts", async ({
	expect,
}) => {
	let release: (() => void) | undefined;
	const entered = Promise.withResolvers<void>();
	const mf = await useCollector((request, response) => {
		if (release === undefined && request.url?.includes("first")) {
			release = () => response.end("ok");
			entered.resolve();
		} else {
			response.end("ok");
		}
	});
	try {
		const first = write(mf, "first");
		await entered.promise;
		const second = write(mf, "second");
		await expect.poll(() => started(mf)).toContain("second");
		release?.();
		expect(await Promise.all([first, second])).toEqual(["ok", "ok"]);
		expect(
			await query(mf, "SELECT trace_id FROM logs ORDER BY trace_id, seq")
		).toEqual({
			columns: ["trace_id"],
			rows: [["first"], ["first"], ["second"], ["second"]],
		});
	} finally {
		release?.();
	}
});

test("keeps only rows accepted after overlapping clear cutoffs", async ({
	expect,
}) => {
	let releaseWrite: (() => void) | undefined;
	const clearCalls: (() => void)[] = [];
	let cleaningUp = false;
	const mf = await useCollector((request, response) => {
		if (cleaningUp) {
			response.end("ok");
		} else if (request.url === "/clear") {
			clearCalls.push(() => response.end("ok"));
		} else if (releaseWrite === undefined && request.url?.includes("before")) {
			releaseWrite = () => response.end("ok");
		} else {
			response.end("ok");
		}
	});
	try {
		const before = write(mf, "before");
		await expect.poll(() => releaseWrite !== undefined).toBe(true);
		const firstClear = clear(mf, "first");
		await expect.poll(() => started(mf)).toContain("clear:first");
		const between = write(mf, "between");
		await expect.poll(() => started(mf)).toContain("between");
		const secondClear = clear(mf, "second");
		await expect.poll(() => started(mf)).toContain("clear:second");
		const after = write(mf, "after");
		await expect.poll(() => started(mf)).toContain("after");
		expect(clearCalls).toHaveLength(0);
		releaseWrite?.();
		await expect.poll(() => clearCalls.length).toBe(1);
		clearCalls[0]();
		expect(await firstClear).toBe('{"success":true}');
		await expect.poll(() => clearCalls.length).toBe(2);
		clearCalls[1]();
		expect(await secondClear).toBe('{"success":true}');
		expect(await Promise.all([before, between, after])).toEqual([
			"ok",
			"ok",
			"ok",
		]);
		expect(await query(mf, "SELECT trace_id FROM logs ORDER BY seq")).toEqual({
			columns: ["trace_id"],
			rows: [["after"], ["after"]],
		});
		expect(await query(mf, "SELECT trace_id FROM spans")).toEqual({
			columns: ["trace_id"],
			rows: [["after"]],
		});
	} finally {
		cleaningUp = true;
		releaseWrite?.();
		for (const release of clearCalls) {
			release();
		}
	}
});

test("reconciles concurrent invocations with several queued batches", async ({
	expect,
}) => {
	const releases: (() => void)[] = [];
	let holding = true;
	const mf = await useCollector((_request, response) => {
		if (holding) {
			releases.push(() => response.end("ok"));
		} else {
			response.end("ok");
		}
	});
	try {
		const ids = Array.from({ length: 16 }, (_, i) => `request-${i}`);
		const writes = ids.map((id) => write(mf, id, 12));
		await expect.poll(() => releases.length).toBe(ids.length);
		holding = false;
		for (const release of releases) {
			release();
		}
		expect(await Promise.all(writes)).toEqual(ids.map(() => "ok"));

		const expectedMessages = ids
			.sort()
			.flatMap((id) => [
				...Array.from({ length: 12 }, (_, i) => [
					id,
					JSON.stringify([`${id}:${i}`]),
				]),
				[id, JSON.stringify(`GET http://worker/${id}`)],
			]);
		expect(
			await query(
				mf,
				"SELECT trace_id, message FROM logs ORDER BY trace_id, seq"
			)
		).toEqual({
			columns: ["trace_id", "message"],
			rows: expectedMessages,
		});
		expect(await query(mf, "SELECT COUNT(*) FROM spans")).toEqual({
			columns: ["COUNT(*)"],
			rows: [[ids.length]],
		});
	} finally {
		holding = false;
		for (const release of releases) {
			release();
		}
	}
});
