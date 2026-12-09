import LocalObservabilityCollector, {
	TraceStore,
} from "../../../src/workers/observability/collector.worker";
import type {
	LogInput,
	SpanInput,
} from "../../../src/workers/observability/trace-types";

const started = new Set<string>();

export class DelayedTraceStore extends TraceStore {
	async clear(): Promise<void> {
		await fetch(`${(this.env as { GATE: string }).GATE}/clear`);
		super.clear();
	}

	async persist(spans: SpanInput[], logs: LogInput[]): Promise<void> {
		const gate = (this.env as { GATE: string }).GATE;
		await fetch(
			`${gate}/persist?message=${encodeURIComponent(logs[0]?.message ?? "span")}`
		);
		super.persist(spans, logs);
	}
}

export default class CollectorHarness extends LocalObservabilityCollector {
	async fetch(request: Request): Promise<Response> {
		const url = new URL(request.url);
		if (url.pathname === "/started") {
			return Response.json([...started]);
		}
		if (url.pathname === "/clear") {
			const response = super.fetch(request);
			started.add(`clear:${url.searchParams.get("id")}`);
			return response;
		}
		if (url.pathname !== "/write") {
			return super.fetch(request);
		}
		const id = url.searchParams.get("id") ?? "request";
		const spanContext = { traceId: id, spanId: id };
		const handler = this.tailStream({
			invocationId: id,
			spanContext,
			timestamp: new Date(),
			sequence: 0,
			event: {
				type: "onset",
				executionModel: "stateless",
				spanId: id,
				info: {
					type: "fetch",
					method: "GET",
					url: `http://worker/${id}`,
					cfJson: {},
					headers: [],
				},
				attributes: [],
			},
		});
		for (let i = 0; i < Number(url.searchParams.get("logs") ?? 1); i++) {
			handler.log({
				invocationId: id,
				spanContext,
				timestamp: new Date(),
				sequence: i + 1,
				event: { type: "log", level: "info", message: [`${id}:${i}`] },
			});
		}
		started.add(id);
		try {
			await handler.outcome({
				invocationId: id,
				spanContext,
				timestamp: new Date(),
				sequence: 2,
				event: { type: "outcome", outcome: "ok", cpuTime: 0, wallTime: 0 },
			});
			return new Response("ok");
		} catch (error) {
			return new Response(String(error), { status: 500 });
		}
	}
}
