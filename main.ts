type StudentState = {
  x: number;
  y: number;
  tool: string;
  name: string;
  last: number;
}

type ClientPayload = {
  student_id: string;
  tool: string;
  name: string;
}

const PORT = 8000;
const TICK_RATE_MS = 1_000;
const HANGING_TIMEOUT_MS = 15_000;
const DEAD_TIMEOUT_MS = 30_000;

const CORS_HEADERS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Headers": "*",
};

const SSE_HEADERS = {
  ...CORS_HEADERS,
  "Content-Type": "text/event-stream",
  "Cache-Control": "no-cache",
  "Connection": "keep-alive",
};

const state = new Map<string, StudentState>();

async function handleHeartbeat(req: Request): Promise<Response> {
  const data: ClientPayload = await req.json().catch(() => ({}));
  const id = data.student_id || "anon";
  const now = Date.now();

  if (!state.has(id)) {
    state.set(id, {
      x: 5 + Math.random() * 85,
      y: 10 + Math.random() * 60,
      tool: "docker",
      name: id,
      last: now,
    });
  }

  const student = state.get(id)!;
  student.tool = data.tool || student.tool;
  student.name = data.name || student.name;
  student.last = now;

  return Response.json({ status: "ok" }, { headers: CORS_HEADERS });
}

function handleStream(req: Request): Response {
  const stream = new ReadableStream({
    start(controller) {
      const encoder = new TextEncoder();

      const timer = setInterval(() => {
        const now = Date.now();
        const out: Record<string, StudentState & { alive: boolean; hanging: boolean }> = {};

        for (const [id, student] of state.entries()) {
          const timeSinceLast = now - student.last;

          if (timeSinceLast > DEAD_TIMEOUT_MS) {
            state.delete(id);
            continue;
          }

          out[id] = {
            ...student,
            alive: timeSinceLast < HANGING_TIMEOUT_MS,
            hanging: timeSinceLast >= HANGING_TIMEOUT_MS,
          };
        }

        const payload = `data: ${JSON.stringify(out)}\n\n`;
        controller.enqueue(encoder.encode(payload));
      }, TICK_RATE_MS);

      req.signal.addEventListener("abort", () => clearInterval(timer));
    },
  });

  return new Response(stream, { headers: SSE_HEADERS });
}

Deno.serve({ port: PORT }, (req: Request) => {
  const url = new URL(req.url);

  if (req.method === "OPTIONS") return new Response(null, { headers: CORS_HEADERS });
  if (req.method === "POST" && url.pathname === "/heartbeat") return handleHeartbeat(req);
  if (req.method === "GET" && url.pathname === "/stream") return handleStream(req);

  return new Response("Not found", { status: 404, headers: CORS_HEADERS });
});
