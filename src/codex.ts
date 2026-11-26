import { createHash } from "node:crypto";
import { canonical, type JsonObject, type ResponseBody, type WireEvent } from "./transport.ts";

const BETA = "responses_websockets=2026-02-06";
const TURN_STATE = "x-codex-turn-state";
const LITE = "x-openai-internal-codex-responses-lite";
const WS_LITE = "ws_request_header_x_openai_internal_codex_responses_lite";

function isObject(value: unknown): value is JsonObject {
  return !!value && typeof value === "object" && !Array.isArray(value);
}

function turnState(headers: unknown): string | undefined {
  if (!isObject(headers)) return undefined;
  const value = Object.entries(headers).find(([key]) => key.toLowerCase() === TURN_STATE)?.[1];
  const token = Array.isArray(value) ? value[0] : value;
  // This opaque value may later be sent as an HTTP header.
  return typeof token === "string" && /^[\x21-\x7e]+$/.test(token) ? token : undefined;
}

export function codexWebSocket(url: string, headers: Record<string, string>, states: Map<string, string>) {
  const endpoint = new URL(url);
  const official = endpoint.origin === "wss://chatgpt.com" && endpoint.pathname === "/backend-api/codex/responses";
  const beta = (headers["openai-beta"] ?? "").split(",").map(value => value.trim()).filter(Boolean);
  if (!official && !beta.includes(BETA)) return undefined;

  const { [TURN_STATE]: seed, [LITE]: lite, ...wsHeaders } = headers;
  if (!beta.includes(BETA)) wsHeaders["openai-beta"] = [...beta, BETA].join(", ");
  // Do not carry the WS beta token over to SSE; preserve unrelated beta flags.
  const { "openai-beta": _beta, ...httpHeaders } = headers;
  const httpBeta = beta.filter(value => value !== BETA);
  if (httpBeta.length) httpHeaders["openai-beta"] = httpBeta.join(", ");

  // The provider's turn object already scopes the session/provider. Also scope
  // by endpoint and the caller's full headers (including credentials/account).
  const key = createHash("sha256").update(canonical([url, headers])).digest("hex");
  const current = () => states.get(key) ?? seed;
  const remember = (responseHeaders: unknown) => {
    const token = turnState(responseHeaders);
    if (token && !states.has(key)) states.set(key, token);
  };
  return {
    poolScope: key,
    wsHeaders,
    httpHeaders: () => {
      const state = current();
      return state ? { ...httpHeaders, [TURN_STATE]: state } : httpHeaders;
    },
    wsBody: (body: ResponseBody): ResponseBody => {
      const metadata = body.client_metadata;
      const state = current();
      const useLite = lite?.toLowerCase() === "true";
      const frame = { type: "response.create", ...body, stream: true };
      if ((!state && !useLite) || (metadata != null && !isObject(metadata))) return frame;
      return { ...frame, client_metadata: {
        ...(state ? { [TURN_STATE]: state } : {}),
        ...(useLite ? { [WS_LITE]: "true" } : {}),
        ...metadata,
      } };
    },
    remember,
    observe: (event: WireEvent) => {
      if (event.type === "response.metadata" || event.type === "codex.response.metadata") remember(event.headers);
    },
  };
}
