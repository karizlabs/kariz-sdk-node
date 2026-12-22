import * as grpc from "@grpc/grpc-js";
import { KarizError, fromGrpc } from "./errors.js";

export const DEFAULT_URL = "kariz.net:443";

const MAX_MESSAGE_BYTES = 6 * 1024 * 1024;

export function parseTarget(url: string): { target: string; secure: boolean } {
  let rest = url.trim();
  let scheme: "http" | "https" | undefined;
  const match = /^(https?):\/\//i.exec(rest);
  if (match) {
    scheme = match[1]!.toLowerCase() as "http" | "https";
    rest = rest.slice(match[0].length);
  }
  rest = rest.replace(/\/+$/, "");
  if (!rest) throw new KarizError("invalid_argument", "url is empty");
  const host = rest.startsWith("[") ? rest.slice(0, rest.indexOf("]") + 1) : rest.split(":")[0]!;
  const local = host === "localhost" || host === "127.0.0.1" || host === "[::1]";
  const secure = scheme ? scheme === "https" : !local;
  if (!/:\d+$/.test(rest)) rest += secure ? ":443" : ":80";
  return { target: rest, secure };
}

export class RpcTransport {
  private readonly client: InstanceType<grpc.ServiceClientConstructor>;
  private readonly metadata: grpc.Metadata;

  constructor(url: string, apiKey: string, service: grpc.ServiceClientConstructor) {
    const { target, secure } = parseTarget(url);
    this.metadata = new grpc.Metadata();
    this.metadata.set("authorization", `Bearer ${apiKey}`);
    this.client = new service(
      target,
      secure ? grpc.credentials.createSsl() : grpc.credentials.createInsecure(),
      {
        "grpc.max_receive_message_length": MAX_MESSAGE_BYTES,
        "grpc.max_send_message_length": MAX_MESSAGE_BYTES,
        "grpc.keepalive_time_ms": 310_000,
        "grpc.keepalive_timeout_ms": 20_000,
        "grpc.primary_user_agent": "kariz-sdk-node",
      },
    );
  }

  unary<T = any>(method: string, request: object, timeoutMs = 30_000): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      const call = this.client[method];
      if (typeof call !== "function") {
        reject(new KarizError("invalid_argument", `unknown RPC method: ${method}`));
        return;
      }
      call.call(
        this.client,
        request,
        this.metadata,
        { deadline: Date.now() + timeoutMs },
        (error: unknown, response: T) => {
          if (error) reject(fromGrpc(error));
          else resolve(response);
        },
      );
    });
  }

  duplexStream<Request, Response>(method: string): grpc.ClientDuplexStream<Request, Response> {
    const call = this.client[method];
    if (typeof call !== "function") {
      throw new KarizError("invalid_argument", `unknown RPC method: ${method}`);
    }
    return call.call(this.client, this.metadata) as grpc.ClientDuplexStream<Request, Response>;
  }

  close(): void {
    this.client.close();
  }
}
