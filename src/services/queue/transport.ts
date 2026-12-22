import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { descriptor } from "./descriptor.js";
import { RpcTransport } from "../../transport.js";

const definition = protoLoader.fromJSON(descriptor as any, {
  keepCase: false,
  longs: Number,
  enums: String,
  defaults: true,
  oneofs: true,
});
const loaded = grpc.loadPackageDefinition(definition) as unknown as {
  kariz: { queue: { v1: { QueueService: grpc.ServiceClientConstructor } } };
};
const QueueService = loaded.kariz.queue.v1.QueueService;

export class QueueTransport extends RpcTransport {
  constructor(url: string, apiKey: string) {
    super(url, apiKey, QueueService);
  }

  consume(): grpc.ClientDuplexStream<any, any> {
    return this.duplexStream("consume");
  }
}
