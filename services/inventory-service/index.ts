import { createServer, type ServerResponse } from 'node:http';
import { KafkaJS } from '@confluentinc/kafka-javascript';
import { createInventory, isOrderCreatedEvent } from './inventory.js';

// 注文サービスと同じ Kafka ブローカーを使い、在庫サービス専用の consumer group で購読する。
const port = Number(process.env.PORT ?? 3001);
const brokers = process.env.KAFKA_BROKERS ?? 'localhost:9092';
const { applyOrder, getQuantity } = createInventory();
const consumer = new KafkaJS.Kafka().consumer({
  'bootstrap.servers': brokers,
  'client.id': 'inventory-service',
  'group.id': 'inventory-service',
  // このグループに読み取り位置がない場合、トピックの先頭から読む。
  kafkaJS: {
    groupId: 'inventory-service',
    fromBeginning: true,
  },
});

// API の応答を JSON に統一する。
function sendJson(response: ServerResponse, statusCode: number, body: unknown): void {
  response.writeHead(statusCode, { 'content-type': 'application/json; charset=utf-8' });
  response.end(JSON.stringify(body));
}

const server = createServer((request, response) => {
  const url = new URL(request.url ?? '/', 'http://localhost');

  // Compose のヘルスチェック用エンドポイント。
  if (request.method === 'GET' && url.pathname === '/health') {
    return sendJson(response, 200, { status: 'ok' });
  }

  // GET /inventory/{sku} で SKU ごとの現在庫を返す。
  const match = request.method === 'GET' && url.pathname.match(/^\/inventory\/([^/]+)$/);
  if (!match) {
    return sendJson(response, 404, { error: 'Not found' });
  }

  // URL エンコードが不正な SKU は、例外にせずクライアントエラーとして返す。
  let sku: string;
  try {
    sku = decodeURIComponent(match[1]);
  } catch {
    return sendJson(response, 400, { error: 'Invalid SKU encoding' });
  }
  return sendJson(response, 200, {
    sku,
    availableQuantity: getQuantity(sku),
  });
});

async function start() {
  // Kafka に接続し、注文イベントを受け取る準備をしてから API を開始する。
  await consumer.connect();
  await consumer.subscribe({ topics: ['orders'] });

  // イベントを受け取るたびに在庫へ反映し、処理結果をログに出す。
  consumer.run({
    eachMessage: async ({ message }) => {
      if (message.value === null) {
        throw new Error('Received an empty order event');
      }

      const event: unknown = JSON.parse(message.value.toString());
      if (!isOrderCreatedEvent(event)) {
        throw new Error('Received an invalid OrderCreated event');
      }

      const result = applyOrder(event);
      console.log(JSON.stringify({ eventId: event.eventId, ...result }));
    },
  }).catch((error) => {
    // コンシューマーの実行失敗を記録し、HTTP サーバーの受付を停止する。
    console.error('Kafka consumer failed:', error);
    process.exitCode = 1;
    server.close();
  });

  server.listen(port, '0.0.0.0', () => {
    console.log(`Inventory service listening on port ${port}; Kafka broker: ${brokers}`);
  });
}

// 終了時は HTTP サーバーと Kafka コンシューマーを停止する。
async function stop() {
  server.close();
  await consumer.disconnect();
}

process.on('SIGINT', () => stop().then(() => process.exit(0)));
process.on('SIGTERM', () => stop().then(() => process.exit(0)));

start().catch((error) => {
  console.error('Inventory service failed to start:', error);
  process.exit(1);
});
