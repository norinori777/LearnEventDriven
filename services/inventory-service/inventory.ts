export type OrderCreatedEvent = {
  eventId: string;
  eventType: 'OrderCreated';
  data: {
    sku: string;
    quantity: number;
  };
};

type InventoryResult = {
  status: 'applied' | 'rejected' | 'duplicate';
  sku: string;
  availableQuantity: number;
};

export function isOrderCreatedEvent(value: unknown): value is OrderCreatedEvent {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return false;
  }

  const event = value as Record<string, unknown>;
  if (typeof event.data !== 'object' || event.data === null || Array.isArray(event.data)) {
    return false;
  }

  const data = event.data as Record<string, unknown>;
  return (
    event.eventType === 'OrderCreated' &&
    typeof event.eventId === 'string' &&
    typeof data.sku === 'string' &&
    Number.isSafeInteger(data.quantity) &&
    typeof data.quantity === 'number' &&
    data.quantity > 0
  );
}

export function createInventory(initialQuantity = 10): {
  applyOrder: (event: unknown) => InventoryResult;
  getQuantity: (sku: string) => number;
} {
  // 在庫数と処理済みイベント ID は、このサービスのメモリ内で管理する。
  const quantities = new Map();
  const processedEvents = new Set();

  function getQuantity(sku: string): number {
    // まだ注文がない SKU は初期在庫数を返す。
    return quantities.get(sku) ?? initialQuantity;
  }

  function applyOrder(event: unknown): InventoryResult {
    // 想定外の形式のイベントで在庫を誤更新しないように検証する。
    if (!isOrderCreatedEvent(event)) {
      throw new Error('Received an invalid OrderCreated event');
    }

    const { eventId, data } = event;
    // 同じイベントが再配信されても、在庫を二重に減らさない。
    if (processedEvents.has(eventId)) {
      return { status: 'duplicate', sku: data.sku, availableQuantity: getQuantity(data.sku) };
    }

    const availableQuantity = getQuantity(data.sku);
    // 在庫不足の場合は注文を拒否し、在庫数は変更しない。
    if (data.quantity > availableQuantity) {
      processedEvents.add(eventId);
      return { status: 'rejected', sku: data.sku, availableQuantity };
    }

    // 注文数を差し引き、イベント ID を記録して処理結果を返す。
    const remainingQuantity = availableQuantity - data.quantity;
    quantities.set(data.sku, remainingQuantity);
    processedEvents.add(eventId);
    return { status: 'applied', sku: data.sku, availableQuantity: remainingQuantity };
  }

  return { applyOrder, getQuantity };
}
