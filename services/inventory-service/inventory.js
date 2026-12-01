function createInventory(initialQuantity = 10) {
  // 在庫数と処理済みイベント ID は、このサービスのメモリ内で管理する。
  const quantities = new Map();
  const processedEvents = new Set();

  function getQuantity(sku) {
    // まだ注文がない SKU は初期在庫数を返す。
    return quantities.get(sku) ?? initialQuantity;
  }

  function applyOrder(event) {
    const { eventId, eventType, data } = event;
    // 想定外の形式のイベントで在庫を誤更新しないように検証する。
    if (
      eventType !== 'OrderCreated' ||
      typeof eventId !== 'string' ||
      typeof data?.sku !== 'string' ||
      !Number.isSafeInteger(data.quantity) ||
      data.quantity <= 0
    ) {
      throw new Error('Received an invalid OrderCreated event');
    }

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

module.exports = { createInventory };
