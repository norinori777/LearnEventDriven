import assert from 'node:assert/strict';
import test from 'node:test';
import { createInventory } from './inventory.js';

function orderEvent(eventId: string, quantity: number) {
  return {
    eventId,
    eventType: 'OrderCreated',
    data: { sku: 'book-001', quantity },
  };
}

test('applies an order to inventory', () => {
  const inventory = createInventory();

  const result = inventory.applyOrder(orderEvent('event-1', 2));

  assert.deepEqual(result, {
    status: 'applied',
    sku: 'book-001',
    availableQuantity: 8,
  });
  assert.equal(inventory.getQuantity('book-001'), 8);
});

test('does not reduce inventory below zero', () => {
  const inventory = createInventory();

  const result = inventory.applyOrder(orderEvent('event-1', 11));

  assert.deepEqual(result, {
    status: 'rejected',
    sku: 'book-001',
    availableQuantity: 10,
  });
  assert.equal(inventory.getQuantity('book-001'), 10);
});

test('does not apply the same event twice', () => {
  const inventory = createInventory();
  inventory.applyOrder(orderEvent('event-1', 2));

  const duplicate = inventory.applyOrder(orderEvent('event-1', 2));

  assert.deepEqual(duplicate, {
    status: 'duplicate',
    sku: 'book-001',
    availableQuantity: 8,
  });
  assert.equal(inventory.getQuantity('book-001'), 8);
});

test('rejects malformed order events', () => {
  const inventory = createInventory();

  assert.throws(
    () => inventory.applyOrder(orderEvent('event-1', 0)),
    /Received an invalid OrderCreated event/,
  );
});
