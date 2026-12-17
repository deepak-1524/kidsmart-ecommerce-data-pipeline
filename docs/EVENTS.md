# Event format (JSON, one per Kafka message and per raw-file line)
Every event has: `event_id` (unique, used to remove repeats), `event_type`, `event_timestamp` (ISO 8601 with timezone), `customer_id` (null when anonymous).
Key = customer_id, so one customer's events stay in order inside a partition.

| Topic | event_type | Extra fields |
|---|---|---|
| user_events | USER_REGISTERED, USER_LOGIN | |
| product_events | PRODUCT_VIEWED, PRODUCT_SEARCHED | product_id / query |
| cart_events | CART_ITEM_SET, CART_ITEM_REMOVED | product_id, quantity |
| order_events | ORDER_CREATED, ORDER_PAYMENT_FAILED, ORDER_SHIPPED, ORDER_DELIVERED, ORDER_CANCELLED | order_id, items[], total_amount, payment_status |
| payment_events | PAYMENT_SUCCESS, PAYMENT_FAILED | order_id, amount |
| review_events | REVIEW_ADDED | product_id, rating |

`items[]` = product_id, product_name, category, quantity, unit_price.
Example:

    {"event_id": "6c0e...", "event_type": "ORDER_CREATED", "event_timestamp": "2026-12-16T10:30:00+00:00", "customer_id": 3, "order_id": 12,
     "items": [{"product_id": 34, "product_name": "Racing Car", "category": "Remote-Controlled Cars", "quantity": 2, "unit_price": 1187.5}],
     "total_amount": 2375.0, "payment_status": "SUCCESS"}

Delivery is at-least-once (outbox + consumer commit after save), so the ETL removes repeated event_id values. Unreadable messages go to `raw/../dead_letter/`.
