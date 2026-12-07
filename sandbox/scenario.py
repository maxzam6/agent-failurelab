"""Public identifiers for the demo environment."""

CONSUMER = "order-event-consumer"
PROJECTION = "order-projection"
ORDER_API = "order-api"
BROKER = "broker-simulator"
GROUP = "order-consumers"
TOPIC = "order-events"
DEMO_SERVICES = frozenset({CONSUMER, PROJECTION, ORDER_API, BROKER})
