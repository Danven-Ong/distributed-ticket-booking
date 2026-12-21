-- A checkout's newest Inventory operation, read by every checkout status request. Without it each read scans the table.
CREATE INDEX inventory_operation_checkout ON booking.inventory_operation(checkout_id, requested_at DESC, id DESC);
