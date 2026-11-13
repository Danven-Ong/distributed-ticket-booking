-- Filter a customer's checkouts before joining and sorting their confirmed bookings.
CREATE INDEX checkout_owner_id_idx ON booking.checkout(owner_id, id);
