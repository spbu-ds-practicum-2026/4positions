-- Run through psql with shard_id and booking_id_start variables.
CREATE SEQUENCE IF NOT EXISTS bookings_id_seq START WITH :booking_id_start;

CREATE TABLE IF NOT EXISTS resources (
    res_id BIGINT PRIMARY KEY,
    title TEXT NOT NULL,
    migrating BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS slots (
    slot_id BIGINT PRIMARY KEY,
    res_id BIGINT NOT NULL REFERENCES resources(res_id) ON DELETE CASCADE,
    slot_date DATE NOT NULL,
    slot_time TEXT NOT NULL,
    capacity INTEGER NOT NULL CHECK (capacity > 0)
);

CREATE TABLE IF NOT EXISTS slot_seats (
    slot_id BIGINT NOT NULL REFERENCES slots(slot_id) ON DELETE CASCADE,
    seat_no INTEGER NOT NULL CHECK (seat_no > 0),
    state TEXT NOT NULL DEFAULT 'free' CHECK (state IN ('free', 'reserved', 'booked')),
    reserved_by_user BIGINT NULL,
    reserved_request_id TEXT NULL,
    reserved_until TIMESTAMPTZ NULL,
    booked_by_user BIGINT NULL,
    booking_id BIGINT NULL,
    PRIMARY KEY (slot_id, seat_no)
);

CREATE TABLE IF NOT EXISTS bookings (
    booking_id BIGINT PRIMARY KEY DEFAULT nextval('bookings_id_seq'),
    slot_id BIGINT NOT NULL REFERENCES slots(slot_id) ON DELETE CASCADE,
    seat_no INTEGER NOT NULL,
    user_id BIGINT NOT NULL,
    status TEXT NOT NULL DEFAULT 'confirmed' CHECK (status IN ('confirmed', 'cancelled')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_booking_slot_seat UNIQUE (slot_id, seat_no),
    CONSTRAINT uq_booking_slot_user UNIQUE (slot_id, user_id)
);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    request_id TEXT PRIMARY KEY,
    operation TEXT NOT NULL,
    resource_id BIGINT NOT NULL,
    slot_id BIGINT NULL,
    user_id BIGINT NOT NULL,
    request_hash TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('processing', 'completed')),
    status_code INTEGER NULL,
    response_body JSONB NULL,
    retry_after INTEGER NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO resources (res_id, title, migrating)
SELECT res_id, title, FALSE
FROM (VALUES
    (7, 'Yoga', 'shard_1'),
    (8, 'Functional Training', 'shard_2'),
    (9, 'Pilates', 'shard_3')
) AS seed(res_id, title, shard_id)
WHERE shard_id = :'shard_id'
ON CONFLICT (res_id) DO NOTHING;

INSERT INTO slots (slot_id, res_id, slot_date, slot_time, capacity)
SELECT seed.slot_id, seed.res_id, seed.slot_date, seed.slot_time, seed.capacity
FROM (VALUES
    (70, 7, DATE '2026-12-20', '10:00-11:00', 1),
    (71, 7, DATE '2026-12-20', '12:00-13:00', 2),
    (80, 8, DATE '2026-12-20', '14:00-15:00', 3),
    (90, 9, DATE '2026-12-20', '16:00-17:00', 2)
) AS seed(slot_id, res_id, slot_date, slot_time, capacity)
JOIN resources r ON r.res_id = seed.res_id
ON CONFLICT (slot_id) DO NOTHING;

INSERT INTO slot_seats (slot_id, seat_no, state)
SELECT s.slot_id, gs.seat_no, 'free'
FROM slots s
CROSS JOIN LATERAL generate_series(1, s.capacity) AS gs(seat_no)
ON CONFLICT (slot_id, seat_no) DO NOTHING;