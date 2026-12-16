CREATE TABLE IF NOT EXISTS resources (
    res_id BIGINT PRIMARY KEY,
    title TEXT NOT NULL,
    slot_date DATE NOT NULL,
    slot_time TEXT NOT NULL,
    capacity INTEGER NOT NULL CHECK (capacity > 0),
    migrating BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS slot_seats (
    res_id BIGINT NOT NULL REFERENCES resources(res_id) ON DELETE CASCADE,
    seat_no INTEGER NOT NULL CHECK (seat_no > 0),
    state TEXT NOT NULL DEFAULT 'free' CHECK (state IN ('free', 'reserved', 'booked')),
    reserved_by_user BIGINT NULL,
    reserved_request_id TEXT NULL,
    reserved_until TIMESTAMPTZ NULL,
    booked_by_user BIGINT NULL,
    booking_id BIGINT NULL,
    PRIMARY KEY (res_id, seat_no)
);

CREATE TABLE IF NOT EXISTS bookings (
    booking_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    res_id BIGINT NOT NULL REFERENCES resources(res_id) ON DELETE CASCADE,
    seat_no INTEGER NOT NULL,
    user_id BIGINT NOT NULL,
    status TEXT NOT NULL DEFAULT 'confirmed' CHECK (status IN ('confirmed', 'cancelled')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_booking_res_seat UNIQUE (res_id, seat_no),
    CONSTRAINT uq_booking_res_user UNIQUE (res_id, user_id)
);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    request_id TEXT PRIMARY KEY,
    operation TEXT NOT NULL,
    resource_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    request_hash TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('processing', 'completed')),
    status_code INTEGER NULL,
    response_body JSONB NULL,
    retry_after INTEGER NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO resources (res_id, title, slot_date, slot_time, capacity)
VALUES
    (7, 'Individual strength training', DATE '2026-12-01', '10:00-11:00', 1),
    (8, 'Group functional workout', DATE '2026-12-01', '11:00-12:00', 3)
ON CONFLICT (res_id) DO NOTHING;

INSERT INTO slot_seats (res_id, seat_no, state)
SELECT r.res_id, gs.seat_no, 'free'
FROM resources r
CROSS JOIN LATERAL generate_series(1, r.capacity) AS gs(seat_no)
ON CONFLICT (res_id, seat_no) DO NOTHING;