CREATE EXTENSION IF NOT EXISTS postgis WITH SCHEMA public;

CREATE TABLE actors (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    role text NOT NULL CHECK (role IN ('customer','restaurant','rider','admin')),
    pickup geography(Point,4326)
);
CREATE TABLE riders (
    id uuid PRIMARY KEY REFERENCES actors,
    capacity int NOT NULL CHECK (capacity > 0),
    active int NOT NULL DEFAULT 0 CHECK (active >= 0),
    reserved int NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    CHECK (active + reserved <= capacity)
);
CREATE TABLE locations (
    rider_id uuid PRIMARY KEY REFERENCES riders,
    point geography(Point,4326) NOT NULL,
    seen_at timestamptz NOT NULL
);
CREATE INDEX locations_geo ON locations USING gist(point);
CREATE TABLE orders (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id uuid NOT NULL REFERENCES actors,
    restaurant_id uuid NOT NULL REFERENCES actors,
    rider_id uuid REFERENCES riders,
    status text NOT NULL DEFAULT 'PLACED' CHECK (status IN ('PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED')),
    destination geography(Point,4326) NOT NULL,
    total bigint NOT NULL CHECK (total > 0),
    paid bool NOT NULL DEFAULT false,
    idem_key text NOT NULL,
    fingerprint bytea NOT NULL,
    revision bigint NOT NULL DEFAULT 1,
    round int NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(customer_id, idem_key)
);
CREATE INDEX orders_customer_latest ON orders(customer_id, created_at DESC);
CREATE INDEX orders_active_rider ON orders(rider_id) WHERE status IN ('READY','PICKED_UP');
CREATE INDEX orders_pending ON orders(restaurant_id) WHERE status = 'READY' AND rider_id IS NULL;
CREATE TABLE order_events (
    order_id uuid NOT NULL REFERENCES orders,
    revision bigint NOT NULL,
    status text NOT NULL,
    rider_id uuid REFERENCES riders,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(order_id, revision)
);
CREATE FUNCTION record_order_event() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO order_events(order_id,revision,status,rider_id)
    VALUES(NEW.id,NEW.revision,NEW.status,NEW.rider_id);
    RETURN NEW;
END
$$;
CREATE TRIGGER order_created AFTER INSERT ON orders FOR EACH ROW EXECUTE FUNCTION record_order_event();
CREATE TRIGGER order_updated AFTER UPDATE ON orders FOR EACH ROW
WHEN (OLD.revision IS DISTINCT FROM NEW.revision) EXECUTE FUNCTION record_order_event();

CREATE TABLE offers (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id uuid NOT NULL REFERENCES orders,
    rider_id uuid NOT NULL REFERENCES riders,
    round int NOT NULL,
    state text NOT NULL DEFAULT 'OPEN' CHECK (state IN ('OPEN','ACCEPTED','EXPIRED','CANCELLED')),
    expires_at timestamptz NOT NULL,
    UNIQUE(order_id, rider_id, round)
);
CREATE UNIQUE INDEX one_open_offer ON offers(order_id) WHERE state = 'OPEN';
CREATE INDEX open_rider_offers ON offers(rider_id, expires_at) WHERE state = 'OPEN';
CREATE TABLE dispatch_jobs (
    order_id uuid PRIMARY KEY REFERENCES orders,
    due_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_until timestamptz,
    lease_id uuid
);
CREATE INDEX dispatch_due ON dispatch_jobs(due_at);
CREATE TABLE payment_events (
    id text PRIMARY KEY,
    order_id uuid NOT NULL REFERENCES orders,
    amount bigint NOT NULL,
    refund_pending bool NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE UNIQUE INDEX one_payment_per_order ON payment_events(order_id);
CREATE TABLE rate_buckets (
    bucket text NOT NULL,
    subject text NOT NULL,
    tokens double precision NOT NULL,
    updated_at timestamptz NOT NULL,
    PRIMARY KEY(bucket,subject)
);
CREATE TABLE stream_leases (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    actor_id uuid NOT NULL REFERENCES actors,
    expires_at timestamptz NOT NULL
);
CREATE INDEX stream_leases_actor ON stream_leases(actor_id);
