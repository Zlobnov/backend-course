CREATE TABLE users (
    id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    first_name text NOT NULL,
    last_name text NOT NULL,
    is_verified boolean NOT NULL,
    violations_qty integer NOT NULL CHECK (violations_qty >= 0)
);

CREATE TABLE advertisements (
    id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    seller_id integer NOT NULL REFERENCES users (id),
    name text NOT NULL,
    description text NOT NULL,
    category integer NOT NULL,
    images_qty integer NOT NULL CHECK (images_qty >= 0)
);
