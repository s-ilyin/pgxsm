-- Шард 1: схема не используется, таблицы создаются в public.
CREATE TABLE IF NOT EXISTS users (
    id VARCHAR(64) PRIMARY KEY,
    name TEXT NOT NULL,
    age INT CHECK (age >= 0)
);
