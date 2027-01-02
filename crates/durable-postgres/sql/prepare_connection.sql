-- The database, its user or the URL can set a stricter default. With that, a statement that
-- waited for another transaction fails, instead of going on with what that has changed.
SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED;
