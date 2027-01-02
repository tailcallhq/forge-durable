-- $1: limit in milliseconds
--
-- Ends a transaction whose client stays silent for this long. If its machine or network is
-- lost, nobody closes the connection, and the transaction would keep its locks for hours.
SELECT set_config('idle_in_transaction_session_timeout', $1, false);
