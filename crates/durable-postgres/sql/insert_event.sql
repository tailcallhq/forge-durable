-- $1: program, $2: org_id, $3: user_id, $4: instance_id, $5: id
INSERT INTO durable.events (program, org_id, user_id, instance_id, id)
VALUES ($1, $2, $3, $4, $5);
