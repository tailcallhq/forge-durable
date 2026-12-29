diesel::table! {
    durable.instances (program, org_id, user_id, id) {
        program -> Text,
        org_id -> Text,
        user_id -> Text,
        id -> Text,
        version -> BigInt,
        state -> Text,
        updated_at -> Timestamptz,
    }
}

diesel::table! {
    durable.events (program, org_id, user_id, instance_id, id) {
        program -> Text,
        org_id -> Text,
        user_id -> Text,
        instance_id -> Text,
        id -> Uuid,
    }
}

diesel::table! {
    durable.tasks (id) {
        id -> Uuid,
        program -> Text,
        org_id -> Text,
        user_id -> Text,
        instance_id -> Text,
        command -> Text,
        attempts -> BigInt,
        max_attempts -> Nullable<BigInt>,
        due_at -> Timestamptz,
    }
}
