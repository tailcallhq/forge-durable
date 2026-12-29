/// One run of a program, with a state of its own. The owner is part of its identity:
/// the same id of another owner is another instance.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Instance {
    pub owner: Owner,
    pub id: InstanceId,
}

/// Whose instance it is: one user's within one Org. The same user in another Org is
/// another owner.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Owner {
    pub org_id: OrgId,
    pub user_id: UserId,
}

macro_rules! id {
    ($name:ident) => {
        /// 1 to 200 visible ASCII characters.
        #[derive(Debug, Clone, PartialEq, Eq, Hash)]
        pub struct $name(String);

        impl $name {
            pub const MAX_CHARS: usize = 200;

            pub fn new(id: String) -> Option<Self> {
                let valid = (1..=Self::MAX_CHARS).contains(&id.len())
                    && id.bytes().all(|byte| byte.is_ascii_graphic());
                valid.then_some(Self(id))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
    };
}

id!(OrgId);
id!(UserId);
id!(InstanceId);
id!(ProgramName);

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;

    #[test]
    fn accepts_only_visible_ascii_ids() {
        let longest = "a".repeat(InstanceId::MAX_CHARS);
        for id in ["o_3f2a9c4e-1b7d", "auth0|1", &longest] {
            assert_eq!(InstanceId::new(id.into()).unwrap().as_str(), id);
        }
        for id in ["", " ", "a b", "a\n", "a\0", "é", &format!("{longest}a")] {
            assert_eq!(InstanceId::new(id.into()), None, "{id:?}");
        }
    }

    #[test]
    fn rejects_an_invalid_program_name() {
        let name = ProgramName::new("guess-number".into()).unwrap();
        assert_eq!(name.as_str(), "guess-number");
        let too_long = "a".repeat(ProgramName::MAX_CHARS + 1);
        for name in ["", "guess number", "guess\n", &too_long] {
            assert_eq!(ProgramName::new(name.into()), None, "{name:?}");
        }
    }
}
