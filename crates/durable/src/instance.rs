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
id!(ProgramId);

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;

    #[test]
    fn accepts_visible_ascii_ids() {
        let longest = "a".repeat(InstanceId::MAX_CHARS);
        let ids = ["o_3f2a9c4e-1b7d", "auth0|1", &longest];

        let actual = ids.map(|id| InstanceId::new(id.into()));

        let expected = ids.map(|id| Some(InstanceId(id.into())));
        assert_eq!(actual, expected);
    }

    #[test]
    fn rejects_all_other_ids() {
        let too_long = "a".repeat(InstanceId::MAX_CHARS + 1);
        let ids = ["", " ", "a b", "a\n", "a\0", "é", &too_long];

        let actual = ids.map(|id| InstanceId::new(id.into()));

        let expected = ids.map(|_| None);
        assert_eq!(actual, expected);
    }

    #[test]
    fn returns_the_id_as_it_was_given() {
        let setup = ProgramId::new("guess-number".into()).unwrap();

        let actual = setup.as_str();

        let expected = "guess-number";
        assert_eq!(actual, expected);
    }
}
