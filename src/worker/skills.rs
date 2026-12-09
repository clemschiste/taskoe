use serde::{Deserialize, Serialize};

/// Skills are the capabilities of the worker.
/// They must registered in the worker's HandlerRegistry.
/// Every task has a method parameter wich must be a value from the skills
/// registered to the broker. Else it is rejected.
// Expecting user input here -> Handling it with a RawSkill
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, Hash)]
pub struct Skill {
    pub name: String,
}

impl Skill {
    pub fn new(name: String) -> Result<Self, SkillError> {
        let name = name.trim();

        if name.is_empty() {
            return Err(SkillError::InvalidName(
                "missing or empty name are not accepted".to_string(),
            ));
        }

        if name.contains(' ') {
            return Err(SkillError::InvalidName(
                "empty_space are not accepted. please use underscores instead".to_string(),
            ));
        }

        let name_len = name.len();
        if name_len > 32 {
            return Err(SkillError::InvalidName(format!(
                "name is too long ({}/32 char)",
                name_len
            )));
        }

        let name = name.to_lowercase().replace("-", "_");

        Ok(Skill { name })
    }

    pub fn try_convert_list_to_skills(list: Vec<String>) -> Result<Vec<Skill>, SkillError> {
        let mut skill_list = Vec::new();
        for capacity in list {
            let value = Skill::new(capacity)?;
            skill_list.push(value);
        }

        Ok(skill_list)
    }
}

#[derive(Debug, PartialEq, thiserror::Error)]
pub enum SkillError {
    InvalidName(String),
}

impl std::fmt::Display for SkillError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SkillError::InvalidName(e) => write!(f, "skill input : {e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_skill_name_parse() {
        let s = Skill::new("good_skill".to_string()).unwrap();

        assert_eq!(s.name, "good_skill".to_string());
    }

    #[test]
    fn invalid_long_skill_name_parse() {
        let s = Skill::new("good_skill_but_a_bit_too_long_i_think".to_string());

        assert!(matches!(s, Err(SkillError::InvalidName(_))));
    }

    #[test]
    fn invalid_spaced_skill_name_parse() {
        let s = Skill::new("good_skill but".to_string());

        assert!(matches!(s, Err(SkillError::InvalidName(_))));
    }

    #[test]
    fn invalid_empty_skill_name_parse() {
        let s = Skill::new("".to_string());

        assert!(matches!(s, Err(SkillError::InvalidName(_))));
    }
}
