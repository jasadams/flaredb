//! Startup configuration for incremental memory-budget adoption.
//! Discovery is separate from pure resolution; no process environment is read here.
pub mod detector;

use std::fmt;

/// The fixed accounting groups; their order also indexes bounded ledger metadata.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(usize)]
pub enum Group {
    Ingestion,
    Sealing,
    Storage,
    Cache,
    Query,
    Background,
}
impl Group {
    pub const ALL: [Self; 6] = [
        Self::Ingestion,
        Self::Sealing,
        Self::Storage,
        Self::Cache,
        Self::Query,
        Self::Background,
    ];
    pub const fn index(self) -> usize {
        self as usize
    }
    pub const fn name(self) -> &'static str {
        match self {
            Self::Ingestion => "ingestion",
            Self::Sealing => "sealing",
            Self::Storage => "storage",
            Self::Cache => "cache",
            Self::Query => "query",
            Self::Background => "background",
        }
    }
}
impl fmt::Display for Group {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SizeError {
    Empty,
    InvalidNumber,
    UnknownSuffix,
    Overflow,
}
impl fmt::Display for SizeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Empty => "empty memory size string",
            Self::InvalidNumber => "invalid memory size number",
            Self::UnknownSuffix => "unknown memory size suffix: expected K, M, G, or T",
            Self::Overflow => "memory size arithmetic overflow or value too large",
        })
    }
}
impl std::error::Error for SizeError {}

/// Parse binary K/M/G/T sizes. Decimal fractions require a suffix and truncate
/// to whole bytes. The numeric component is bounded to 39 characters; all arithmetic is checked.
pub fn parse_memory_size(input: &str) -> Result<usize, SizeError> {
    let input = input.trim();
    let last = *input.as_bytes().last().ok_or(SizeError::Empty)?;
    let (number, multiplier, has_suffix) = if last.is_ascii_digit() {
        (input, 1_u128, false)
    } else {
        let multiplier = match last.to_ascii_uppercase() {
            b'K' => 1_u128 << 10,
            b'M' => 1_u128 << 20,
            b'G' => 1_u128 << 30,
            b'T' => 1_u128 << 40,
            _ => return Err(SizeError::UnknownSuffix),
        };
        (&input[..input.len() - 1], multiplier, true)
    };
    if number.len() > 39 {
        return Err(SizeError::Overflow);
    }
    let bytes = if let Some((whole, fraction)) = number.split_once('.') {
        if !has_suffix || fraction.is_empty() {
            return Err(SizeError::InvalidNumber);
        }
        let whole = if whole.is_empty() { 0 } else { decimal(whole)? };
        let fraction_value = decimal(fraction)?;
        let digits = u32::try_from(fraction.len()).map_err(|_| SizeError::Overflow)?;
        let divisor = 10_u128.checked_pow(digits).ok_or(SizeError::Overflow)?;
        whole
            .checked_mul(multiplier)
            .and_then(|n| {
                fraction_value
                    .checked_mul(multiplier)
                    .and_then(|v| n.checked_add(v / divisor))
            })
            .ok_or(SizeError::Overflow)?
    } else {
        decimal(number)?
            .checked_mul(multiplier)
            .ok_or(SizeError::Overflow)?
    };
    usize::try_from(bytes).map_err(|_| SizeError::Overflow)
}
fn decimal(input: &str) -> Result<u128, SizeError> {
    if input.is_empty() {
        return Err(SizeError::InvalidNumber);
    }
    input.bytes().try_fold(0_u128, |value, digit| {
        if !digit.is_ascii_digit() {
            return Err(SizeError::InvalidNumber);
        }
        value
            .checked_mul(10)
            .and_then(|v| v.checked_add(u128::from(digit - b'0')))
            .ok_or(SizeError::Overflow)
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeRole {
    Writer,
    Replica,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Coverage {
    Unmanaged,
    Disabled,
    Managed,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Provenance {
    Cli,
    Environment,
    Default,
    Detected,
}
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ValueSources {
    pub cli: Option<String>,
    pub environment: Option<String>,
    pub default: Option<usize>,
}
impl ValueSources {
    pub const fn fixed(bytes: usize) -> Self {
        Self {
            cli: None,
            environment: None,
            default: Some(bytes),
        }
    }
    const fn supplied(&self) -> bool {
        self.cli.is_some() || self.environment.is_some() || self.default.is_some()
    }
    fn resolve(&self, setting: &str) -> Result<Option<ResolvedValue>, ConfigError> {
        let selected = self.cli.as_ref().map(|v| (v, Provenance::Cli)).or_else(|| {
            self.environment
                .as_ref()
                .map(|v| (v, Provenance::Environment))
        });
        if let Some((raw, source)) = selected {
            let bytes = parse_memory_size(raw).map_err(|error| ConfigError {
                kind: ConfigErrorKind::InvalidSize(error),
                detail: format!("{setting} ({source:?}) = {raw:?}"),
                terms: Vec::new(),
                attempted: Some(SuppliedValue {
                    setting: setting.to_owned(),
                    raw: raw.clone(),
                    source,
                }),
            })?;
            Ok(Some(ResolvedValue {
                setting: setting.to_owned(),
                bytes,
                source,
            }))
        } else {
            Ok(self.default.map(|bytes| ResolvedValue {
                setting: setting.to_owned(),
                bytes,
                source: Provenance::Default,
            }))
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResolvedValue {
    pub setting: String,
    pub bytes: usize,
    pub source: Provenance,
}
#[derive(Clone, Copy, Debug)]
pub enum DefaultCap {
    Fixed(usize),
    Rule(fn(RuntimeRole, usize) -> Result<usize, ConfigError>),
}
impl DefaultCap {
    fn evaluate(self, role: RuntimeRole, envelope: usize) -> Result<usize, ConfigError> {
        match self {
            Self::Fixed(bytes) => Ok(bytes),
            Self::Rule(calculate) => calculate(role, envelope),
        }
    }
}
#[derive(Clone, Copy, Debug)]
pub enum RegistrationState {
    Unmanaged,
    Disabled,
    Managed {
        default: Option<DefaultCap>,
        minimum: usize,
    },
}
#[derive(Clone, Copy, Debug)]
pub struct Registration {
    pub group: Group,
    pub state: RegistrationState,
}
#[derive(Clone, Debug, Default)]
pub struct NodeEnvelope {
    pub host_bytes: Option<usize>,
    pub cgroup_bytes: Option<usize>,
    pub explicit: ValueSources,
}
#[derive(Clone, Debug)]
pub struct ResolveInput {
    pub envelope: NodeEnvelope,
    pub headroom: ValueSources,
    pub role: RuntimeRole,
    pub registrations: [Option<Registration>; 6],
    pub overrides: [ValueSources; 6],
}
/// Supported ingestion overhead policy; exact schema/registry feasibility is
/// checked by the ingestion runtime before accepting input.
pub const MIN_INGESTION_BYTES: usize = 64 << 20;

/// Register retained ingestion input only. Neighboring groups remain unmanaged.
pub const fn ingestion_registration(role: RuntimeRole, envelope: usize) -> Registration {
    Registration {
        group: Group::Ingestion,
        state: match role {
            RuntimeRole::Writer => RegistrationState::Managed {
                default: Some(DefaultCap::Fixed(envelope / 4)),
                minimum: MIN_INGESTION_BYTES,
            },
            RuntimeRole::Replica => RegistrationState::Disabled,
        },
    }
}

/// Pure startup adoption helper. Explicit headroom overrides the documented
/// default of max(64 MiB, 10% of the effective envelope).
pub fn resolve_ingestion_profile(
    envelope: NodeEnvelope,
    mut headroom: ValueSources,
    role: RuntimeRole,
    ingestion: ValueSources,
) -> Result<ResolvedProfile, ConfigError> {
    let mut terms = Vec::new();
    let effective =
        resolve_envelope(&envelope, &mut terms).map_err(|error| error.with_terms(&terms))?;
    headroom.default = Some(MIN_INGESTION_BYTES.max(effective / 10));
    let mut overrides = std::array::from_fn(|_| ValueSources::default());
    overrides[Group::Ingestion.index()] = ingestion;
    let mut registrations = [None; 6];
    registrations[Group::Ingestion.index()] = Some(ingestion_registration(role, effective));
    resolve_profile(&ResolveInput {
        envelope,
        headroom,
        role,
        registrations,
        overrides,
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResolvedGroup {
    pub group: Group,
    pub coverage: Coverage,
    pub cap: Option<ResolvedValue>,
    pub minimum: usize,
}
#[derive(Clone, Debug)]
pub struct ResolvedProfile {
    envelope: usize,
    headroom: ResolvedValue,
    groups: [ResolvedGroup; 6],
    terms: Vec<ResolvedValue>,
    role: RuntimeRole,
}
impl ResolvedProfile {
    pub const fn envelope(&self) -> usize {
        self.envelope
    }
    pub const fn role(&self) -> RuntimeRole {
        self.role
    }
    pub const fn groups(&self) -> &[ResolvedGroup; 6] {
        &self.groups
    }
    pub const fn headroom(&self) -> &ResolvedValue {
        &self.headroom
    }
    pub fn terms(&self) -> &[ResolvedValue] {
        &self.terms
    }
    pub fn unmanaged(&self) -> impl Iterator<Item = Group> + '_ {
        self.groups
            .iter()
            .filter(|g| g.coverage == Coverage::Unmanaged)
            .map(|g| g.group)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConfigErrorKind {
    InvalidSize(SizeError),
    MissingEnvelope,
    MissingHeadroom,
    DuplicateRegistration(Group),
    UnsupportedOverride(Group),
    MissingDefault(Group),
    BelowMinimum(Group),
    ZeroEnvelope,
    ArithmeticOverflow,
    ExceedsEnvelope,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SuppliedValue {
    pub setting: String,
    pub raw: String,
    pub source: Provenance,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConfigError {
    pub kind: ConfigErrorKind,
    pub detail: String,
    pub terms: Vec<ResolvedValue>,
    pub attempted: Option<SuppliedValue>,
}
impl ConfigError {
    pub const fn new(kind: ConfigErrorKind, detail: String) -> Self {
        Self {
            kind,
            detail,
            terms: Vec::new(),
            attempted: None,
        }
    }
    fn with_terms(mut self, terms: &[ResolvedValue]) -> Self {
        let mut context = terms.to_vec();
        for term in self.terms {
            if !context.contains(&term) {
                context.push(term);
            }
        }
        self.terms = context;
        self
    }
}
impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:?}: {}; terms: {:?}",
            self.kind, self.detail, self.terms
        )
    }
}
impl std::error::Error for ConfigError {}

/// Resolve every registered default once, then select CLI > environment > default.
/// Unknown groups receive no allowance; unused envelope does not fund unmanaged paths.
pub fn resolve_profile(input: &ResolveInput) -> Result<ResolvedProfile, ConfigError> {
    let mut terms = Vec::new();
    let envelope =
        resolve_envelope(&input.envelope, &mut terms).map_err(|error| error.with_terms(&terms))?;
    let headroom = input
        .headroom
        .resolve("memory-headroom")
        .map_err(|error| error.with_terms(&terms))?
        .ok_or_else(|| {
            ConfigError::new(
                ConfigErrorKind::MissingHeadroom,
                "register explicit headroom or a documented default".to_owned(),
            )
            .with_terms(&terms)
        })?;
    terms.push(headroom.clone());
    let groups =
        resolve_groups(input, envelope, &mut terms).map_err(|error| error.with_terms(&terms))?;
    let sum = groups
        .iter()
        .filter_map(|g| g.cap.as_ref())
        .try_fold(headroom.bytes, |sum, cap| sum.checked_add(cap.bytes))
        .ok_or_else(|| ConfigError {
            kind: ConfigErrorKind::ArithmeticOverflow,
            detail: format!("sum of caps plus headroom; envelope={envelope}"),
            terms: terms.clone(),
            attempted: None,
        })?;
    if sum > envelope {
        return Err(ConfigError {
            kind: ConfigErrorKind::ExceedsEnvelope,
            detail: format!(
                "managed caps plus headroom={sum}, envelope={envelope}; unmanaged groups have no guarantee"
            ),
            terms,
            attempted: None,
        });
    }
    Ok(ResolvedProfile {
        envelope,
        headroom,
        groups,
        terms,
        role: input.role,
    })
}
fn resolve_envelope(
    input: &NodeEnvelope,
    terms: &mut Vec<ResolvedValue>,
) -> Result<usize, ConfigError> {
    for (setting, value) in [("host", input.host_bytes), ("cgroup", input.cgroup_bytes)] {
        if let Some(bytes) = value {
            terms.push(ResolvedValue {
                setting: setting.to_owned(),
                bytes,
                source: Provenance::Detected,
            });
        }
    }
    if let Some(explicit) = input.explicit.resolve("memory-envelope")? {
        terms.push(explicit);
    }
    let envelope = terms.iter().map(|value| value.bytes).min().ok_or_else(|| {
        ConfigError::new(
            ConfigErrorKind::MissingEnvelope,
            "no finite source; supply memory-envelope".to_owned(),
        )
    })?;
    if envelope == 0 {
        return Err(ConfigError::new(
            ConfigErrorKind::ZeroEnvelope,
            "envelope must be positive".to_owned(),
        ));
    }
    Ok(envelope)
}

fn resolve_groups(
    input: &ResolveInput,
    envelope: usize,
    terms: &mut Vec<ResolvedValue>,
) -> Result<[ResolvedGroup; 6], ConfigError> {
    let mut groups = std::array::from_fn(|index| ResolvedGroup {
        group: Group::ALL[index],
        coverage: Coverage::Unmanaged,
        cap: None,
        minimum: 0,
    });
    let mut seen = [false; 6];
    for registration in input.registrations.iter().flatten() {
        let index = registration.group.index();
        if seen[index] {
            return Err(ConfigError::new(
                ConfigErrorKind::DuplicateRegistration(registration.group),
                "each group may register once".to_owned(),
            ));
        }
        seen[index] = true;
        let group = &mut groups[index];
        match registration.state {
            RegistrationState::Unmanaged => {}
            RegistrationState::Disabled => group.coverage = Coverage::Disabled,
            RegistrationState::Managed { default, minimum } => {
                let default = default
                    .ok_or_else(|| {
                        ConfigError::new(
                            ConfigErrorKind::MissingDefault(group.group),
                            "managed group needs a registered default".to_owned(),
                        )
                    })?
                    .evaluate(input.role, envelope)?;
                let mut sources = input.overrides[index].clone();
                // Defaults are registered by the subsystem, never by the override source.
                if sources.default.is_some() {
                    return Err(ConfigError::new(
                        ConfigErrorKind::UnsupportedOverride(group.group),
                        "group default belongs in its registration".to_owned(),
                    ));
                }
                sources.default = Some(default);
                let cap = sources.resolve(group.group.name())?.ok_or_else(|| {
                    ConfigError::new(
                        ConfigErrorKind::MissingDefault(group.group),
                        "missing cap".to_owned(),
                    )
                })?;
                terms.push(cap.clone());
                if cap.bytes == 0 || cap.bytes < minimum {
                    return Err(ConfigError {
                        kind: ConfigErrorKind::BelowMinimum(group.group),
                        detail: format!(
                            "cap={} minimum={minimum}; managed caps must be positive",
                            cap.bytes
                        ),
                        terms: terms.clone(),
                        attempted: None,
                    });
                }
                group.coverage = Coverage::Managed;
                group.minimum = minimum;
                group.cap = Some(cap);
            }
        }
    }
    for group in &groups {
        if group.coverage != Coverage::Managed && input.overrides[group.group.index()].supplied() {
            return Err(ConfigError::new(
                ConfigErrorKind::UnsupportedOverride(group.group),
                format!("{:?} group cannot have a cap override", group.coverage),
            ));
        }
    }
    Ok(groups)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn checked_size_grammar() {
        for (text, bytes) in [
            ("512M", 512 << 20),
            ("1.5G", 3 << 29),
            (" .5g ", 1 << 29),
            ("0", 0),
            ("1.1K", 1126),
        ] {
            assert_eq!(parse_memory_size(text), Ok(bytes));
        }
        for text in [
            "",
            "+1",
            "-1K",
            "1e3",
            "1..2G",
            "1.G",
            ".5",
            "1.5",
            "9999999999999999999999999999999999999999999T",
            "340282366920938463463374607431768211455T",
        ] {
            assert!(parse_memory_size(text).is_err(), "{text}");
        }
        assert_eq!(
            parse_memory_size(&format!("{}0", usize::MAX)),
            Err(SizeError::Overflow)
        );
    }
    #[test]
    fn ingestion_defaults_roles_and_limits() {
        let envelope = NodeEnvelope {
            explicit: ValueSources::fixed(1 << 30),
            ..NodeEnvelope::default()
        };
        let profile = resolve_ingestion_profile(
            envelope.clone(),
            ValueSources::default(),
            RuntimeRole::Writer,
            ValueSources::default(),
        )
        .unwrap();
        assert_eq!(profile.groups()[0].coverage, Coverage::Managed);
        assert_eq!(profile.groups()[0].cap.as_ref().unwrap().bytes, 256 << 20);
        assert_eq!(profile.headroom().bytes, (1 << 30) / 10);
        assert_eq!(profile.unmanaged().count(), 5);
        let profile = resolve_ingestion_profile(
            envelope.clone(),
            ValueSources::default(),
            RuntimeRole::Replica,
            ValueSources::default(),
        )
        .unwrap();
        assert_eq!(profile.groups()[0].coverage, Coverage::Disabled);
        let override_cap = ValueSources {
            cli: Some("64M".to_owned()),
            ..ValueSources::default()
        };
        assert_eq!(
            resolve_ingestion_profile(
                envelope.clone(),
                ValueSources::default(),
                RuntimeRole::Writer,
                override_cap.clone()
            )
            .unwrap()
            .groups()[0]
                .cap
                .as_ref()
                .unwrap()
                .source,
            Provenance::Cli
        );
        assert_eq!(
            resolve_ingestion_profile(
                envelope.clone(),
                ValueSources::default(),
                RuntimeRole::Replica,
                override_cap
            )
            .unwrap_err()
            .kind,
            ConfigErrorKind::UnsupportedOverride(Group::Ingestion)
        );
        for invalid in [
            "0",
            "63M",
            "bad",
            "999999999999999999999999999999999999999999T",
            "1G",
        ] {
            assert!(
                resolve_ingestion_profile(
                    envelope.clone(),
                    ValueSources::default(),
                    RuntimeRole::Writer,
                    ValueSources {
                        cli: Some(invalid.to_owned()),
                        ..ValueSources::default()
                    }
                )
                .is_err()
            );
        }
        let small = NodeEnvelope {
            explicit: ValueSources::fixed(128 << 20),
            ..NodeEnvelope::default()
        };
        assert!(
            resolve_ingestion_profile(
                small,
                ValueSources::default(),
                RuntimeRole::Writer,
                ValueSources::default()
            )
            .is_err()
        );
    }
    #[test]
    fn ingestion_sources_use_effective_envelope_and_checked_headroom() {
        let envelope = NodeEnvelope {
            host_bytes: Some(8 << 30),
            cgroup_bytes: Some(256 << 20),
            explicit: ValueSources::fixed(1 << 30),
        };
        let profile = resolve_ingestion_profile(
            envelope.clone(),
            ValueSources::default(),
            RuntimeRole::Writer,
            ValueSources::default(),
        )
        .unwrap();
        assert_eq!(profile.envelope(), 256 << 20);
        assert_eq!(profile.headroom().bytes, MIN_INGESTION_BYTES);
        assert_eq!(
            profile.groups()[0].cap.as_ref().unwrap().bytes,
            MIN_INGESTION_BYTES
        );
        let cap = ValueSources {
            cli: Some("64M".to_owned()),
            environment: Some("bad".to_owned()),
            default: None,
        };
        let headroom = ValueSources {
            cli: None,
            environment: Some("32M".to_owned()),
            default: None,
        };
        let profile =
            resolve_ingestion_profile(envelope.clone(), headroom, RuntimeRole::Writer, cap)
                .unwrap();
        assert_eq!(profile.headroom().source, Provenance::Environment);
        assert_eq!(
            profile.groups()[0].cap.as_ref().unwrap().source,
            Provenance::Cli
        );
        let headroom = ValueSources {
            cli: Some(usize::MAX.to_string()),
            ..ValueSources::default()
        };
        assert_eq!(
            resolve_ingestion_profile(
                envelope,
                headroom,
                RuntimeRole::Writer,
                ValueSources::default()
            )
            .unwrap_err()
            .kind,
            ConfigErrorKind::ArithmeticOverflow
        );
    }
    fn context_fixture() -> ResolveInput {
        ResolveInput {
            envelope: NodeEnvelope {
                host_bytes: Some(1024),
                cgroup_bytes: Some(512),
                explicit: ValueSources::fixed(256),
            },
            headroom: ValueSources {
                cli: None,
                environment: Some("16".to_owned()),
                default: Some(0),
            },
            role: RuntimeRole::Writer,
            registrations: [
                Some(Registration {
                    group: Group::Ingestion,
                    state: RegistrationState::Managed {
                        default: Some(DefaultCap::Fixed(64)),
                        minimum: 1,
                    },
                }),
                None,
                None,
                None,
                None,
                None,
            ],
            overrides: std::array::from_fn(|_| ValueSources::default()),
        }
    }
    fn assert_known_context(error: &ConfigError, includes_headroom: bool) {
        for (name, bytes, source) in [
            ("host", 1024, Provenance::Detected),
            ("cgroup", 512, Provenance::Detected),
            ("memory-envelope", 256, Provenance::Default),
        ] {
            assert!(error.terms.contains(&ResolvedValue {
                setting: name.to_owned(),
                bytes,
                source
            }));
        }
        if includes_headroom {
            assert!(error.terms.contains(&ResolvedValue {
                setting: "memory-headroom".to_owned(),
                bytes: 16,
                source: Provenance::Environment
            }));
        }
    }
    #[test]
    fn every_failure_preserves_known_resolution_terms() {
        let mut input = context_fixture();
        input.overrides[0].cli = Some("bad".to_owned());
        let error = resolve_profile(&input).unwrap_err();
        assert_known_context(&error, true);
        assert_eq!(
            error.attempted,
            Some(SuppliedValue {
                setting: "ingestion".to_owned(),
                raw: "bad".to_owned(),
                source: Provenance::Cli
            })
        );
        input.overrides[0] = ValueSources::default();
        input.headroom.cli = Some("bad".to_owned());
        assert_known_context(&resolve_profile(&input).unwrap_err(), false);
        input.headroom.cli = None;
        input.registrations[1] = input.registrations[0];
        assert_known_context(&resolve_profile(&input).unwrap_err(), true);
        input.registrations[1] = None;
        input.overrides[1].environment = Some("1".to_owned());
        assert_known_context(&resolve_profile(&input).unwrap_err(), true);
        input.overrides[1] = ValueSources::default();
        input.registrations[0] = Some(Registration {
            group: Group::Ingestion,
            state: RegistrationState::Managed {
                default: None,
                minimum: 1,
            },
        });
        assert_known_context(&resolve_profile(&input).unwrap_err(), true);
        fn failing_default(_: RuntimeRole, _: usize) -> Result<usize, ConfigError> {
            Err(ConfigError::new(
                ConfigErrorKind::ArithmeticOverflow,
                "default rule overflow".to_owned(),
            ))
        }
        input.registrations[0] = Some(Registration {
            group: Group::Ingestion,
            state: RegistrationState::Managed {
                default: Some(DefaultCap::Rule(failing_default)),
                minimum: 1,
            },
        });
        assert_known_context(&resolve_profile(&input).unwrap_err(), true);
        input.envelope.explicit.cli = Some("bad".to_owned());
        let error = resolve_profile(&input).unwrap_err();
        assert_eq!(error.terms.len(), 2);
        assert_eq!(error.terms[0].source, Provenance::Detected);
        assert_eq!(error.attempted.unwrap().source, Provenance::Cli);
    }
    #[test]
    fn defaults_run_once_even_when_overridden_and_roles_reresolve() {
        static CALLS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        fn default(role: RuntimeRole, envelope: usize) -> Result<usize, ConfigError> {
            CALLS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(envelope / if role == RuntimeRole::Writer { 4 } else { 8 })
        }
        let mut input = context_fixture();
        input.registrations[0] = Some(Registration {
            group: Group::Ingestion,
            state: RegistrationState::Managed {
                default: Some(DefaultCap::Rule(default)),
                minimum: 1,
            },
        });
        input.overrides[0].cli = Some("32".to_owned());
        assert_eq!(
            resolve_profile(&input).unwrap().groups()[0]
                .cap
                .as_ref()
                .unwrap()
                .bytes,
            32
        );
        assert_eq!(CALLS.load(std::sync::atomic::Ordering::SeqCst), 1);
        input.overrides[0] = ValueSources::default();
        assert_eq!(
            resolve_profile(&input).unwrap().groups()[0]
                .cap
                .as_ref()
                .unwrap()
                .bytes,
            64
        );
        input.role = RuntimeRole::Replica;
        assert_eq!(
            resolve_profile(&input).unwrap().groups()[0]
                .cap
                .as_ref()
                .unwrap()
                .bytes,
            32
        );
        assert_eq!(CALLS.load(std::sync::atomic::Ordering::SeqCst), 3);
    }
}
