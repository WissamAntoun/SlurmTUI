# SlurmTUI reference notes

These notes describe the implementation reviewed on **2026-11-29**, with package
version **0.6.3**. They are a reference for future development, maintained alongside
the code. Source remains authoritative when the two disagree.

| Document | Contents |
| --- | --- |
| [Architecture](architecture.md) | App purpose, module boundaries, startup, data flow, and refresh lifecycle |
| [Screens](screens.md) | Each screen/widget, actions, navigation, and presentation |
| [Slurm integration](slurm-and-monitoring.md) | Commands, JSON schemas, aggregation, log paths, and SSH access |
| [Configuration and development](configuration-and-development.md) | Settings, CLI, local validation, packaging, and releases |
| [Known issues](known-issues.md) | Source-level discrepancies and limitations to revisit |

[AGENTS.md](../AGENTS.md) gives working instructions.
[Daily logs](../logs/README.md) preserve what changed and why.

Keep design descriptions here current; put the chronological account of work in
the dated logs. Known issues are observations from source review unless a runtime
reproduction is explicitly recorded.
