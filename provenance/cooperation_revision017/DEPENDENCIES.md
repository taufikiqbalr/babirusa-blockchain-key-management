# Dependency records

The portable extension pins the direct scientific packages used for the experiments. `original_export_dependency_metadata.json` is the earlier export-time dependency record, preserved exactly; it is not a complete historical lockfile. `verification_environment_requirements.txt` records the new isolated environment used only for release verification. Its transitive dependencies must not be represented as measured native-experiment dependencies. No new performance measurements were taken with this environment.
