# DRIFT tooling and vendored bridge

This directory holds DRIFT CLI/source pins (`cli-version`, `revision`), the
vendored `drift_v` bridge (`bridges/drift_v/` with `PROVENANCE.sha256`), the
bridge test harnesses (`tests/`), and the local/PR runner scripts
(`run-drift.sh`, `run-pr-tests.sh`).

Contracts in `.drift/contracts/flow-*.toml` remain unapproved drafts until
the repository owner reviews and runs `drift approve`. Never copy approval
seals from another repository or self-approve on the owner's behalf.
