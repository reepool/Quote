## 1. Runtime Hardening

- [x] 1.1 Add configurable force-refresh job names for shared instrument-master governance.
- [x] 1.2 Configure `daily_data_update` and `industry_standard_sync` to force A-share master governance before resolving current target instruments.
- [x] 1.3 Move the scheduled `industry_standard_sync` window to after market close.
- [x] 1.4 Keep other current research, financial, and snapshot jobs on freshness-gated governance unless they have a specific current-universe consistency requirement.

## 2. Source-Files-Unchanged Repair

- [x] 2.1 Add a storage query for latest cached official Shenwan classification rows by exchange and instrument.
- [x] 2.2 Repair missing authoritative memberships from cached classification history plus taxonomy when source files are unchanged.
- [x] 2.3 Preserve degraded reporting when cached history cannot cover the missing instruments.

## 3. Documentation And Validation

- [x] 3.1 Update scheduler, config, instrument-master governance, and research execution docs.
- [x] 3.2 Add unit coverage for unchanged-source repair, daily-update forced governance, and research-task forced governance.
- [x] 3.3 Run focused pytest, py_compile, and OpenSpec validation.
