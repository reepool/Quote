## 1. Precision Policy

- [x] 1.1 Define versioned field-specific TDX precision allowances and factor relative-error gate.
- [x] 1.2 Implement same-date rounded-match classification without changing exact semantics.
- [x] 1.3 Preserve field differences, factor errors, and policy metadata in results.

## 2. Quality Gates And Reporting

- [x] 2.1 Treat accepted rounded matches as compatible in rebuild quality gates.
- [x] 2.2 Report exact, rounded, shifted, and conflict counts separately.

## 3. Tests And Verification

- [x] 3.1 Test exact, cash rounding, share rounding, rights-field rounding, factor rejection, and shifted-date behavior.
- [x] 3.2 Run focused governance, rebuild, scheduler, compile, and diff checks.

## 4. Segmented Coverage Repair

- [x] 4.1 Load overlapping CNInfo and TDX endpoint-status intervals instead of requiring one containing row.
- [x] 4.2 Merge accepted intervals per instrument and source profile with explicit gap diagnostics.
- [x] 4.3 Add unit and targeted 600108.SH regression verification.
