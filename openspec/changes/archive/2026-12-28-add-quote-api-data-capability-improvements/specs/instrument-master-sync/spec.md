## ADDED Requirements

### Requirement: Instrument Master Exposes Lot Size And Tick Size
The instrument master SHALL expose optional `lot_size` and `tick_size` fields on instruments, populated where the source provides them, without changing behavior for instruments where they are unknown.

#### Scenario: HKEX instrument exposes board lot and tick
- **WHEN** a caller reads an HKEX instrument whose master data provides board lot and tick size
- **THEN** the `InstrumentResponse` SHALL include the populated `lot_size` and `tick_size` values

#### Scenario: Unknown values are null
- **WHEN** a caller reads an instrument for which the source does not provide these fields (e.g. an A-share instrument)
- **THEN** `lot_size` and `tick_size` SHALL be null and no existing field SHALL change

#### Scenario: Futures contract multiplier field is documented
- **WHEN** a maintainer looks for a futures contract multiplier
- **THEN** the documentation SHALL name the existing response field that carries it
