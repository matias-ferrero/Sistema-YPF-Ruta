# 2025-2c-tp-grupal-rayondelacabeza

## card

```bash
cargo run --package card --bin card arg1 arg2
```

-   arg1 = id_empresa
-   arg2 = id_tarjeta

TODO:

-   Hardcodeado las address de terminal y company_address

## surtidor

```bash
cargo run --package gas_pump -- <amount>
```

## Running with logs

### info level logs

```bash
RUST_LOG=info cargo run --package gas_pump -- 1
```

### debug level logs (more verbose)

```bash
RUST_LOG=debug cargo run --package gas_pump -- 1
```

to get info for a specific pump

```bash
2>&1 | grep 9004
```

# EmpresaHandler

```bash
cargo run --package company
```

## AdminEmpresa

```bash
cargo run --package company_admin -- <company_id>
```

## AdminRegional

```bash
cargo run --package regional_admin -- <reg_admin_id>
```

# Tests

## Listing Available Tests

```bash
cargo test -p integration-tests -- --list
```

## Running All Tests

```bash
RUST_LOG=info cargo test -p integration-tests -- --nocapture
```

## Running Specific Tests

### End-to-End System Tests

```bash
RUST_LOG=info cargo test -p integration-tests test_complete_system_end_to_end -- --nocapture
RUST_LOG=info cargo test -p integration-tests test_system_resilience -- --nocapture
```

### Bully Algorithm Tests

```bash
RUST_LOG=info cargo test -p integration-tests test_global_bully_algorithm -- --nocapture
RUST_LOG=info cargo test -p integration-tests bully -- --nocapture
```

### Expense Processing Tests

```bash
RUST_LOG=info cargo test -p integration-tests test_expense_consistency_during_leader_changes -- --nocapture
RUST_LOG=info cargo test -p integration-tests expense -- --nocapture
```

### Communication Tests (Run individually to avoid port conflicts)

```bash
cargo test -p integration-tests test_company_expense_processing -- --nocapture
cargo test -p integration-tests test_card_pump_communication_only -- --nocapture
cargo test -p integration-tests test_regional_admin_pump_connection -- --nocapture
```

### Integration Tests by Category

```bash
# All bully algorithm tests
RUST_LOG=info cargo test -p integration-tests bully -- --nocapture

# All expense recovery tests
RUST_LOG=info cargo test -p integration-tests expense -- --nocapture

# All integration tests
RUST_LOG=info cargo test -p integration-tests integration -- --nocapture
```

## Test Live System

### Start full system and observe

```bash
# Terminal 1: Start pumps
RUST_LOG=info cargo run --package gas_pump -- 5

# Terminal 2: Start cards and make transactions
RUST_LOG=info cargo run --package card --bin card 1 12345

# Terminal 3: Monitor leader election
RUST_LOG=info cargo run --package gas_pump -- 5 2>&1 | grep "LEADER\|ELECTION\|9004"
```
