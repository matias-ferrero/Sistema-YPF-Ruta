# 2025-2c-tp-grupal-rayondelacabeza

# card

```bash
cargo run --package card --bin card arg1 arg2 arg3
```

-   arg1 = id_empresa
-   arg2 = id_tarjeta
-   arg 3 = direccion de estaciond de servicios

TODO:

-   Hardcodeado las address de terminal y company_address

# surtidor

```bash
cargo run --package gas_pump -- <id>
```

# empresa

```bash
cargo run --package company
```

# Running with logs

# info level logs

```bash
RUST_LOG=info cargo run --package gas_pump -- 1
```

# debug level logs (more verbose)

```bash
RUST_LOG=debug cargo run --package gas_pump -- 1
```
