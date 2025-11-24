# 2025-2c-tp-grupal-rayondelacabeza

# card

```bash
cargo run --package card --bin card arg1 arg2
```

-   arg1 = id_empresa
-   arg2 = id_tarjeta

# surtidor

```bash
cargo run --package gas_pump -- <amount>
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

to get info for a especific pump

````bash
2>&1 | grep 9004

# EmpresaHandler

```bash
cargo run --package company
````

# AdminEmpresa

```bash
cargo run --package company_admin -- <company_id>
```

# AdminRegional

```bash
cargo run --package regional_admin -- <reg_admin_id>
```
