# Sistema YPF Ruta - Grupo RayonDeLaCabeza

YPF Ruta es un sistema que permite a las empresas centralizar el pago y el control de gasto de combustible para su flota de vehículos.

---
## Contenidos

- [Authors](#authors)
- [Actores (y Entidades)](#actores-y-entidades)
    - [Administrador de Empresa](#administrador-de-empresa)
    - [Empresa Handler](#empresa-handler)
    - [Tarjeta Ruta](#tarjeta-ruta)
    - [Estación de Servicio](#estación-de-servicio)
    - [Surtidor](#surtidor)
    - [Administrador Regional](#administrador-regional)
    - [Gasto](#gasto)
- [Casos de Interes](#casos-de-interes)
- [Protocolo de Comunicación](#protocolo-de-comunicación)

---
## Authors

| Name                             | Student ID | Email                  | GitHub profile                                        |
| -------------------------------- | ---------- | ---------------------- | ----------------------------------------------------- |
| Franco Ricciardo Calderaro       | 109907     | fricciardo@fi.uba.ar   | [FrancoRicciardo](https://github.com/FrancoRicciardo) |
| Florencia Natalia Pratto         | 110416     | fnpratto@fi.uba.ar     | [fnpratto](https://github.com/fnpratto)               |
| Matias Agustin Ferrero Cipolla   | 109886     | mferreroc@fi.uba.ar    | [matias-ferrero](https://github.com/matias-ferrero)   |
| Jesabel Melissa Soledad Pugliese | 110860     | jpugliese@fi.uba.ar    | [jesapugliese](https://github.com/jesapugliese)       |

---

## Actores (y Entidades)

### Administrador de Empresa
**Finalidad:**
Su rol es ser el intermediario entre nuestro sistema y la empresa. Este va establecer los límites de la tarjeta de cada trabajador, el límite total de la tarjeta de la empresa y el que va poder estar al tanto de sus cuentas.

**Estado Interno:**
```rust
struct AdminEmpresa {
    empresa: Addr<EmpresaHandler>,
    asociados: HashMap<id, Addr<TarjetaRuta>>
}
```
**Mensajes (hacia EmpresaHandler):**
- pedir_saldo_total() 
- cargar_saldo(monto)
- chequear_limite_tarjeta(id_tarjeta)
- establecer_saldo_vehículo(enum, id, monto)

---
### Empresa Handler
**Finalidad:**
Este es nuestra interfaz que va guardar la información de la empresa, tenemos datos en común con el administrador de la empresa como saldo_cuenta (que puede aumentar por el administrador o disminuir a fin de mes). Y datos que solo nosotros podemos modificar como la queue. El nodo empresa va a recibir los gastos del admin regional de ypf, a fin de mes se  va descontar su saldo con respecto a los gastos. Reporta problemas con el límite de la empresa al administrador Empresa. En un día aleatorio del mes se va a saldar la cuenta por si quedaron algunos gastos sin pagar.

**Estado Interno:**
```rust
struct EmpresaHandler {
    nombre: String,
    asociados: HashMap<id, Addr<TarjetaRuta>>,
    saldo_cuenta: f64,  // min = 0
    gastos: Queue<Gasto>,
    admin_empresas: HashMap<id, Addr<AdminEmpresa>>
}
```
**Mensajes (hacia AdminEmpresa):**
- reportar_gasto_mensual(deuda)
- mandar_saldo_total()
- mandar_saldo_tarjeta()
- avisar_de_correcta_carga_saldo()
- avisar_de_correcto_establecimiento_saldo()


**Mensajes (hacia AdminRegional):**
- avisar_nuevo_handler()
- avisar_correcto_registro()

**Mensaje (hacia TarjetaRuta):**
- mandar_saldo_tarjeta()

---
### Administrador Regional
**Finalidad:**
El administrador regional recibe los gastos de las estaciones de servicios y se los manda a sus respectivos "nodo empresa", es decir a cada EmpresaHandler correspondiente (Puede ser por chunks o de forma individual, para minimizar mensajes en la red, podría ser por chunks). La direccion de la empresa va a aparecer en el pago (tarjeta tiene address)

**Estado Interno:**
```rust
struct AdminRegional {
    pagos_sin_procesar:Queue<TarjetaRuta>
}
```

**Mensaje (hacia EmpresaHandler):**
- mandar_empresa_pago()

**Mensaje (hacia EstacionDeServicio):**
- avisar_de_correcto_registro()
---
### Estación de Servicio
**Finalidad:**
El rol de la estación de servicio es recibir pedidos de carga, chequear el saldo y en caso de cumplirse se le informará al administrador regional el respectivo gasto (cuando haya una cierta cantidad de pagos a enviar). Lo expresamos de esta forma como una entidad, sin embargo, una estación sera representada como un Surtidor Líder.

**Estado Interno:**
```rust
struct EstacionDeServicio { // realmente es un Surtidor (Lider)
    surtidores: Queue<Addr<Surtidor>>,
    pagos_sin_procesar: Queue<TarjetaRuta>,
    admin_regional: Addr<AdminRegional>
}
```
**Mensaje (hacia AdminRegional):**
- mandar_a_admin_pago()

**Mensajes (hacia Surtidor):**
- avisar_de_correcto_registro()
- procesar_pago(codigo_operacion, id_empresa, id_tarjeta, litros, limite, address_tarjeta)


---
### Surtidor
**Finalidad:**
Sera la entidad encargada de satisfacers los pedidos de cargar de los vehículos. Como tomamos la convención de la elección de un líder, será éste quien vaya delegando los pedidos recibidos hacia el resto de los surtidores. Por ende, solo se encargarán de satisfacer esos pedidos delegados. Y en caso de caerse de la red el lider, se convocará a una elección.

**Estado Interno:**
```rust
struct Surtidor {
    surtidores: Queue<Addr<Surtidor>>,
    pagos_sin_procesar: Queue<TarjetaRuta>,
    admin_regional: Addr<AdminRegional>
}
```

**Mensaje (hacia EstacionDeServicio (Surtidor Lider)):**
- registrar_pago(codigo_operacion, id_empresa, id_tarjeta, gasto, fecha) 

**Mensaje (hacia otro Surtidor):**
- seleccionar_estacion_de_servicio()

---
### Tarjeta Ruta
**Finalidad:**
Cada vehículo va a tener su tarjeta ruta, el cual su límite puede estar establecido por el administrador de la empresa o sin límite. Este limite va ser chequeado por EstacionDeServicio (Surtidor Lider) y en caso de no tener el saldo suficiente para hacer la transaccion se lo rechazará y no se registrará ese gasto. 

**Estado Interno:**
```rust
struct TarjetaRuta {
    id_tarjeta: u32,
    empresa: Addr<EmpresaHandler>
}
```

**Mensaje (hacia EmpresaHandler):**
- iniciar_operacion()

**Mensaje (hacia EstacionDeServicio (Surtidor Lider)):**
- cargar_nafta(codigo_operacion, id_empresa, id_tarjeta, litros, limite) → gasto // puede ser negativo (no se pude efectivisar), o positivo (todo en orden)

---
### Gasto
Esta será una simple estructura (no actor) que nos ayudará a representar de mejor manera un Gasto para que sea almacenado en los datos históricos y en la información que viaje entre los distintos actores.

```rust
struct Gasto {
    id_tarjeta: u32,
    saldo: f64,
    fecha: Date,
}
```

---
## Casos de Interes
Que sucede en cada caso al sufrir una caída de algún nodo? (por ej: perdió momentáneamente la conexión)

1. Tarjeta 👍

2. Surtidor 👍
    1. Tarjeta va a pedir cargar_nafta()
    2. Surtidor Lider : che estás libre? (ocurre timeout) → va a preguntarle a otro
    3. Encuentra surtidor libre → le da el address de la tarjeta y le delega el pedido

3. Estación si se cae: (Surtidor Líder)
    1. Surtidor líder es reemplazado. Algoritmo centralizado, elección de líder con bully o ring.
    2. surtidores son todos conocidos entre sí

4. Admin Regional:
    1. Estación de servicio va a buscar al más cercano, si se cae, busca el siguiente más cercano (a chequear impl)
    2. Categorizar los admin regionales (ordenados) entonces buscas por índice tu más cercano (idea)
    3. exclusión mutua

5. Empresa Handler (single point of failure)
    1. siempre tener un backup
    2. Empresa handler le manda sus gastos a su backup
    3. Admin Regional → Queue Mensajes al handler // NO su copia
    4. exclusión mutua

6. Admin de la empresa: 
    1. no me importa (debido a que es un tercero)

---
## Protocolo de Comunicación
Cada actor:
- Tiene una dirección (Addr< T>) que permite enviarle mensajes.
- Procesa un mensaje a la vez, asegurando exclusión mutua implícita. (Mail box)
- Puede enviar mensajes a otros actores usando sus direcciones.
- Se comunican de manera asíncrona (no bloqueante).
- Comunicación via TCP para nodos distribuidos (por ej: entre estaciones/regionales), salvo los surtidores que será UDP (para la elección de bully y demás)

**Observación:**
Estamos investigando crates que implementen el protocolo QUIC para lograr un buen trade off entre performance y la Reliability de los paquetes en la red. Además, que no se establezca una conexión entre Surtidores nos hará la implementación un poco más elegante ya que si utilizaramos TCP aquí, todos los Surtidores deberían estar conectados entre sí (lo cual pensamos que no es lo más escalable).
